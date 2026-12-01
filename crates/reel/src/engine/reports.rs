//! What a store says about itself: sizes from the summaries, and each job's state and counts, none of it a scan

use std::array;
use std::io::Error;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use reel_core::column_id::ColumnId;
use reel_core::maintenance_report::{UNIT_KINDS, MaintenanceMemory, 
    CompleteReading, JOB_KINDS, JobKind, JobState, LeastValueReading, MOST_REPORTED_LANES, MaintenanceReport, PaceReading, PauseCause, RewriteBytes, SortedReading, UnitKind, VolumeReading,
    WriteSource,
};
use reel_core::store_error::StoreError;
use reel_core::units::{ByteCount, Nanoseconds, RootId, RowCount, SegmentCount, VolumeId};
use reel_core::usage::{ColumnRootUsage, ColumnUsage, RootUsage, UsageReport, VolumeUsage};

use crate::index::sorted_keys::SortedKeys;
use crate::engine::rewrite_job::rows_of;
use crate::engine::engine_state::EngineState;
use crate::engine::job_tally::STALL_AFTER;
use crate::engine::planner::is_sealing;
use crate::engine::write_path::lifetime_groups;
use crate::engine::volume::{NO_SEAL, Volume};
use crate::index::complete_table::CompleteTable;
use crate::guard::hold;
use crate::index::open_slots::OpenSlot;
use crate::io::{Io, IoFile};
use crate::segment::block_cache::BlockCache;
use crate::segment::key_cursor::CursorCounts;
use crate::segment::segment_tail::SegmentNumber;
use crate::segment::summary::{ColumnFacts, SummaryRows};

/// The longest a writer sleeps for an open slot before it looks again, past a wake it missed. A slot that frees wakes it sooner
pub const SLOT_WAIT: Duration = Duration::from_millis(10);

impl<Backend: Io> EngineState<Backend> {
    /// Count bytes written, by where they came from
    pub fn note_written(&self, source: WriteSource, bytes: ByteCount) {
        self.written[source.index()].fetch_add(bytes.0, Ordering::Relaxed);
    }

    /// Add what a walk's or a merge's cursor did to the report's totals
    pub fn note_cursor(&self, counts: CursorCounts, is_merge: bool) {
        let totals = if is_merge { &self.merge_lookups[..] } else { &self.cursor_lookups[..] };
        for (total, count) in totals.iter().zip([counts.held, counts.refills, counts.answered, counts.to_table, counts.rows_asked, counts.rows_skipped]) {
            total.fetch_add(count, Ordering::Relaxed);
        }
    }

    /// Count a writer's pause by its cause, and take it
    pub fn pause_for(&self, cause: PauseCause) {
        self.pauses[cause.index()].fetch_add(1, Ordering::Relaxed);
        let seen = self.progress.seen();
        self.io.pause_on(&self.progress, seen);
    }

    /// Wait for an open slot or a segment another writer makes, from a count read before the writer looked, so a slot that
    /// freed in between ends the wait at once. Only a slot or a made segment moves the line, so a writer sleeps until one comes
    pub fn pause_for_slot(&self, cause: PauseCause, seen: u64) {
        self.pauses[cause.index()].fetch_add(1, Ordering::Relaxed);
        self.io.wait_on(&self.slot_line, seen, SLOT_WAIT);
    }

    /// Count bytes a job moved
    pub fn note_moved(&self, kind: JobKind, bytes: ByteCount) {
        self.tallies[kind.index()].note_moved(bytes, self.io.now());
    }

    /// Note one unit's work, how long it ran and the thread's CPU time in it, from a start read with `thread_cpu`
    pub fn note_unit(&self, kind: UnitKind, work: u64, started: Nanoseconds, cpu_started: Nanoseconds) {
        let time = Nanoseconds(self.io.now().0.saturating_sub(started.0));
        let cpu = Nanoseconds(thread_cpu().0.saturating_sub(cpu_started.0));
        self.units[kind.index()].note(work, time, cpu);
    }

    /// Count a corruption error on its way to a caller
    pub fn counted<Answer>(&self, answer: Result<Answer, StoreError>) -> Result<Answer, StoreError> {
        if matches!(answer, Err(StoreError::Corruption { .. })) {
            self.corruption_errors.fetch_add(1, Ordering::Relaxed);
        }
        answer
    }

    /// Estimate the live bytes of the whole store
    pub fn live_data_size(&self) -> ByteCount {
        let mut total = 0;
        for volume in &self.volumes {
            for_each_column(&hold(&volume.summary), |_row, column| total += column.live_bytes.0);
        }
        ByteCount(total)
    }

    /// Estimate the keys of the whole store: rows that aren't graves or replaced, sealed and open
    pub fn key_count(&self) -> RowCount {
        let mut total = 0;
        for volume in &self.volumes {
            for_each_column(&hold(&volume.summary), |_row, column| {
                let dead = column.dead_rows.0 - column.dead_graves.0.min(column.dead_rows.0);
                total += column.row_count.0.saturating_sub(column.grave_count.0).saturating_sub(dead);
            });
            total += hold(&volume.claims).open.iter().map(|segment| segment.row_count.0).sum::<u64>();
        }
        RowCount(total)
    }

    /// Fill a report with one column's live and on-disk bytes, on each root and in all
    pub fn column_usage(&self, column: ColumnId, report: &mut ColumnUsage) -> Result<(), StoreError> {
        let info = self.column(column)?;
        let volume = &self.volumes[info.volume.0 as usize];
        report.clear();
        for_each_column(&hold(&volume.summary), |segment, facts| {
            if facts.column != column {
                return;
            }
            let on_disk = facts.live_bytes.0 + facts.dead_bytes.0;
            report.live = ByteCount(report.live.0 + facts.live_bytes.0);
            report.on_disk = ByteCount(report.on_disk.0 + on_disk);
            let root = volume.table.root_of(segment).unwrap_or_default();
            let at = report.roots.iter().position(|usage| usage.root == root).unwrap_or_else(|| {
                report.roots.push(ColumnRootUsage { root, ..ColumnRootUsage::default() });
                report.roots.len() - 1
            });
            report.roots[at].live = ByteCount(report.roots[at].live.0 + facts.live_bytes.0);
            report.roots[at].on_disk = ByteCount(report.roots[at].on_disk.0 + on_disk);
        });
        Ok(())
    }

    /// Fill a report with used and free bytes of every volume and root
    pub fn volume_usage(&self, report: &mut UsageReport) -> Result<(), StoreError> {
        report.clear();
        for (index, volume) in self.volumes.iter().enumerate() {
            let id = VolumeId(index as u8);
            let first = report.roots.len();
            for (root, path) in volume.roots.iter().enumerate() {
                let free = self.io.free_space(path).map_err(usage_error)?;
                report.roots.push(RootUsage {
                    volume: id,
                    root: RootId(root as u8),
                    used: ByteCount(0),
                    free,
                });
            }
            let roots = &mut report.roots[first..];
            let mut failed = None;
            volume.table.for_each_segment(|_segment, root, file| match file.held_bytes() {
                Ok(held) => add_used(roots, root, held),
                Err(error) => failed = Some(error),
            });
            for segment in hold(&volume.claims).open.iter() {
                match segment.data.held_bytes().and_then(|data| Ok(ByteCount(data.0 + segment.rows.held_bytes()?.0))) {
                    Ok(held) => add_used(roots, segment.root, held),
                    Err(error) => failed = Some(error),
                }
            }
            if let Some(error) = failed {
                return Err(usage_error(error));
            }
            report.volumes.push(VolumeUsage {
                volume: id,
                used: ByteCount(roots.iter().map(|root| root.used.0).sum()),
                free: ByteCount(roots.iter().map(|root| root.free.0).sum()),
            });
        }
        Ok(())
    }

    /// Fill a report with each job's state and the store's counts
    pub fn maintenance(&self, report: &mut MaintenanceReport) {
        report.clear();
        let now = self.io.now();
        for (entry, pauses) in report.pauses.iter_mut().zip(&self.pauses) {
            *entry = pauses.load(Ordering::Relaxed);
        }
        report.longest_room_step = Nanoseconds(self.longest_room_step.load(Ordering::Relaxed));
        report.mark_sleeps = 0;
        report.mark_slept = Nanoseconds(0);
        report.longest_mark_sleep = Nanoseconds(0);
        for volume in &self.volumes {
            let (sleeps, slept, longest) = volume.order.sleeps();
            report.mark_sleeps += sleeps;
            report.mark_slept = Nanoseconds(report.mark_slept.0 + slept);
            report.longest_mark_sleep = Nanoseconds(report.longest_mark_sleep.0.max(longest));
        }
        report.longest_walkless_steps = self.longest_walkless_steps.load(Ordering::Relaxed);
        let kind = self.longest_walkless_kind.load(Ordering::Relaxed) as usize;
        report.longest_walkless_kind = kind.checked_sub(1).and_then(|at| UNIT_KINDS.get(at)).copied();
        report.record_cache_hits = self.record_cache.hits.total();
        report.share_waits = self.idle_shares.waits.load(Ordering::Relaxed);
        report.job_buffer_takes = self.job_buffer_takes.load(Ordering::Relaxed);
        report.pool_self_brought = self.record_readers.self_brought()
            + self.footer_readers.self_brought()
            + self.job_footer_readers.self_brought()
            + self.ring_record_readers.self_brought()
            + self.ring_footer_readers.self_brought()
            + self.batch_rows.self_brought()
            + self.batch_records.self_brought()
            + self.batch_lengths.self_brought()
            + self.read_pool.scans.self_brought();
        report.record_cache_misses = self.record_cache.misses.total();
        report.record_cache_admits = self.record_cache.admits.total();
        report.record_cache_values = self.record_cache.value_count() as u64;
        report.cursor_lookups = array::from_fn(|kind| self.cursor_lookups[kind].load(Ordering::Relaxed));
        report.merge_lookups = array::from_fn(|kind| self.merge_lookups[kind].load(Ordering::Relaxed));
        report.dead_bits = [0; 14];
        report.bit_rows = [0; 2];
        report.reader_waits = self.record_readers.waits() + self.footer_readers.waits();
        report.reader_wakes = self.record_readers.wakes() + self.footer_readers.wakes();
        report.reader_passes = self.record_readers.passes() + self.footer_readers.passes();
        report.batched_gets = self.batched_gets.load(Ordering::Relaxed);
        report.damaged_sums = self.damaged_sums.load(Ordering::Relaxed);
        report.scan_seats = self.scan_seats.load(Ordering::Relaxed);
        report.seats_together = self.seats_together.load(Ordering::Relaxed);
        report.heads_together = self.heads_together.load(Ordering::Relaxed);
        report.merge_check_failures = self.merge_check_failures.load(Ordering::Relaxed);
        report.merge_freed_drops = self.merge_freed_drops.load(Ordering::Relaxed);
        report.scrub_bytes = self.scrub_bytes.load(Ordering::Relaxed);
        report.scrub_passes = self.scrub_passes.load(Ordering::Relaxed);
        report.scrub_failures = self.scrub_failures.load(Ordering::Relaxed);
        report.scan_cache_hits = self.scan_cache_hits.load(Ordering::Relaxed);
        report.scan_held_values = self.scan_held_values.load(Ordering::Relaxed);
        report.kept_values = self.kept_values.load(Ordering::Relaxed);
        report.heads_skipped = self.heads_skipped.load(Ordering::Relaxed);
        for index in self.sorted.iter().flatten() {
            if !index.owns_values() {
                continue;
            }
            report.held_values += index.values.held.load(Ordering::Relaxed);
            report.value_fills += index.values.fills.load(Ordering::Relaxed);
            report.value_drops += index.values.drops.load(Ordering::Relaxed);
        }
        let caches = [Some(&self.row_cache), Some(&self.filter_cache), self.complete_cache.as_ref()];
        report.cache_inserts_skipped = caches.into_iter().flatten().map(BlockCache::skipped_inserts).sum();
        report.block_hits = caches.map(|cache| cache.map_or(0, |cache| cache.hits.total()));
        report.block_misses = caches.map(|cache| cache.map_or(0, |cache| cache.misses.total()));
        report.block_hot_evictions = caches.map(|cache| cache.map_or(0, |cache| cache.hot_evictions.iter().map(|count| count.load(Ordering::Relaxed)).sum()));
        report.spot_hits = self.spot.hits.total();
        report.spot_misses = self.spot.misses.total();
        report.spot_hot_evictions = self.spot.hot_evictions.iter().map(|count| count.load(Ordering::Relaxed)).sum();
        report.spot_failed_checks = self.spot.failed_checks.total();
        report.spot_doublings = self.spot.doublings.load(Ordering::Relaxed);
        report.sorted_answers = self.sorted_answers.load(Ordering::Relaxed);
        report.sorted_footer_asks = self.sorted_footer_asks.load(Ordering::Relaxed);
        report.sorted_scan_keys = self.sorted_scan_keys.load(Ordering::Relaxed);
        report.sorted_runs = self.sorted_runs.load(Ordering::Relaxed);
        report.scan_window_records = self.scan_window_records.load(Ordering::Relaxed);
        report.scan_trusted_records = self.scan_trusted_records.load(Ordering::Relaxed);
        report.rows_entered = self.rows_entered.load(Ordering::Relaxed);
        report.scan_batches_presorted = self.scan_batches_presorted.load(Ordering::Relaxed);
        report.sorted_moves_missed = self.sorted_moves_missed.load(Ordering::Relaxed);
        report.sorted_fill_time = Nanoseconds(self.sorted_fill_ns.load(Ordering::Relaxed));
        report.sorted_fill_bytes = ByteCount(self.sorted_fill_bytes.load(Ordering::Relaxed));
        report.data_syncs = self.data_syncs.load(Ordering::Relaxed);
        for volume in &self.volumes {
            for row in hold(&volume.summary).rows() {
                let rows = rows_of(&row);
                report.bit_rows[1] += rows;
                if volume.dead_bits.exact(row.facts.segment).is_some() {
                    report.bit_rows[0] += rows;
                }
            }
        }
        for volume in &self.volumes {
            let (used, segments) = volume.dead_bits.used();
            let inexact = volume.dead_bits.inexact.each_ref().map(|count| count.load(Ordering::Relaxed));
            let decided = volume.dead_bits.decided.each_ref().map(|count| count.load(Ordering::Relaxed));
            let readings = [volume.dead_bits.heap_bytes().0, used.0, segments, inexact[0], inexact[1], inexact[2], inexact[3], inexact[4], inexact[5], decided[0], decided[1], decided[2], decided[3], decided[4]];
            for (total, reading) in report.dead_bits.iter_mut().zip(readings) {
                *total += reading;
            }
        }
        report.block_lookups = array::from_fn(|kind| self.block_lookups[kind].load(Ordering::Relaxed));
        for (entry, written) in report.written.iter_mut().zip(&self.written) {
            *entry = ByteCount(written.load(Ordering::Relaxed));
        }
        for (entry, kind) in report.jobs.iter_mut().zip(JOB_KINDS) {
            let tally = &self.tallies[kind.index()];
            entry.bytes_moved = tally.bytes_moved();
            entry.last_run = tally.last_run();
            let since = entry.last_run.unwrap_or(self.opened_at);
            entry.state = if self.is_stopping.load(Ordering::Acquire) {
                JobState::Stopped
            } else if !self.has_work(kind) {
                JobState::Idle
            } else if now.0.saturating_sub(since.0) >= STALL_AFTER.0 {
                JobState::Stalled
            } else {
                JobState::Running
            };
        }

        let (mut rewritten, mut unlinked, mut parked, mut empties, mut strays, mut retries) = (0, 0, 0, 0, 0, 0);
        for (index, volume) in self.volumes.iter().enumerate() {
            rewritten += volume.segments_rewritten.load(Ordering::Acquire);
            unlinked += volume.segments_unlinked.load(Ordering::Acquire);
            parked += volume.segments_parked.load(Ordering::Acquire);
            empties += volume.empties_left.load(Ordering::Acquire);
            strays += volume.stray_outputs.load(Ordering::Acquire);
            retries += volume.reclaim_retries.load(Ordering::Acquire);
            let rows = hold(&volume.summary);
            let segment_count = rows.orders().len() as u64;
            let used_bytes = rows.file_bytes().0;
            let (mut live, mut dead) = (0, 0);
            let mut split = DeadSplit::default();
            for_each_column(&rows, |row, column| {
                live += column.live_bytes.0;
                dead += column.dead_bytes.0;
                let segment = row;
                if !rows.get(segment).is_some_and(|summary| summary.facts.is_walked()) {
                    split.unwalked += column.live_bytes.0 + column.dead_bytes.0;
                    return;
                }
                split.counted += column.dead_bytes.0;
                if !volume.dead_bits.has_extent(segment) {
                    split.rows_without_bits += column.row_count.0;
                } else {
                    split.rows_with_bits += column.row_count.0;
                }
                if volume.dead_bits.has_extent(segment) && volume.dead_bits.exact(segment).is_none() {
                    split.inexact += column.dead_bytes.0;
                }
                if volume.table.highest_replacement(segment).is_some_and(|place| self.cues.has_cue_below(index, place)) {
                    split.cue_held += column.dead_bytes.0;
                }
            });
            let (gate_dead, gate_live) = (rows.orders().gate_dead_bytes(), rows.orders().live_bytes());
            let walk = volume.walk_in_flight();
            let unbacked: u64 = rows.rows().map(|row| volume.table.unbacked(row.facts.segment, walk)).sum();
            let claims = hold(&volume.claims);
            let open_bytes: u64 = claims.open.iter().map(|segment| segment.write_end.0).sum();
            let open_with_rows = claims.open.iter().filter(|segment| segment.row_count.0 > 0).count() as u64;
            let preallocated: u64 = claims.open.iter().map(|segment| segment.reserved_end.0.saturating_sub(segment.write_end.0)).sum();
            drop(claims);
            report.volumes.push(VolumeReading {
                volume: VolumeId(index as u8),
                segment_count: SegmentCount(segment_count),
                rows_in_index: RowCount(volume.rows_in_index.load(Ordering::Acquire)),
                open_segments_with_rows: SegmentCount(open_with_rows),
                pending_covers: volume.covers.len() as u64,
                covers_held_by_cues: volume.covers_held_by_cues.load(Ordering::Acquire),
                settle_retries: volume.settle_retries.load(Ordering::Acquire),
                used_bytes: ByteCount(used_bytes),
                is_spinning: volume.is_spinning,
                has_io_classes: volume.has_io_classes,
                is_device_set: volume.is_device_set,
                rewrites_by_lane: lane_counts(volume),
                lifetime_groups: lifetime_groups(&hold(&volume.claims)),
                marked_seals: volume.marked_seals.load(Ordering::Acquire),
                marked_seal_bytes: ByteCount(volume.marked_seal_bytes.load(Ordering::Acquire)),
                marks_dropped: volume.marks_dropped.load(Ordering::Acquire),
                early_bar_rewrites: volume.early_bar_rewrites.load(Ordering::Acquire),
                plain_bar_rewrites: volume.plain_bar_rewrites.load(Ordering::Acquire),
                longest_seal_steps: volume.seal_steps.reading(),
                key_order_copies: volume.key_order_copies.load(Ordering::Acquire),
                offset_order_copies: volume.offset_order_copies.load(Ordering::Acquire),
                span_reads: volume.span_reads.load(Ordering::Acquire),
                span_records: volume.span_records.load(Ordering::Acquire),
                span_gap_bytes: ByteCount(volume.span_gap_bytes.load(Ordering::Acquire)),
                lone_copies: volume.lone_copies.load(Ordering::Acquire),
                keyed_copies: volume.keyed_copies.load(Ordering::Acquire),
                footer_reads: volume.footer_reads.each_ref().map(|bytes| ByteCount(bytes.load(Ordering::Acquire))),
                span_runs: volume.span_runs.each_ref().map(|count| count.load(Ordering::Acquire)),
                summary_saves: volume.summary_saves.load(Ordering::Acquire),
                entries_used: SegmentCount(volume.table.segment_count()),
                entry_room: SegmentCount(volume.table.capacity() as u64),
                entry_bytes: volume.entry_bytes,
                cover_segment_bytes: volume.cover_segment_bytes,
                cover_at_mean: ByteCount((volume.table.capacity() as u64).saturating_mul(used_bytes / segment_count.max(1))),
                seal_stops: volume.seal_stops.load(Ordering::Acquire),
                picks: array::from_fn(|outcome| volume.picks[outcome].load(Ordering::Acquire)),
                rewrite_bytes: RewriteBytes {
                    inputs_gone: ByteCount(volume.rewrite_inputs_gone.load(Ordering::Acquire)),
                    written: ByteCount(volume.rewrite_written.load(Ordering::Acquire)),
                    dead_gone: ByteCount(volume.rewrite_dead_gone.load(Ordering::Acquire)),
                    dead_kept: ByteCount(volume.rewrite_dead_kept.load(Ordering::Acquire)),
                    unreclaimed: volume.rewrites_unreclaimed.load(Ordering::Acquire),
                    written_by_share: array::from_fn(|kind| ByteCount(volume.rewrite_written_by_share[kind].load(Ordering::Acquire))),
                    footers_by_share: array::from_fn(|kind| ByteCount(volume.rewrite_footers_by_share[kind].load(Ordering::Acquire))),
                    gone_by_share: array::from_fn(|kind| ByteCount(volume.rewrite_gone_by_share[kind].load(Ordering::Acquire))),
                    rewrites_by_share: array::from_fn(|kind| volume.rewrites_by_share[kind].load(Ordering::Acquire)),
                    unlinked: ByteCount(volume.unlinked_bytes.load(Ordering::Acquire)),
                },
                pace: PaceReading {
                    per_mille: volume.pace_per_mille(),
                    credit: volume.pace.credit(),
                    dead_counted: ByteCount(volume.dead_counted.load(Ordering::Acquire)),
                    paced_written: ByteCount(volume.paced_written.load(Ordering::Acquire)),
                    refusals: volume.pace_refusals.load(Ordering::Acquire),
                    trust_fallbacks: volume.trust_fallbacks.load(Ordering::Acquire),
                    gate_refusals: volume.gate_refusals.load(Ordering::Acquire),
                    target_per_mille: volume.space_target_per_mille.load(Ordering::Relaxed),
                    gate_dead: ByteCount(gate_dead),
                    live: ByteCount(gate_live),
                    gate_in_flight: ByteCount(volume.gate_in_flight.load(Ordering::Acquire)),
                    spilled: ByteCount(volume.pace_spilled.load(Ordering::Acquire)),
                    unbacked: ByteCount(unbacked),
                    asks_heard: volume.asks_heard.load(Ordering::Acquire),
                },
                walk_blocks: volume.walk_blocks.load(Ordering::Acquire),
                fill_interval: Nanoseconds(volume.seal_interval.load(Ordering::Relaxed)),
                merge_interval: Nanoseconds(volume.merge_interval.load(Ordering::Relaxed)),
                ingest_left: Nanoseconds(volume.hot_until().0.saturating_sub(self.io.now().0)),
                idle_seals: volume.idle_seals.load(Ordering::Relaxed),
                overlap_beside: volume.overlap_beside.load(Ordering::Relaxed),
                overlap_output_inputs: volume.overlap_output_inputs.load(Ordering::Relaxed),
                overlap_inputs: volume.overlap_inputs.load(Ordering::Relaxed),
                unlanded_bytes: volume.unlanded_bytes.load(Ordering::Relaxed),
                rooms_given_back: volume.rooms_given_back.load(Ordering::Relaxed),
                is_compaction_held: volume.is_compaction_held(),
                live_bytes: ByteCount(live),
                dead_bytes: ByteCount(dead),
                open_bytes: ByteCount(open_bytes),
                preallocated: ByteCount(preallocated),
                dead_counted: ByteCount(split.counted),
                unwalked_bytes: ByteCount(split.unwalked),
                inexact_dead: ByteCount(split.inexact),
                cue_held_dead: ByteCount(split.cue_held),
                rows_with_bits: split.rows_with_bits,
                rows_without_bits: split.rows_without_bits,
                promises_outgrown: volume.promises_outgrown.load(Ordering::Relaxed),
            });
        }
        for (id, info) in self.columns.iter().enumerate() {
            if let Some(info) = info.filter(|info| info.least_value > 0) {
                report.least_value_columns.push(LeastValueReading {
                    column: ColumnId(id as u8),
                    least_value: ByteCount(info.least_value),
                    values_under_least: self.values_under_least[id].load(Ordering::Acquire),
                });
            }
        }
        for (id, info) in self.columns.iter().enumerate() {
            if info.is_some_and(|info| info.is_complete) {
                let table = self.complete_table(ColumnId(id as u8));
                report.complete_columns.push(CompleteReading {
                    column: ColumnId(id as u8),
                    has_table: table.is_some(),
                    used: table.map_or(RowCount(0), CompleteTable::used_slots),
                    capacity: RowCount(table.map_or(0, |table| table.slot_count() as u64)),
                    rows_past_capacity: table.map_or(RowCount(0), CompleteTable::past_capacity),
                    is_marked: table.is_some_and(|table| table.mark().is_some()),
                    frees_kept: table.map_or(0, CompleteTable::frees_kept),
                });
            }
        }
        // a sorted column whose grant fell under one pool's floor has no index, and its reading says it asked and got nothing
        for (id, size) in self.sorted_sizes.iter().enumerate() {
            let Some(size) = size else {
                continue;
            };
            let index = self.sorted.get(id).and_then(Option::as_ref);
            report.sorted_columns.push(SortedReading {
                column: ColumnId(id as u8),
                used: index.map_or(RowCount(0), SortedKeys::entry_count),
                graves: index.map_or(RowCount(0), SortedKeys::grave_count),
                graves_removed: index.map_or(0, SortedKeys::graves_removed),
                tree_bytes: index.map_or(ByteCount(0), |index| index.tree_bytes().0),
                tree_free_bytes: index.map_or(ByteCount(0), |index| index.tree_bytes().1),
                value_bytes: index.map_or(ByteCount(0), |index| index.value_bytes().0),
                value_free_bytes: index.map_or(ByteCount(0), |index| index.value_bytes().1),
                capacity: index.map_or(RowCount(0), SortedKeys::told_rows),
                rows_past_capacity: index.map_or(RowCount(0), SortedKeys::past_capacity),
                is_marked: index.is_some_and(|index| index.mark().is_some()),
                is_dropped: index.is_some_and(SortedKeys::is_dropped),
                disk_rows: index.and_then(SortedKeys::disk_rows),
                refill_waits: index.map_or(0, SortedKeys::refill_waits),
                refill_skips: index.map_or(0, SortedKeys::refill_skips),
                is_counted: self.index.is_sorted_counted(ColumnId(id as u8)),
                past_share: ByteCount(index.map_or(0, |index| index.room().ceiling().saturating_sub(index.room().share()) as u64)),
                ceiling: ByteCount(index.map_or(0, |index| index.room().ceiling() as u64)),
                asked_bytes: size.asked,
                got_bytes: size.got,
            });
        }
        report.segments_rewritten = SegmentCount(rewritten);
        report.segments_unlinked = SegmentCount(unlinked);
        report.segments_parked = SegmentCount(parked);
        report.empties_left = SegmentCount(empties);
        report.stray_outputs = SegmentCount(strays);
        report.has_ring = self.ring.is_some();
        for (reading, tally) in report.longest_units.iter_mut().zip(&self.units) {
            *reading = tally.reading();
        }
        let fill = self.arena_fill.load(Ordering::Relaxed);
        report.arena_fill = (fill > 0).then_some(Nanoseconds(fill));
        report.reclaim_retries = RowCount(retries);
        report.graves_at_open = RowCount(self.graves_at_open.load(Ordering::Acquire));
        report.deletes_since_open = RowCount(self.deletes.load(Ordering::Relaxed));
        report.graves_dropped = RowCount(self.graves_dropped.load(Ordering::Relaxed));
        report.graves_carried = RowCount(self.graves_carried.load(Ordering::Relaxed));
        report.rewrites_reclaiming_nothing = SegmentCount(self.empty_rewrites.load(Ordering::Relaxed));
        report.corruption_errors = RowCount(self.corruption_errors.load(Ordering::Relaxed));
        report.unlinks_refused = SegmentCount(self.unlinks_refused.load(Ordering::Relaxed));
        report.damaged_segments = SegmentCount(self.damaged_segments.load(Ordering::Acquire));
        report.summary_rows_dropped = RowCount(self.dropped_summary_rows.load(Ordering::Acquire));
        report.summary_rows_unordered = RowCount(self.volumes.iter().map(|volume| hold(&volume.summary).orders().left_out()).sum());
        let sum = |counter: fn(&Volume<Backend>) -> &AtomicU64| self.volumes.iter().map(|volume| counter(volume).load(Ordering::Relaxed)).sum::<u64>();
        report.walks_held = sum(|volume| &volume.walks_held);
        report.walk_claim_waits = sum(|volume| &volume.walk_claim_waits);
        report.walk_claim_held = Nanoseconds(sum(|volume| &volume.walk_claim_held));
        report.walk_claim_longest = Nanoseconds(self.volumes.iter().map(|volume| volume.walk_claim_longest.load(Ordering::Relaxed)).max().unwrap_or(0));
        report.held_drain_blocks = sum(|volume| &volume.held_drain_blocks);
        report.held_drain_bytes = ByteCount(sum(|volume| &volume.held_drain_bytes));
        report.refused_reads = RowCount(self.cues.refused_reads());
        report.workers = self.workers.len() as u64;
        report.active_workers = self.workers.active();
        report.worker_priority = *hold(&self.worker_priority);
        report.longest_holds = self.pick_holds.each_ref().map(|held| Nanoseconds(held.load(Ordering::Relaxed)));
        report.memory = MaintenanceMemory { walk_fixed: ByteCount(self.walk_heap.load(Ordering::Acquire)), ..self.admission.reading() };
    }

    /// Check a kind of job has work standing, which is what makes moving nothing a stall
    pub fn has_work(&self, kind: JobKind) -> bool {
        match kind {
            JobKind::RowWriteOut => (0..self.queues.len()).any(|slot| self.has_waiting_rows(OpenSlot(slot as u8))),
            JobKind::Seal => self.volumes.iter().any(has_seal_work),
            JobKind::DeadByteWalk => self.volumes.iter().any(has_walk_work),
            JobKind::RangeDeleteApply => self.volumes.iter().any(|volume| volume.is_applying.load(Ordering::Acquire)),
            JobKind::Compaction => self.volumes.iter().any(has_reclaim_work),
            JobKind::SpotCacheUpkeep => false,
        }
    }

    /// Count what a store holds at open that a roll compares carried graves against
    pub fn note_graves_at_open(&self) {
        let mut total = 0;
        for volume in &self.volumes {
            for_each_column(&hold(&volume.summary), |_row, column| {
                total += column.grave_count.0.saturating_sub(column.dead_graves.0);
            });
        }
        self.graves_at_open.store(total, Ordering::Release);
    }
}

/// Visit every column of every summary row
pub fn for_each_column(rows: &SummaryRows, mut visit: impl FnMut(SegmentNumber, &ColumnFacts<'_>)) {
    for row in rows.rows() {
        let mut cursor = row.cursor();
        for _column in 0..row.column_count {
            let Some(facts) = cursor.column() else {
                break;
            };
            visit(row.facts.segment, &facts);
        }
    }
}

/// Add bytes to a root's used total
pub fn add_used(roots: &mut [RootUsage], root: RootId, bytes: ByteCount) {
    if let Some(usage) = roots.iter_mut().find(|usage| usage.root == root) {
        usage.used = ByteCount(usage.used.0 + bytes.0);
    }
}

/// Check a volume has a seal to run
pub fn has_seal_work<Backend: Io>(volume: &Volume<Backend>) -> bool {
    volume.sealing.load(Ordering::Acquire) != NO_SEAL || hold(&volume.claims).open.iter().any(is_sealing)
}

/// Check a volume has a walk to run
pub fn has_walk_work<Backend: Io>(volume: &Volume<Backend>) -> bool {
    volume.walks_waiting.load(Ordering::Acquire) > 0 || volume.has_walk_target.load(Ordering::Acquire)
}

/// Check a volume has a merge under way or a file it can't yet give up
pub fn has_reclaim_work<Backend: Io>(volume: &Volume<Backend>) -> bool {
    volume.is_rewriting()
        || volume.segments_parked.load(Ordering::Acquire) > 0
        || volume.stray_outputs.load(Ordering::Acquire) > 0
}

/// Report a failed space reading
pub fn usage_error(source: Error) -> StoreError {
    StoreError::Io {
        action: "reading space used",
        source,
    }
}

/// Read each lane's finished rewrites, with lanes past the report's room added to its last
pub fn lane_counts<Backend: Io>(volume: &Volume<Backend>) -> [u64; MOST_REPORTED_LANES] {
    let mut counts = [0; MOST_REPORTED_LANES];
    for (index, lane) in volume.lanes.iter().enumerate() {
        counts[index.min(MOST_REPORTED_LANES - 1)] += lane.rewrites_done.load(Ordering::Acquire);
    }
    counts
}

/// Where a volume's dead bytes stand: counted by the walk, on segments the walk hasn't reached, on segments whose bits only
/// ask, and under a live cue
#[derive(Clone, Copy, Debug, Default)]
pub struct DeadSplit {
    pub counted: u64,
    pub unwalked: u64,
    pub inexact: u64,
    pub cue_held: u64,
    pub rows_with_bits: u64,
    pub rows_without_bits: u64,
}

/// Read the calling thread's CPU time. A test build reads the clock, and a node build reads zero and pays nothing
#[cfg(feature = "test-hooks")]
pub fn thread_cpu() -> Nanoseconds {
    let mut now = libc::timespec { tv_sec: 0, tv_nsec: 0 };
    // SAFETY: the clock writes one timespec the call owns
    let status = unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &raw mut now) };
    match status {
        0 => Nanoseconds(now.tv_sec as u64 * 1_000_000_000 + now.tv_nsec as u64),
        _failed => Nanoseconds(0),
    }
}

/// Read the calling thread's CPU time, which a node build skips
#[cfg(not(feature = "test-hooks"))]
pub const fn thread_cpu() -> Nanoseconds {
    Nanoseconds(0)
}
