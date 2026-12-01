//! The job that keeps the limit of the write order, the segment counter, the next segment and open segments' disk room ahead of
//! what writers need, and starts open segments' bytes for the device so a seal's sync finds little left to send

use std::sync::Arc;
use std::sync::atomic::Ordering;
#[cfg(feature = "test-hooks")]
use std::sync::atomic::AtomicBool;

use reel_core::units::{ByteCount, FileOffset, Nanoseconds, RowCount};
use crate::index::sorted_keys::{PARTS, PackedKey, planned_index_bytes};

use crate::engine::complete_path::refill_ceiling;
use crate::engine::rebalance::{rebalance, room_for_arena};
use crate::engine::engine_state::EngineState;
use crate::engine::open_segment::SegmentPhase;
use crate::engine::write_path::reserve_target;
use crate::engine::volume::Volume;
use crate::guard::hold;
use crate::io::job::{Job, JobStep};
use crate::io::{Io, IoFile, IoTask};
use crate::pool::touched_filled;
use crate::pool_room::{PoolRoom, decay_nanos};
use crate::io::host_memory::{HostMemory, PRESSURE_READ_MARK};
use crate::index::value_pages::VALUE_PAGE_BYTES;
use crate::index::spot_index::SpotIndex;
use crate::segment::block_cache::BlockCache;
use reel_core::memory_report::PressureSource;
use crate::segment::segment_tail::SegmentNumber;

/// How often the job looks: half a run of places lasts over half an hour at a million rows a second
pub const RESERVE_PERIOD: Nanoseconds = Nanoseconds(1_000_000_000);
/// How often the job looks while the group's room is under twice the margin
pub const TIGHT_PERIOD: Nanoseconds = Nanoseconds(100_000_000);
/// The least a host keeps free past every pool's growth
pub const HOST_MARGIN_BYTES: u64 = 64 * 1024 * 1024;
/// A host keeps free at least this share of its memory past every pool's growth
pub const HOST_MARGIN_DIVISOR: u64 = 32;

/// Read the bytes the pools may still grow by: what the host or the control group has free, less a margin, and no limit where
/// the host says nothing
pub fn host_left(memory: &HostMemory) -> u64 {
    let total = memory.reserve_total().0;
    if total == 0 {
        return u64::MAX;
    }
    // in a control group the room past what the kernel can't evict is the honest measure, since free counts page cache a neighbour
    // is about to take
    let free = memory.group_anon_room.map_or(memory.free().0, |room| room.0.min(memory.available.0));
    free.saturating_sub(host_margin(total))
}

/// Bytes an open segment gathers before they start for the device
pub const WRITEBACK_STEP_BYTES: u64 = 8 * 1024 * 1024;

/// How far an open slot's data file has started for the device
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WritebackMark {
    pub segment: SegmentNumber,
    pub through: u64,
}

/// A range ready to start, with the file it lies in
pub struct WritebackRange<File> {
    pub file: File,
    pub slot: usize,
    pub segment: SegmentNumber,
    pub from: u64,
    pub to: u64,
}

/// Room to hold ahead of an open segment's writes, with the file it lies in
pub struct RoomAhead<File> {
    pub file: File,
    pub segment: SegmentNumber,
    /// Where the segment's held room ends now, so the call holds only what comes after it
    pub from: u64,
    pub end: u64,
}

/// Keeps every idle give-back off, so a first burst row can run the same build both ways
#[cfg(feature = "test-hooks")]
pub static IDLE_GIVE_BACK_OFF: AtomicBool = AtomicBool::new(false);

/// The job that saves the next reservation, so no writer waits on a root's sync
pub struct ReserveJob<Backend: Io> {
    pub state: Arc<EngineState<Backend>>,
    pub started: Vec<WritebackMark>,
    /// A sweep of the held values whose chains reach the value pool's high extents, under way
    value_sweep: std::sync::Mutex<Option<ValueSweep>>,
}

/// A sweep over the sorted indexes' leaves that lets go of held values in the value pool's high extents, part by part
#[derive(Clone, Copy, Debug)]
struct ValueSweep {
    /// The index among the store's sorted indexes, the part, and the key the next run starts from
    index: usize,
    part: usize,
    from: Option<PackedKey>,
    /// The first value page past what the pool used and an extent when the sweep began
    line: u32,
}

/// Runs of leaves a value sweep goes through each look
const VALUE_SWEEP_RUNS: usize = 16;

impl<Backend: Io> ReserveJob<Backend> {
    /// Start with nothing sent for any slot
    pub fn new(state: Arc<EngineState<Backend>>) -> Self {
        let started = touched_filled(state.queues.len(), WritebackMark { segment: SegmentNumber(0), through: 0 });
        Self { state, started, value_sweep: std::sync::Mutex::new(None) }
    }

    /// Find an open segment with enough new bytes, and clone its handle so the call runs with no lock held
    pub fn next_range(&self, volume: &Volume<Backend>) -> Option<WritebackRange<Backend::File>> {
        let claims = hold(&volume.claims);
        claims.open.iter().find_map(|segment| {
            let slot = segment.slot.0 as usize;
            let mark = self.started[slot];
            let from = if mark.segment == segment.number { mark.through } else { 0 };
            let to = segment.write_end.0;
            (to.saturating_sub(from) >= WRITEBACK_STEP_BYTES).then(|| WritebackRange {
                file: segment.data.clone(),
                slot,
                segment: segment.number,
                from,
                to,
            })
        })
    }

    /// Find an open segment whose writers asked for more room and that no seal has taken, mark it held so its seal waits, and
    /// clone its handle so the call runs with no lock held
    pub fn next_room(&self, volume: &Volume<Backend>) -> Option<RoomAhead<Backend::File>> {
        let mut claims = hold(&volume.claims);
        let segment = claims.open.iter_mut().find(|segment| segment.is_reserve_asked && segment.phase != SegmentPhase::Sealing)?;
        segment.is_room_holding = true;
        Some(RoomAhead {
            file: segment.data.clone(),
            segment: segment.number,
            from: segment.reserved_end.0,
            end: reserve_target(segment, volume, segment.write_end.0),
        })
    }

    /// Hold the next step of room for every open segment that asked. A full disk stops here, and the claim that runs past the
    /// room hears it
    pub fn hold_room(&mut self) {
        let state = &self.state;
        for volume in &state.volumes {
            while let Some(room) = self.next_room(volume) {
                let is_held = room.file.reserve_range(FileOffset(room.from), ByteCount(room.end)).is_ok();
                let mut claims = hold(&volume.claims);
                if let Some(segment) = claims.open.iter_mut().find(|segment| segment.number == room.segment) {
                    segment.is_reserve_asked = false;
                    segment.is_room_holding = false;
                    volume.progress.wake();
                    // a seal that came while the room grew waited for it
                    if segment.phase == SegmentPhase::Sealing
                        && let Some(task) = state.seal_tasks[volume.id.0 as usize].get()
                    {
                        task.wake();
                    }
                    if is_held {
                        segment.reserved_end = FileOffset(segment.reserved_end.0.max(room.end));
                    }
                }
                if !is_held {
                    break;
                }
            }
        }
    }

    /// Start every open segment's new bytes. The call is a hint: a failure leaves them to the seal's sync
    pub fn start_writeback(&mut self) {
        let state = &self.state;
        for volume in &state.volumes {
            while let Some(range) = self.next_range(volume) {
                let _started = range.file.start_writeback(FileOffset(range.from), ByteCount(range.to - range.from));
                self.started[range.slot] = WritebackMark { segment: range.segment, through: range.to };
            }
        }
    }

    /// Grow every pool with less than one extent free. A pool wakes the job when it gets there, and a populate that fails leaves
    /// the pool at its size for the next step to try again
    pub fn grow_pools(&self) {
        let now = self.state.io.now().0;
        // a write index shard whose nodes stayed free hands its pages to its room first, and a test can ask for it at once
        #[cfg(feature = "test-hooks")]
        let is_asked = self.state.release_node_pages.swap(false, Ordering::AcqRel);
        #[cfg(not(feature = "test-hooks"))]
        let is_asked = false;
        let _given = self.state.index.step_node_pools(is_asked);
        // key tables grow ahead of their keys, on this thread, so a writer seldom waits for one
        let _grown = self.state.index.grow_key_tables();
        // spot tables reads filled past their doubling load double here, since a read never grows one on the caller's thread
        let _doubled = self.state.spot.double_full_tables();
        // record cache indexes that filled with room left double here too, so a read never grows one
        let _doubled = self.state.record_cache.double_full_indexes();
        // a block cache whose floor grows brings its new shards in now, within what the target and the host leave
        let room = self.state.memory_target.load(Ordering::Acquire).saturating_sub(self.held_bytes()).min(host_left(&self.state.io.host_memory()));
        grow_block_floors(&self.state, room);
        if is_asked {
            for room in &self.state.index.rooms() {
                let _given = room.release_spare();
            }
        }
        // a paged pool that has held more than an extent past its use with no fill for the decay gives its highest empty extents back
        for room in &self.state.pool_rooms {
            let _finished = room.finish_releases();
            let _given = room.release_idle(now);
        }
        // a record cache shard that went a decay with no read of its values gives them and its pages back
        let _given = self.state.record_cache.give_back_idle(now);
        self.step_value_sweep();
        let target = self.hold_to_target(now);
        self.step_idle_shares(now, target);
        self.wake_idle_jobs(now);
        self.step_idle_pools(now);
        self.step_idle_slots(now);
        self.grow_pool_steps(target);
        // a segment the filter arena had no room for gets it after the pools, which writers wait on, on this thread, and the planner
        // loads it on its next step
        // the host's room comes first, so no cache gives shards up for a grow the host then refuses, and the grow takes the step
        // the caches made room for: a larger ask the filter job made since waits for the next pass
        if let Some(step) = self.state.filter_arena.next_grow()
            && step <= host_left(&self.state.io.host_memory())
            && room_for_arena(&self.state, step) >= step
        {
            let mut room_left = host_left(&self.state.io.host_memory()).min(target.saturating_sub(self.held_bytes())).min(step);
            if matches!(self.state.filter_arena.grow_step(&mut room_left), Ok(true))
                && let Some(task) = self.state.planner_task.get()
            {
                task.wake();
            }
        }
    }

    /// Bring pooled buffers back for callers that found every ready one out, and at each decay send the free ones past what the
    /// last decay had in use and one spare away with their pages given back
    fn step_idle_pools(&self, now: u64) {
        let state = &self.state;
        let since = state.pool_window_since.load(Ordering::Acquire);
        let is_window_end = since > 0 && now.saturating_sub(since) >= decay_nanos();
        if since == 0 || is_window_end {
            state.pool_window_since.store(now.max(1), Ordering::Release);
        }
        #[cfg(feature = "test-hooks")]
        let is_window_end = is_window_end && !IDLE_GIVE_BACK_OFF.load(Ordering::Acquire);
        let moves = [
            state.record_readers.step_idle(is_window_end),
            state.footer_readers.step_idle(is_window_end),
            state.job_footer_readers.step_idle(is_window_end),
            state.ring_record_readers.step_idle(is_window_end),
            state.ring_footer_readers.step_idle(is_window_end),
            state.batch_rows.step_idle(is_window_end),
            state.batch_records.step_idle(is_window_end),
            state.batch_lengths.step_idle(is_window_end),
            state.read_pool.scans.step_idle(is_window_end),
        ];
        if moves.iter().any(|moved| moved.brought > 0) {
            state.buffers_line.wake();
        }
        for moved in moves {
            if moved.given > 0 {
                state.job_buffers_given.fetch_add(moved.given, Ordering::AcqRel);
            }
            if moved.brought > 0 {
                let _left = state.job_buffers_given.fetch_update(Ordering::AcqRel, Ordering::Acquire, |given| Some(given.saturating_sub(moved.brought)));
            }
        }
    }

    /// Bring an away slot back, its buffers written in on this thread, when no slot is ready or a writer waits for one, and send
    /// the free slots past one ready spare that have had no segment for the decay away with their pages given back
    fn step_idle_slots(&self, now: u64) {
        let state = &self.state;
        let brought = {
            let free = hold(&state.free_slots);
            let mut away = hold(&state.away_slots);
            if free.is_empty() || state.slot_line.has_sleepers() { away.pop() } else { None }
        };
        if let Some(slot) = brought {
            let _taken = state.move_slot_pages(slot, false);
            let given = state.slot_given[slot.0 as usize].swap(0, Ordering::AcqRel);
            let _left = state.job_buffers_given.fetch_update(Ordering::AcqRel, Ordering::Acquire, |held| Some(held.saturating_sub(given)));
            state.slot_freed_at[slot.0 as usize].store(now.max(1), Ordering::Release);
            hold(&state.free_slots).push(slot);
            state.slot_line.wake();
            return;
        }
        #[cfg(feature = "test-hooks")]
        if IDLE_GIVE_BACK_OFF.load(Ordering::Acquire) {
            return;
        }
        let quiet = {
            let mut free = hold(&state.free_slots);
            let at = free.iter().position(|slot| {
                let freed = state.slot_freed_at[slot.0 as usize].load(Ordering::Acquire);
                freed != 0 && now.saturating_sub(freed) >= decay_nanos()
            });
            // a slot open never freed counts as freed now, and one ready spare stays
            match at.filter(|_at| free.len() > 1) {
                Some(at) => Some(free.swap_remove(at)),
                None => {
                    for slot in free.iter() {
                        let _set = state.slot_freed_at[slot.0 as usize].compare_exchange(0, now.max(1), Ordering::AcqRel, Ordering::Acquire);
                    }
                    None
                },
            }
        };
        if let Some(slot) = quiet {
            let given = state.move_slot_pages(slot, true);
            state.slot_given[slot.0 as usize].store(given, Ordering::Release);
            state.job_buffers_given.fetch_add(given, Ordering::AcqRel);
            hold(&state.away_slots).push(slot);
        }
    }

    /// Wake the seal jobs, the planner and the workers once an idle one's quiet spell has reached the decay, so each gives its
    /// buffers back on its own thread
    fn wake_idle_jobs(&self, now: u64) {
        let state = &self.state;
        if state.idle_deadline.load(Ordering::Acquire) > now {
            return;
        }
        state.idle_deadline.store(u64::MAX, Ordering::Release);
        let tasks = state.seal_tasks.iter().chain([&state.planner_task]).chain(state.workers.cells.iter().map(|cell| &cell.task));
        for task in tasks.filter_map(|task| task.get()) {
            task.wake();
        }
    }

    /// Give the compress shares back once the decay passes with no large value compressed, and bring them back on this thread when
    /// a large put waits for them, while the host has room. Shares pressure gave back stay with the ladder
    fn step_idle_shares(&self, now: u64, target: u64) {
        #[cfg(feature = "test-hooks")]
        if IDLE_GIVE_BACK_OFF.load(Ordering::Acquire) {
            return;
        }
        let state = &self.state;
        let idle = &state.idle_shares;
        if state.are_shares_given.load(Ordering::Acquire) {
            if idle.is_idle.load(Ordering::Acquire) && idle.is_wanted.swap(false, Ordering::AcqRel) {
                // with no room for them under the host's margin or the target the shares stay away as they do under pressure: a
                // large put stores its value as written with no wait, and the ladder brings them back once room returns
                let room = host_left(&state.io.host_memory()).min(target.saturating_sub(self.held_bytes()));
                if state.shares_given_bytes.load(Ordering::Acquire) > room {
                    idle.end_idle();
                    return;
                }
                let _brought = bring_back_shares(state, room);
                // a share a put held through the bring-back stays away, and the put asks again
                if !state.are_shares_given.load(Ordering::Acquire) {
                    idle.seen.store(idle.compressed.load(Ordering::Acquire), Ordering::Release);
                    idle.quiet_since.store(now, Ordering::Release);
                    idle.end_idle();
                } else {
                    idle.line.wake();
                }
            }
            return;
        }
        let compressed = idle.compressed.load(Ordering::Acquire);
        let since = idle.quiet_since.load(Ordering::Acquire);
        if since == 0 || compressed != idle.seen.load(Ordering::Acquire) {
            idle.seen.store(compressed, Ordering::Release);
            idle.quiet_since.store(now.max(1), Ordering::Release);
            return;
        }
        if now.saturating_sub(since) >= decay_nanos() {
            // the flag a put waits on goes up before the one that sends it to wait
            idle.is_idle.store(true, Ordering::Release);
            let _given = give_back_shares(state);
        }
    }

    /// Grow every pool that wants its next step, inside the target, taking it from the record cache when the target leaves none
    fn grow_pool_steps(&self, target: u64) {
        if !self.state.pool_rooms.iter().any(|room| room.next_step(room.used()).is_some()) {
            return;
        }
        // the write index and the sorted pages take a step from the record cache when the target leaves no room for it, and the
        // value pages, a cache themselves, grow only into what the target leaves
        let wanted: u64 = self.state.pool_rooms.iter().filter(|room| room.is_paged() && !room.has_unlocked_readers()).filter_map(|room| room.next_step(room.used()).map(|target| (target - room.committed()).min(room.step()) as u64)).sum();
        let target_left = target.saturating_sub(self.held_bytes());
        if wanted > target_left {
            let _given = self.state.record_cache.give_back((wanted - target_left) as usize);
        }
        // a step takes no more than the host has left past its margin, and no more than the store's target leaves
        let target_left = target.saturating_sub(self.held_bytes());
        let mut room_left = host_left(&self.state.io.host_memory()).min(target_left);
        PoolRoom::grow_rooms(&self.state.pool_rooms, &mut room_left);
    }

    /// Read the memory the store holds now, as the report gives it
    pub fn held_bytes(&self) -> u64 {
        self.state.held_bytes()
    }

    /// Let go of the held values whose chains reach past what the value pool meant to keep, a few runs of leaves a look, once a
    /// give-back at a decay's end found the extents past it held. Reads hold those values again in the lowest free pages, so the
    /// high extents empty and the next give-back takes them. The sweep ends early once the pool's use passes its line
    fn step_value_sweep(&self) {
        let state = &self.state;
        let Some(first) = state.sorted.iter().flatten().next() else {
            return;
        };
        let room = first.values.room();
        let mut sweep = hold(&self.value_sweep);
        if sweep.is_none() {
            let Some(keep) = room.take_pinned() else {
                return;
            };
            let line = (keep.div_ceil(VALUE_PAGE_BYTES)).min(u32::MAX as usize) as u32;
            *sweep = Some(ValueSweep { index: 0, part: 0, from: None, line });
        }
        let Some(mut at) = *sweep else {
            return;
        };
        let mut runs = 0;
        while runs < VALUE_SWEEP_RUNS {
            let index = state.sorted.iter().flatten().nth(at.index);
            let Some(index) = index.filter(|_index| room.used() <= at.line as usize * VALUE_PAGE_BYTES) else {
                // a window that ended during the sweep noted the room pinned at a line this sweep already went past
                let _pinned = room.take_pinned();
                *sweep = None;
                return;
            };
            // a part with no tree costs no run, so a sweep over many empty parts reaches the indexes that hold values
            if index.is_part_empty(at.part) {
                at.from = None;
            } else {
                at.from = index.drop_values_past(at.part, at.from.as_ref(), at.line);
                runs += 1;
            }
            if at.from.is_none() {
                at.part += 1;
                if at.part == PARTS {
                    at.part = 0;
                    at.index += 1;
                }
            }
        }
        *sweep = Some(at);
    }

    /// Walk the ladder down to the store's memory target when it holds more, lift the caps once it has held well under the target
    /// for the decay, and return the target in force. Step 0 gives back every paged pool's empty extents past what it wants, with
    /// no cap. Step 1 takes whole record cache shards until the store is under. Step 2 holds the index pools at what they hold now
    /// for whatever is still over, and the report says the target isn't reached. The summaries never shrink, since their rows must
    /// stay
    pub fn hold_to_target(&self, now: u64) -> u64 {
        let state = &self.state;
        let mut held = self.held_bytes();
        // the host's own pressure lowers the target in force at once, and it rises back only through the decay below
        // the compress shares are a step of the ladder, so pressure may take the store under its least budget by them
        let shares = (state.stored_shares.item_count() * crate::record::record_encoder::SHARE_BYTES) as u64;
        let least = state.sizing.least_budget.0.saturating_sub(shares);
        // the kernel's own word comes first: a trigger that fired, or a group whose tasks stall on memory past the mark. Either
        // gives back a sixteenth of what the store holds each step it lasts
        let is_kernel_pressed = match state.pressure_source.get() {
            Some(PressureSource::Trigger) => state.is_pressure_fired.swap(false, Ordering::AcqRel),
            Some(PressureSource::Read) => {
                let is_stalled = state.io.memory_pressure().is_some_and(|stall| stall > PRESSURE_READ_MARK);
                // the first read only sets the mark, and a later one counts as pressure when reclaim failed in the group since
                let failures = state.io.memory_reclaim_failures().unwrap_or(0);
                let before = state.reclaim_failures.swap(failures, Ordering::AcqRel);
                is_stalled || (before != u64::MAX && failures > before)
            },
            _ => false,
        };
        let kernel_pressed = is_kernel_pressed.then(|| held.saturating_sub(held / UNDER_DIVISOR).max(least));
        let memory = state.io.host_memory();
        state.is_host_tight.store(is_host_tight(&memory), Ordering::Release);
        let host_pressed = pressed_target(&memory, held, least);
        let pressed = match (kernel_pressed, host_pressed) {
            (Some(kernel), Some(host)) => Some(kernel.min(host)),
            (kernel, host) => kernel.or(host),
        };
        state.is_under_pressure.store(pressed.is_some(), Ordering::Release);
        if pressed.is_some() {
            state.pressed_steps.fetch_add(1, Ordering::Relaxed);
        }
        // a sorted index past its room gets what a reopen would give its keys, out of the caches' ceilings, which give back their
        // shards first, so held only falls
        if pressed.is_none() && rebalance(state) {
            held = self.held_bytes();
        }
        let target = state.memory_target.load(Ordering::Acquire).min(pressed.unwrap_or(u64::MAX));
        if held <= target {
            let is_well_under = held + target / UNDER_DIVISOR <= target || target >= state.memory_budget.0;
            let since = state.under_since.load(Ordering::Relaxed);
            if !is_well_under {
                state.under_since.store(0, Ordering::Relaxed);
            } else if since == 0 {
                state.under_since.store(now.max(1), Ordering::Relaxed);
            } else if now.saturating_sub(since) >= decay_nanos() {
                for room in &state.pool_rooms {
                    room.set_cap(usize::MAX);
                }
                // a dropped index, or one with rows past its room, comes back once the store has room past the decay for every
                // row it holds and missed, the quarter its refill may grow past that and the extent the last growth may end in,
                // and the compact job refills it. An index its ceiling can't hold stays marked until a rebalance raises it
                let room = (target - held).min(host_left(&memory));
                // the whole caches come back first, empty, and fill from reads, and the compress shares after them. Shares a quiet
                // spell gave back stay away until a large put asks
                let room = room.saturating_sub(bring_back_caches(state, room));
                let is_idle = state.idle_shares.is_idle.load(Ordering::Acquire);
                let room = if is_idle { room } else { room.saturating_sub(bring_back_shares(state, room)) };
                // a cache or a share pressure took still away brings the next step on soon
                let are_pressed_away = state.are_shares_given.load(Ordering::Acquire) && !is_idle;
                // shards past a block cache's floor or a ceiling stay absent by plan, and only those under both are away
                let is_away = whole_caches(state).enumerate().any(|(place, cache)| {
                    let limit = cache.shard_count().min(state.cache_ceilings[place].load(Ordering::Acquire)).min(state.cache_floors[place].load(Ordering::Acquire));
                    cache.absent_shards() > cache.shard_count() - limit
                }) || are_pressed_away;
                state.is_bringing_back.store(is_away, Ordering::Release);
                // the summaries are walked once a step, and only while an index is marked
                let mut disk = None;
                for (id, index) in state.sorted.iter().enumerate().filter_map(|(id, index)| Some((id, index.as_ref()?))).filter(|(_id, index)| index.mark().is_some()) {
                    let plan_of = |rows: RowCount| planned_index_bytes(index.width(), rows).0 as usize;
                    let ask_of = |plan: usize| (refill_ceiling(plan) + index.room().extent()).saturating_sub(index.room().committed());
                    let disk_rows = RowCount(disk.get_or_insert_with(|| state.disk_rows_by_column())[id]);
                    index.note_disk_rows(disk_rows);
                    // a marked index its ceiling can't hold never refills as it stands: it keeps every entry, graves included, and
                    // counts every row it missed. A dropped one fills again from the rows sealed since its drop the same way. A reopen
                    // would fill it from the rows on disk, so once those fit, the index is dropped here and its refill brings them in
                    // from segment 0
                    let disk_plan = plan_of(disk_rows);
                    let is_stuck = plan_of(index.refill_rows()) > index.room().ceiling();
                    if is_stuck && pressed.is_none() && disk_plan <= index.room().ceiling() && ask_of(disk_plan) as u64 <= room {
                        let _freed = state.drop_sorted(index);
                        state.sorted_drops.fetch_add(1, Ordering::Relaxed);
                    }
                    let plan = plan_of(index.refill_rows());
                    let ask = ask_of(plan);
                    let may = pressed.is_none() && plan <= index.room().ceiling() && ask as u64 <= room;
                    if may && !index.may_refill() {
                        index.set_may_refill(true);
                        state.ask_compaction();
                    } else if !may {
                        index.set_may_refill(false);
                    }
                }
            }
            state.is_target_short.store(false, Ordering::Release);
            return target;
        }
        state.under_since.store(0, Ordering::Relaxed);
        for index in state.sorted.iter().flatten() {
            index.set_may_refill(false);
        }
        state.is_bringing_back.store(false, Ordering::Release);
        let was_short = state.is_target_short.load(Ordering::Acquire);
        let mut over = (held - target) as usize;
        // pressed, every wholly free write index shard hands its node pages to its room before the paged pools give back
        let _given = state.index.step_node_pools(true);
        for room in state.pool_rooms.iter().filter(|room| room.is_paged()) {
            over = over.saturating_sub(room.release_spare());
        }
        if over > 0 {
            over = over.saturating_sub(state.record_cache.give_back(over));
        }
        // the leaves let go of the values they hold until the value pages free what is still over, and the value room gives the
        // extents that empties back
        if over > 0 {
            let mut wanted = over.div_ceil(VALUE_PAGE_BYTES) as u32;
            for index in state.sorted.iter().flatten() {
                if wanted == 0 {
                    break;
                }
                wanted = wanted.saturating_sub(index.drop_held_values(wanted));
            }
            if let Some(index) = state.sorted.iter().flatten().next() {
                let _given = index.values.room().release_spare();
            }
            // an extent waiting on its readers is out of the room's count already, so what is still over comes from the count
            over = self.held_bytes().saturating_sub(target) as usize;
        }
        // the spot index and the block caches go next, a shard at a time: a miss reads the segment again, and they fill again from
        // reads once the decay brings them back
        if over > 0 {
            over = over.saturating_sub(give_back_caches(state, over));
        }
        // the compress shares go after the caches: a large lz4 value is stored as written until they come back, and a put waiting
        // for shares a quiet spell gave back stops waiting
        if over > 0 {
            state.idle_shares.end_idle();
            over = over.saturating_sub(give_back_shares(state));
        }
        if over > 0 {
            for room in state.pool_rooms.iter().filter(|room| room.is_paged()) {
                room.set_cap(room.committed());
            }
        }
        // the write index holds the open rows, and only a seal gives their pages back, so a store still over seals early: smaller
        // segments and more merges, and the pages come back to the next step
        if over > 0 {
            for volume in &state.volumes {
                state.seal_fullest(volume);
            }
        }
        // the last step, under the kernel's or the host's pressure that a step's seals didn't meet: drop the largest sorted index
        // whole. Its reads ask the footers until the store has room again and a refill brings it back
        if over > 0 && pressed.is_some() && was_short {
            let largest = state.sorted.iter().flatten().filter(|index| index.entry_count().0 > 0).max_by_key(|index| index.page_count());
            if let Some(index) = largest {
                let _freed = state.drop_sorted(index);
                state.sorted_drops.fetch_add(1, Ordering::Relaxed);
                over = over.saturating_sub(index.room().release_spare());
            }
        }
        state.is_target_short.store(over > 0, Ordering::Release);
        target
    }
}

/// A store holds well under its target once it holds less than the target by this share of it
pub const UNDER_DIVISOR: u64 = 16;

/// Read the target the host's pressure sets, or nothing when the host has room or says nothing. In a control group the measure is
/// the room left past what the kernel can't evict, which falls from the first byte a neighbour takes: under the whole margin the
/// store gives back a sixteenth of what it holds each step, which outruns a neighbour that grows by the second. Elsewhere, with
/// less than half the margin free, it gives back what it lacks. A neighbour that takes the rest in one second still wins. Either way
/// the target goes no lower than the least budget
pub fn pressed_target(memory: &HostMemory, held: u64, least: u64) -> Option<u64> {
    let total = memory.reserve_total().0;
    if total == 0 {
        return None;
    }
    let margin = host_margin(total);
    if let Some(anon_room) = memory.group_anon_room {
        return (anon_room.0 < margin).then(|| held.saturating_sub(held / UNDER_DIVISOR).max(least));
    }
    let mark = margin / 2;
    let free = memory.free().0;
    (free < mark).then(|| held.saturating_sub(mark - free).max(least))
}

/// Read the margin a host keeps free past every pool: a thirty-second of it, and 64 MiB at least
pub fn host_margin(total: u64) -> u64 {
    HOST_MARGIN_BYTES.max(total / HOST_MARGIN_DIVISOR)
}

/// Check the group's room past what the kernel can't evict is under twice the margin, where the job looks ten times a second so a
/// neighbour's ramp meets a step before it meets the limit
pub fn is_host_tight(memory: &HostMemory) -> bool {
    let total = memory.reserve_total().0;
    total > 0 && memory.group_anon_room.is_some_and(|room| room.0 < 2 * host_margin(total))
}

impl<Backend: Io> Job for ReserveJob<Backend> {
    fn step(&mut self) -> JobStep {
        self.state.reserve_steps.fetch_add(1, Ordering::Relaxed);
        self.grow_pools();
        self.hold_room();
        self.start_writeback();
        self.state.prepare_segments();
        if self.state.needs_reservation() {
            // a root that took nothing failed its volume, and writers there hear it
            let _is_held = self.state.reserve_ahead();
        }
        let now = self.state.io.now();
        JobStep::IdleUntil {
            deadline: Nanoseconds(now.0 + if self.state.is_host_tight.load(Ordering::Acquire) || self.state.is_bringing_back.load(Ordering::Acquire) { TIGHT_PERIOD.0 } else { RESERVE_PERIOD.0 }),
        }
    }
}

/// A cache the ladder gives up a shard at a time and brings back once the store has room. A miss reads the segment again, so
/// nothing but speed waits on it, and it fills again from reads and seals
pub trait WholeCache {
    /// Give a shard's pages back, and return the bytes given
    fn give_back_shard(&self, shard: usize) -> usize;
    /// Bring a shard back empty, and say whether it was absent
    fn bring_back_shard(&self, shard: usize) -> bool;
    /// Count the shards given back
    fn absent_shards(&self) -> usize;
    /// Read the bytes one shard takes
    fn shard_bytes(&self) -> usize;
    /// Count the shards
    fn shard_count(&self) -> usize;
}

impl WholeCache for SpotIndex {
    fn give_back_shard(&self, shard: usize) -> usize {
        SpotIndex::give_back_shard(self, shard)
    }

    fn bring_back_shard(&self, shard: usize) -> bool {
        SpotIndex::bring_back_shard(self, shard)
    }

    fn absent_shards(&self) -> usize {
        SpotIndex::absent_shards(self)
    }

    fn shard_bytes(&self) -> usize {
        SpotIndex::shard_bytes(self)
    }

    fn shard_count(&self) -> usize {
        SpotIndex::shard_count(self)
    }
}

impl WholeCache for BlockCache {
    fn give_back_shard(&self, shard: usize) -> usize {
        BlockCache::give_back_shard(self, shard)
    }

    fn bring_back_shard(&self, shard: usize) -> bool {
        BlockCache::bring_back_shard(self, shard)
    }

    fn absent_shards(&self) -> usize {
        BlockCache::absent_shards(self)
    }

    fn shard_bytes(&self) -> usize {
        BlockCache::shard_bytes(self)
    }

    fn shard_count(&self) -> usize {
        BlockCache::shard_count(self)
    }
}

/// List the caches the ladder gives up whole, the spot index first
pub fn whole_caches<Backend: Io>(state: &EngineState<Backend>) -> impl Iterator<Item = &dyn WholeCache> {
    let fixed: [&dyn WholeCache; 3] = [&state.spot, &state.row_cache, &state.filter_cache];
    fixed.into_iter().chain(state.complete_cache.as_ref().map(|cache| cache as &dyn WholeCache))
}

/// Read the bytes the spot index has given back, which the heap measured at open still counts. The block caches map their slots
/// outside the allocator and count their present shards with the lists
pub fn caches_given_back<Backend: Io>(state: &EngineState<Backend>) -> u64 {
    state.spot.given_bytes()
}

/// Give the free compress shares' pages back, after raising the flag that keeps every new large lz4 value off them, and return the
/// bytes given. A share an encoder holds now comes back to the pool in memory and goes on the next step
pub fn give_back_shares<Backend: Io>(state: &EngineState<Backend>) -> usize {
    state.are_shares_given.store(true, Ordering::Release);
    let page = crate::region::page_bytes();
    let mut given = 0;
    state.stored_shares.visit_free(|share| {
        // a share given back already reads as empty, and only whole pages inside it go
        if share.is_empty() {
            return;
        }
        let base = share.as_mut_ptr() as usize;
        let (first, end) = (base.next_multiple_of(page), (base + share.capacity()) / page * page);
        if end > first {
            crate::pool_room::give_pages_back(first as *mut u8, end - first);
            given += end - first;
        }
        // its length marks it given back, and the bring-back writes it again
        share.clear();
    });
    state.shares_given_bytes.fetch_add(given as u64, Ordering::AcqRel);
    given
}

/// Bring every given-back compress share's pages in again on this thread, while the room holds them, and lower the flag once all
/// are back. A share a put holds through this step stays given back, the flag with it, and a later step brings it in. Return the
/// bytes brought back
pub fn bring_back_shares<Backend: Io>(state: &EngineState<Backend>, room: u64) -> u64 {
    let given = state.shares_given_bytes.load(Ordering::Acquire);
    if !state.are_shares_given.load(Ordering::Acquire) || given > room {
        return 0;
    }
    let page = crate::region::page_bytes();
    let mut brought = 0;
    state.stored_shares.visit_free(|share| {
        if !share.is_empty() {
            return;
        }
        let base = share.as_mut_ptr() as usize;
        let (first, end) = (base.next_multiple_of(page), (base + share.capacity()) / page * page);
        if end > first {
            crate::pool_room::take_pages_back(first as *mut u8, end - first);
            // the same whole pages the give-back counted
            brought += end - first;
        }
        // a write of every byte brings the pages in here, on the job, and gives the share its length back
        share.resize(share.capacity(), 0);
    });
    // the bytes still given back belong to shares that were out with a put, so a share in use with its length keeps nothing up
    let rest = given.saturating_sub(brought as u64);
    state.shares_given_bytes.store(rest, Ordering::Release);
    if rest == 0 {
        state.are_shares_given.store(false, Ordering::Release);
    }
    brought as u64
}

/// Give the whole caches' shards back, the highest first, until this many bytes are given or none is left, and return the bytes
pub fn give_back_caches<Backend: Io>(state: &EngineState<Backend>, wanted: usize) -> usize {
    let mut given = 0;
    for cache in whole_caches(state) {
        for shard in (0..cache.shard_count()).rev() {
            if given >= wanted {
                return given;
            }
            let bytes = cache.give_back_shard(shard);
            if bytes > 0 {
                given += bytes;
                state.cache_shards_given.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    given
}

/// Bring one shard of the whole caches back, the spot index first, when it fits in this many bytes, and return the bytes taken. One
/// a step, so the job looks at pressure and the pools between fills, and the next step comes soon while one is still away
pub fn bring_back_caches<Backend: Io>(state: &EngineState<Backend>, room: u64) -> u64 {
    for (place, cache) in whole_caches(state).enumerate() {
        // a shard over the ceiling a rebalance set stays away until a reopen, and one over a block cache's floor until it grows
        let ceiling = cache.shard_count().min(state.cache_ceilings[place].load(Ordering::Acquire)).min(state.cache_floors[place].load(Ordering::Acquire));
        if cache.absent_shards() <= cache.shard_count() - ceiling {
            continue;
        }
        let bytes = cache.shard_bytes() as u64;
        if bytes > room {
            return 0;
        }
        for shard in 0..ceiling {
            if cache.bring_back_shard(shard) {
                return bytes;
            }
        }
    }
    0
}


/// Double each block cache's floor that pushed out blocks reads had used since the last look, up to its shards, and spread its
/// blocks over the shards the floor holds. The shards past what is in memory come in one a step on bring_back_caches, under the
/// ceiling a rebalance set and the room the host has
pub fn grow_block_floors<Backend: Io>(state: &EngineState<Backend>, mut room: u64) {
    let caches = [Some(&state.row_cache), Some(&state.filter_cache), state.complete_cache.as_ref()];
    for (at, cache) in caches.into_iter().enumerate() {
        let Some(cache) = cache else {
            continue;
        };
        let place = at + 1;
        // any block pushed out says the floor is full: a floor too small for the reads' spread never sees a hot one
        let hot: u64 = cache.hot_evictions.iter().chain(&cache.cold_evictions).map(|count| count.load(Ordering::Relaxed)).sum();
        // the count seen moves only once the floor grew, so a doubling the room held back comes on the next step
        let seen = state.cache_hot_seen[place].load(Ordering::Acquire);
        let floor = state.cache_floors[place].load(Ordering::Acquire);
        if hot == seen || floor >= cache.shard_count() {
            continue;
        }
        let ceiling = state.cache_ceilings[place].load(Ordering::Acquire);
        let shard_bytes = cache.shard_bytes() as u64;
        let mut grown = floor;
        // a doubling takes the shards the room holds, and a floor keeps what came in
        for shard in floor..(floor * 2).min(cache.shard_count()).min(ceiling) {
            if shard_bytes > room {
                break;
            }
            if cache.bring_back_shard(shard) {
                room -= shard_bytes;
            }
            grown = shard + 1;
        }
        if grown > floor {
            state.cache_floors[place].store(grown, Ordering::Release);
            state.cache_hot_seen[place].store(hot, Ordering::Release);
            cache.set_live_shards(grown);
        }
    }
}
