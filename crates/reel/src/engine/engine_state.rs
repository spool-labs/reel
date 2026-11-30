//! Everything a store shares between its threads

use std::io::{Error, ErrorKind, IoSlice};
use std::path::Path;
use std::mem;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

use reel_core::column_id::ColumnId;
use reel_core::maintenance_report::{PAUSE_CAUSES, PICK_KINDS, PauseCause, UnitKind, WRITE_SOURCES, WriteSource};
use reel_core::memory_report::MemoryReport;
use reel_core::store_error::StoreError;
use reel_core::units::{ByteCount, FileOffset, Nanoseconds, SegmentCount, WritePlace};

use crate::engine::reports::thread_cpu;
use crate::engine::caller_activity::CallerCounts;
use crate::io::wake_line::WakeLine;
use crate::engine::dead_bits::{CHUNK_WORDS, DEAD_BITS_SAVE_PERIOD, chunk_sum};
use crate::engine::volume::BitsSave;
use crate::io::replace::move_into_place;
use crate::engine::load_state::Load;
use crate::engine::rewrite_job::{has_disk_room, rows_of};
use crate::engine::admission::{Admission, Admit, Decision, JobRole, reserve_for, room_for};
use reel_core::maintenance_report::WorkerPriority;
use crate::engine::column_info::ColumnInfo;
use crate::engine::cue::{CueTable, JobCounts};
use crate::engine::engine_sizing::EngineSizing;
use crate::engine::job_tally::{JobTallies, UnitTallies};
use crate::engine::open_segment::{RecordWindow, RowQueue};
use crate::engine::compact_job::park;
use crate::engine::open_segment::{data_path, output_path, rows_path};
use crate::engine::read_pool::ReadPool;
use crate::engine::walk_job::{FREE_BLOCK_BYTES, FreeRecord};
use crate::segment::summary_orders::WalkList;
use crate::engine::workers::Workers;
use crate::engine::volume::{ParkedSegment, RewriteOutput, Volume};
use crate::segment::range_covers::Cover;
use crate::guard::hold;
use crate::region::Region;
use crate::index::open_slots::OpenSlot;
use crate::index::spot_index::SpotIndex;
use crate::index::write_index::WriteIndex;
use crate::pool_room::PoolRoom;
use crate::io::host_memory::PressureWatch;
use reel_core::memory_report::PressureSource;
use crate::io::ring::{ReadRing, RingDriver};
use crate::io::{InPlace, Io, IoFile, IoTask, in_place};
use crate::engine::read_path::newest_of;
use crate::pool::Pool;
use crate::record::record_check::RecordKey;
use crate::record::record_encoder::RecordEncoder;
use crate::record::record_reader::RecordReader;
use crate::rows::row_group::RowGroupBuffer;
use crate::engine::complete_image::ImageFiles;
use crate::index::complete_table::CompleteTable;
use crate::index::sorted_keys::SortedKeys;
use crate::index::record_cache::RecordCache;
use crate::segment::block_cache::BlockCache;
use crate::segment::filter_arena::FilterArena;
use crate::segment::row_block::ROW_BLOCK_BYTES;
use crate::segment::column_directory::ColumnDirectory;
use crate::segment::footer_reader::FooterReader;
use crate::segment::segment_tail::{MAX_COLUMNS, SegmentNumber};
use crate::segment::summary::{SavedSummary, read_readable, write_summary};
use crate::superblock::Superblock;
use crate::write_order::PlaceCount;

/// Segment numbers one superblock write reserves
pub const SEGMENT_NUMBER_BATCH: u64 = 1_024;
/// Places one limit reserves: a raise costs a superblock sync per root once per 2^32 rows, about 70
/// minutes at a million rows a second, and each open skips what's left of a run, so 2^64 outlasts 2^32 opens
pub const PLACE_RUN: u64 = 1 << 32;

/// The segment in a slot and its data file
#[derive(Clone, Debug)]
pub struct SlotData<File> {
    pub segment: SegmentNumber,
    pub file: File,
    /// Where the records open brought back from the rows file end, so a read below it checks what no run of this process wrote
    pub recovered_end: FileOffset,
}

/// What a slot's segment reads when it holds none
pub const NO_SLOT_SEGMENT: u64 = u64::MAX;

/// One open slot's file, kept under a short lock
#[derive(Debug)]
pub struct SlotFile<File> {
    pub data: RwLock<Option<SlotData<File>>>,
    pub leaving_rows: Mutex<Option<File>>,
    pub pins: AtomicU32,
    pub volume: AtomicUsize,
    /// The segment the slot holds, read with no lock, or NO_SLOT_SEGMENT
    pub segment: AtomicU64,
}

/// The state every store handle and job shares
pub struct EngineState<Backend: Io> {
    pub io: Backend,
    pub record_key: RecordKey,
    pub sizing: EngineSizing,
    pub columns: Vec<Option<ColumnInfo>>,
    pub directories: Vec<Option<ColumnDirectory>>,
    pub volumes: Vec<Volume<Backend>>,
    pub places: Arc<PlaceCount>,
    pub index: WriteIndex,
    /// The rooms of the pools that grow with their data, which the reserve job raises
    pub pool_rooms: Vec<Arc<PoolRoom>>,
    pub spot: SpotIndex,
    pub filter_cache: BlockCache,
    pub filter_arena: FilterArena,
    pub row_cache: BlockCache,
    pub record_cache: RecordCache,
    pub queues: Vec<Mutex<RowQueue>>,
    pub spare_groups: Vec<Mutex<Option<RowGroupBuffer>>>,
    pub windows: Vec<[RecordWindow; 2]>,
    pub slot_files: Vec<SlotFile<Backend::File>>,
    pub free_slots: Mutex<Vec<OpenSlot>>,
    /// Free slots whose queue, spare group and windows went back for a quiet spell, which no take sees until the job brings them back
    pub away_slots: Mutex<Vec<OpenSlot>>,
    /// When each slot last went free, and the bytes its buffers gave back while away
    pub slot_freed_at: Vec<AtomicU64>,
    pub slot_given: Vec<AtomicU64>,
    pub encoders: Pool<RecordEncoder>,
    pub stored_shares: Pool<Vec<u8>>,
    /// Set while the compress shares' pages are given back. Under pressure a large lz4 value is stored as written and takes none,
    /// and after a quiet spell it waits for the job to bring them back
    pub are_shares_given: AtomicBool,
    /// The bytes of the shares' pages given back, which held leaves out
    pub shares_given_bytes: AtomicU64,
    /// The compress shares' give-back after a quiet spell, and the line a large put waits on while the job brings them back
    pub idle_shares: IdleShares,
    /// Bytes of the jobs' own buffers given back for a quiet spell now, which each job takes back on its own thread at its next work
    pub job_buffers_given: AtomicU64,
    /// Times a job took its buffers back after a quiet spell, since open
    pub job_buffer_takes: AtomicU64,
    /// The soonest time an idle job's quiet spell reaches the decay, which the reserve job's own period watches so it wakes the
    /// job then, with no deadline of the job's own. u64::MAX while none waits
    pub idle_deadline: AtomicU64,
    /// When the pools' current window of use began, at whose end each sends what it didn't use away
    pub pool_window_since: AtomicU64,
    /// The line a take waits on while the reserve job brings pooled buffers back
    pub buffers_line: WakeLine,
    pub batch_rows: Pool<RowGroupBuffer>,
    pub batch_records: Pool<Vec<u8>>,
    pub batch_lengths: Pool<Vec<u32>>,
    pub current_mark: AtomicU64,
    pub longest_turn: AtomicU64,
    pub index_waits: AtomicU64,
    pub longest_index_wait: AtomicU64,
    pub values_under_least: Vec<AtomicU64>,
    /// How many of each column's chunked records in a row came out as written, up to PLAIN_STREAK, so a read of an lz4
    /// column's large value tries one read for it once a run of them says the column holds noise
    pub large_plain: Vec<AtomicU8>,
    pub open_time: AtomicU64,
    pub prefault_time: AtomicU64,
    pub huge_pages: AtomicU64,
    pub record_readers: Pool<RecordReader>,
    pub footer_readers: Pool<FooterReader>,
    pub job_footer_readers: Pool<FooterReader>,
    pub scan_heap: ByteCount,
    pub superblock: Mutex<Superblock>,
    pub superblock_bytes: Mutex<Vec<u8>>,
    pub next_segment: AtomicU64,
    pub reserved_segment: AtomicU64,
    pub is_reserving: AtomicBool,
    pub deletes: AtomicU64,
    pub row_job_idle: AtomicBool,
    pub damaged_segments: AtomicU64,
    pub dropped_summary_rows: AtomicU64,
    pub tallies: JobTallies,
    pub written: [AtomicU64; WRITE_SOURCES.len()],
    /// Pauses writers took, by what they waited for
    pub pauses: [AtomicU64; PAUSE_CAUSES.len()],
    /// The longest room step, in nanoseconds
    pub longest_room_step: AtomicU64,
    /// The most planner steps in a row that ended before the walk's turn while a walk was pending
    pub longest_walkless_steps: AtomicU64,
    /// The unit kind behind the longest such run, its place in the kinds plus one, or 0 for none
    pub longest_walkless_kind: AtomicU64,
    /// Walk lookups through the cursor, in the report's order
    pub cursor_lookups: [AtomicU64; 4],
    /// Merge lookups, in the report's order
    pub merge_lookups: [AtomicU64; 6],
    /// Walk block lookups, in the report's order
    pub block_lookups: [AtomicU64; 4],
    pub units: UnitTallies,
    pub opened_at: Nanoseconds,
    pub graves_at_open: AtomicU64,
    pub graves_dropped: AtomicU64,
    pub graves_carried: AtomicU64,
    pub empty_rewrites: AtomicU64,
    pub corruption_errors: AtomicU64,
    /// Keys a get_many answered from records its batch read together
    pub batched_gets: AtomicU64,
    /// Chunks whose stored piece sums were damaged while the chunk's bytes were whole
    pub damaged_sums: AtomicU64,
    /// Scan sources seated, and those seated together in their cached blocks
    pub scan_seats: AtomicU64,
    pub seats_together: AtomicU64,
    /// Open trees a scan's heads descended together
    pub heads_together: AtomicU64,
    /// Records a merge found failing their check as it copied them, each of which damaged its segment
    pub merge_check_failures: AtomicU64,
    /// Large records a merge found punched because the walk freed them in place as dead, which it dropped as superseded
    pub merge_freed_drops: AtomicU64,
    /// The scrub's rate in bytes a second, 0 for none, and its bytes checked, passes ended and records that failed their check
    pub scrub_rate: u64,
    pub scrub_bytes: AtomicU64,
    pub scrub_passes: AtomicU64,
    pub scrub_failures: AtomicU64,
    /// Keys a head read ahead and dropped, since its shard changed before the run used them
    pub ahead_drops: AtomicU64,
    /// Values scans took from the record cache with no record read
    pub scan_cache_hits: AtomicU64,
    pub scan_held_values: AtomicU64,
    /// Gets of open rows answered from the value the row keeps in the write index
    pub kept_values: AtomicU64,
    pub heads_skipped: AtomicU64,
    /// Gets a sorted index answered, and gets on a sorted column that asked the footers
    pub sorted_answers: AtomicU64,
    pub sorted_footer_asks: AtomicU64,
    /// Scan keys whose sealed row came from a sorted index's batch
    pub sorted_scan_keys: AtomicU64,
    /// Runs of index entries a batch located in one loop, with no step a key
    pub sorted_runs: AtomicU64,
    /// Open records a scan batch copied from their slot's window
    pub scan_window_records: AtomicU64,
    /// Records a scan batch answered with no record check: open ones this run wrote, and sealed ones read under the batch's
    /// counts. A short payload still matched its head's stored sum
    pub scan_trusted_records: AtomicU64,
    /// Compressed values a scan batch restored and held in their leaves
    pub scan_restored_values: AtomicU64,
    /// Counts a sorted index answered alone
    pub index_counts: AtomicU64,
    /// Open rows entered in their sorted index ahead of their seal
    pub rows_entered: AtomicU64,
    /// Scan batches whose two or more records came in file order and skipped the sort
    pub scan_batches_presorted: AtomicU64,
    /// Row blocks a merge's install couldn't read to move sorted entries, whose keys ask the footers once the inputs go
    pub sorted_moves_missed: AtomicU64,
    /// Sorted indexes the reserve job dropped whole, since open: under pressure, or a marked index whose entries outgrew its room
    /// once the rows on disk fit it
    pub sorted_drops: AtomicU64,
    /// Dropped sorted indexes a refill brought back, since open
    pub sorted_refills: AtomicU64,
    /// Seals and merges whose table or directory lines couldn't come into memory, each retried later
    pub populate_failures: AtomicU64,
    /// Asks the reserve job's next step to hand every free write index shard's node pages back and give their empty extents back,
    /// for the tests that race walks against node pages going back
    #[cfg(feature = "test-hooks")]
    pub release_node_pages: AtomicBool,
    /// Shards of the spot index and the block caches the ladder gave back, since open
    pub cache_shards_given: AtomicU64,
    /// What open shared the caches and the sorted indexes from, so the store shares them again at run time. None for a reader and
    /// for a sim's exact indexes, whose sizes stay as declared
    pub rebalance_plan: Option<crate::engine::rebalance::RebalancePlan>,
    /// The shards each whole cache may bring back, in whole_caches' order. A rebalance lowers one, and nothing raises it again
    /// before a reopen
    pub cache_ceilings: [AtomicUsize; 4],
    /// The shards each block cache has grown to from its floor, in whole_caches' order, which the job doubles when a cache pushes
    /// out blocks that were read. The spot index grows by its own tables and keeps no floor here
    pub cache_floors: [AtomicUsize; 4],
    /// Each cache's hot evictions the job saw at its last look
    pub cache_hot_seen: [AtomicU64; 4],
    /// Times a rebalance moved room from the caches to a sorted index, since open
    pub rebalances: AtomicU64,
    /// Sorted indexes past their room that the open-time rule gives no more, since the caches are at their floor or the cap is
    /// shared out, as the last rebalance found them
    pub indexes_at_cap: AtomicU64,
    /// Held by a drop of a sorted index and by the end of its refill with the recount, so a column's counts stop and start in the
    /// order its index leaves and comes back
    pub sorted_drop_lock: Mutex<()>,
    /// Time and footer bytes the open's fill of the sorted indexes took
    pub sorted_fill_ns: AtomicU64,
    pub sorted_fill_bytes: AtomicU64,
    /// Syncs of the volumes' records, the row job's and a writer's own
    pub data_syncs: AtomicU64,
    /// Caller operations, so maintenance can tell callers are busy
    pub caller_ops: CallerCounts,
    /// The line writers wait on, shared with every volume
    pub progress: Arc<WakeLine>,
    /// The line writers wait on for an open slot: a slot that frees and a segment made move it, and nothing else
    pub slot_line: WakeLine,
    pub is_arena_full: AtomicBool,
    pub arena_fill: AtomicU64,
    pub unlinks_refused: AtomicU64,
    pub memory_budget: ByteCount,
    /// The most a raised target may reach, max_memory or the budget
    pub max_memory: ByteCount,
    /// The budget the config asked for, above the one in force when the host had less free at open
    pub budget_asked: ByteCount,
    /// The memory the store holds itself to now, which set_memory_target moves between the least budget and the budget
    pub memory_target: AtomicU64,
    /// The heap the store holds outside its rooms, measured once open has built everything, which the ladder counts beside them
    pub fixed_heap: AtomicU64,
    /// Since when the store has held well under its target, or 0, so caps the ladder lowered rise only after the decay
    pub under_since: AtomicU64,
    /// Set while the host has less than half its margin free, so the ladder gives back what the host lacks
    pub is_under_pressure: AtomicBool,
    /// Set while the ladder could not bring the store down to its target with what the pools can give
    pub is_target_short: AtomicBool,
    /// Set while the group's room past what the kernel can't evict is under twice the margin, so the reserve job looks often
    pub is_host_tight: AtomicBool,
    /// Set while a whole cache has shards away and the job brings one back a step, so the next step comes soon
    pub is_bringing_back: AtomicBool,
    /// Ladder steps that found the store under pressure since open, which a scrape sees whatever moment it reads
    pub pressed_steps: AtomicU64,
    /// Steps the reserve job has run
    pub reserve_steps: AtomicU64,
    /// Where the store learns of memory pressure, chosen as the jobs start
    pub pressure_source: OnceLock<PressureSource>,
    /// The thread that waits on the kernel's pressure trigger, which close stops
    pub pressure_watch: Mutex<Option<PressureWatch>>,
    /// Set by a trigger event, and taken by the next ladder step
    pub is_pressure_fired: AtomicBool,
    pub pressure_events: AtomicU64,
    /// The control group's oom and oom_kill events at the last ladder step, so a step that sees them grow counts as pressure
    pub reclaim_failures: AtomicU64,
    pub seal_heap: AtomicU64,
    pub walk_heap: AtomicU64,
    pub worker_priority: Mutex<WorkerPriority>,
    pub pick_holds: [AtomicU64; PICK_KINDS.len()],
    pub workers: Workers<Backend::Task>,
    pub compaction_heap: AtomicU64,
    pub admission: Admission,
    pub job_count: AtomicU64,
    pub row_task: OnceLock<Backend::Task>,
    pub reserve_task: OnceLock<Backend::Task>,
    pub read_tasks: Vec<OnceLock<Backend::Task>>,
    pub read_pool: ReadPool,
    pub ring: Option<ReadRing<Backend::Ring>>,
    pub ring_task: OnceLock<Backend::Task>,
    pub ring_record_readers: Pool<RecordReader>,
    pub ring_footer_readers: Pool<FooterReader>,
    pub is_read_only: bool,
    pub complete: Vec<Option<CompleteTable>>,
    /// Each column's sorted index, for a column that declares one
    pub sorted: Vec<Option<SortedKeys>>,
    /// What open gave each sorted index: asked, got and the rows those hold
    pub sorted_sizes: Vec<Option<crate::engine::reel_store::SortedSize>>,
    pub complete_images: Vec<Option<Mutex<ImageFiles>>>,
    pub complete_cache: Option<BlockCache>,
    pub complete_line_bytes: ByteCount,
    pub seal_tasks: Vec<OnceLock<Backend::Task>>,
    pub planner_task: OnceLock<Backend::Task>,
    /// The scrub, on its own thread in the idle I/O class
    pub scrub_task: OnceLock<Backend::Task>,
    pub index_waiters: AtomicU64,
    pub cues: CueTable,
    pub is_stopping: AtomicBool,
}

/// A held open-slot pin, released when dropped
#[derive(Debug)]
pub struct SlotPin<'state, File> {
    pub file: File,
    pub recovered_end: FileOffset,
    slot: &'state SlotFile<File>,
}

impl<File> Drop for SlotPin<'_, File> {
    fn drop(&mut self) {
        self.slot.pins.fetch_sub(1, Ordering::AcqRel);
    }
}

impl<File: Clone> SlotFile<File> {
    /// Start an empty slot
    pub fn new() -> Self {
        let slot = Self {
            data: RwLock::new(None),
            leaving_rows: Mutex::new(None),
            pins: AtomicU32::new(0),
            volume: AtomicUsize::new(0),
            segment: AtomicU64::new(NO_SLOT_SEGMENT),
        };
        // some platforms set a lock up at its first use, and that's a job for open
        drop(hold(&slot.leaving_rows));
        slot
    }

    /// Hold the file the slot holds now, whatever its segment, or return nothing when it holds none. A seal closes the file only once
    /// the pins are gone, so a write through this pin never meets a closed descriptor or one the number went on to
    pub fn pin_current(&self) -> Option<SlotPin<'_, File>> {
        let guard = match self.data.read() {
            Ok(guard) => guard,
            Err(poisoned) => crate::guard::recover(poisoned),
        };
        let held = guard.as_ref()?;
        let (file, recovered_end) = (held.file.clone(), held.recovered_end);
        self.pins.fetch_add(1, Ordering::AcqRel);
        Some(SlotPin { file, recovered_end, slot: self })
    }

    /// Hold a segment's file for a read, or return nothing when the slot has moved on from it
    pub fn pin(&self, segment: SegmentNumber) -> Option<SlotPin<'_, File>> {
        let guard = match self.data.read() {
            Ok(guard) => guard,
            Err(poisoned) => crate::guard::recover(poisoned),
        };
        let held = guard.as_ref()?;
        if held.segment != segment {
            return None;
        }
        let (file, recovered_end) = (held.file.clone(), held.recovered_end);
        self.pins.fetch_add(1, Ordering::AcqRel);
        Some(SlotPin { file, recovered_end, slot: self })
    }

    /// Set the slot's file
    pub fn set(&self, file: Option<SlotData<File>>) {
        let mut guard = match self.data.write() {
            Ok(guard) => guard,
            Err(poisoned) => crate::guard::recover(poisoned),
        };
        self.segment.store(file.as_ref().map_or(NO_SLOT_SEGMENT, |data| data.segment.0), Ordering::Release);
        *guard = file;
    }

    /// Count the reads still holding the slot
    pub fn pin_count(&self) -> u32 {
        self.pins.load(Ordering::Acquire)
    }
}

impl<File: Clone> Default for SlotFile<File> {
    fn default() -> Self {
        Self::new()
    }
}

impl<Backend: Io> EngineState<Backend> {
    /// Find a declared column
    pub fn column(&self, column: ColumnId) -> Result<ColumnInfo, StoreError> {
        match self.columns[column.0 as usize] {
            Some(info) => Ok(info),
            None => Err(StoreError::UnknownColumn { column }),
        }
    }

    /// Read how big a column's row blocks can get, with a column no store declares taking the usual size
    pub fn block_bytes_of(&self, column: ColumnId) -> usize {
        self.columns[column.0 as usize].map_or(ROW_BLOCK_BYTES, |info| info.block_bytes())
    }

    /// Read the write mark a new read starts from
    pub fn read_point(&self, volume: &Volume<Backend>) -> WritePlace {
        volume.order.mark()
    }

    /// Count a summary row that did not fit
    pub fn note_dropped_row(&self) {
        self.dropped_summary_rows.fetch_add(1, Ordering::AcqRel);
    }

    /// Count summary rows given up for rows that must stay
    pub fn note_dropped_rows(&self, rows: u64) {
        self.dropped_summary_rows.fetch_add(rows, Ordering::AcqRel);
    }

    /// Write a volume's summary whole from a copy, so no lock is held over the writes, and one save runs at a time
    pub fn save_summary(&self, volume: &Volume<Backend>) -> Result<(), Error> {
        // a save follows every change to the live records, so the scans' weigh of the cache follows them too
        self.weigh_scan_cache(volume);
        volume.summary_buffer.with(|buffer| {
            let started = self.io.now();
            let cpu_started = thread_cpu();
            buffer.clear();
            let rows = hold(&volume.summary);
            buffer.extend_from_slice(rows.bytes());
            let forward = rows.highest_forward;
            drop(rows);
            // both copies already hold these rows, as after a clean close and the open that follows it
            let saving = SavedSummary::of(&buffer[..], forward);
            if *hold(&volume.saved_summary) == Some(saving) {
                return self.save_dead_bits_if_due(volume);
            }
            volume.summary_saves.fetch_add(1, Ordering::Relaxed);
            let bytes = buffer.len() as u64;
            self.note_unit(UnitKind::SummaryCopy, bytes, started, cpu_started);
            let saved = write_summary(&self.io, &volume.summary_paths, self.read_point(volume), forward, &buffer[..]);
            // a failed save can leave one copy new and one old
            *hold(&volume.saved_summary) = saved.is_ok().then_some(saving);
            self.note_unit(UnitKind::SummarySave, bytes, started, cpu_started);
            self.note_written(WriteSource::Summaries, ByteCount(bytes));
            // the bits are a saving of work, so a save of them that fails leaves the summary saved and its rows ask
            let _bits = self.save_dead_bits_if_due(volume);
            saved
        })
    }

    /// Check the saved limit or segment counter is more than half used
    pub fn needs_reservation(&self) -> bool {
        let next_segment = self.next_segment.load(Ordering::Acquire);
        let reserved = self.reserved_segment.load(Ordering::Acquire);
        self.places.left() < PLACE_RUN / 2 || reserved.saturating_sub(next_segment) < SEGMENT_NUMBER_BATCH / 2
    }

    /// Save the next limit and segment counter to every live root, and publish them once a root holds them,
    /// so no place goes out above what a root saved: a root that can't take them fails its volume alone, no
    /// lock is held over the writes, and one save runs at a time. Return false when no root took them
    pub fn reserve_ahead(&self) -> bool {
        if self.is_reserving.swap(true, Ordering::AcqRel) {
            return true;
        }

        let mut bytes = mem::take(&mut *hold(&self.superblock_bytes));
        let (limit, reserved) = {
            let mut superblock = hold(&self.superblock);
            let next_segment = self.next_segment.load(Ordering::Acquire).max(superblock.next_segment.0);
            superblock.place_limit = WritePlace(superblock.place_limit.0 + PLACE_RUN);
            superblock.next_segment = SegmentNumber(next_segment + SEGMENT_NUMBER_BATCH);
            superblock.revision += 1;
            superblock.write_bytes(&mut bytes);
            (superblock.place_limit, superblock.next_segment)
        };

        let mut is_held = false;
        for volume in &self.volumes {
            for paths in &volume.superblock_paths {
                if volume.has_failed() {
                    continue;
                }
                match Superblock::write_file(&self.io, paths, &bytes) {
                    Ok(()) => is_held = true,
                    Err(_failed) => volume.fail(),
                }
            }
        }

        *hold(&self.superblock_bytes) = bytes;
        if is_held {
            self.places.set_limit(limit);
            self.reserved_segment.store(reserved.0, Ordering::Release);
        }
        self.is_reserving.store(false, Ordering::Release);
        is_held
    }

    /// Take the next segment number, and only save more here when the job has fallen a whole batch behind
    pub fn next_segment_number(&self) -> Result<SegmentNumber, StoreError> {
        let number = self.next_segment.fetch_add(1, Ordering::AcqRel);
        while number >= self.reserved_segment.load(Ordering::Acquire) {
            if !self.reserve_ahead() {
                return Err(StoreError::Io {
                    action: "saving a superblock",
                    source: Error::other("no root took the next reservation"),
                });
            }
            if number >= self.reserved_segment.load(Ordering::Acquire) {
                self.pause_for(PauseCause::Reservation);
            }
        }
        Ok(SegmentNumber(number))
    }

    /// Take a ready free open slot for a volume. With none ready and some away, the reserve job brings one back and wakes the slot
    /// line, which the caller waits on
    pub fn take_slot(&self, volume: usize) -> Option<OpenSlot> {
        let Some(slot) = hold(&self.free_slots).pop() else {
            if !hold(&self.away_slots).is_empty()
                && let Some(task) = self.reserve_task.get()
            {
                task.wake();
            }
            return None;
        };
        self.slot_files[slot.0 as usize].volume.store(volume, Ordering::Release);
        Some(slot)
    }

    /// Move a slot's buffers' pages: give them back while it is away, or bring them back into memory on this thread, and return
    /// the bytes. A new segment resets the queue and the windows before it uses them
    pub fn move_slot_pages(&self, slot: OpenSlot, is_give: bool) -> u64 {
        let index = slot.0 as usize;
        let mut moved = 0;
        {
            let mut queue = hold(&self.queues[index]);
            moved += if is_give { queue.filling.give_back_pages() } else { queue.filling.take_back_pages() };
        }
        if let Some(group) = hold(&self.spare_groups[index]).as_mut() {
            moved += if is_give { group.give_back_pages() } else { group.take_back_pages() };
        }
        moved as u64 + self.move_window_pages(index, is_give)
    }

    /// Move the pages of a slot's two windows, which only an owner of the slot touches
    fn move_window_pages(&self, index: usize, is_give: bool) -> u64 {
        let mut moved = 0;
        for window in &self.windows[index] {
            let (start, capacity) = window.room();
            moved += if is_give { crate::pool_room::give_back_list(start, 0, capacity) } else { crate::pool_room::take_back_whole(start, capacity) };
        }
        moved as u64
    }

    /// Check a slot is free
    pub fn has_free_slot(&self) -> bool {
        !hold(&self.free_slots).is_empty()
    }

    /// Read the memory the store holds now: the heap measured at open less what the caches, the compress shares and the jobs' own
    /// buffers have given back, every room's bytes in memory and the lists that grow with the segments. The ladder holds the store
    /// to its target by this, and the report gives it
    /// Read the bytes the block caches' present shards hold in their mappings. The mappings sit outside the allocator, so a shard
    /// given back leaves this count and no given count
    pub fn block_caches_present(&self) -> u64 {
        [Some(&self.row_cache), Some(&self.filter_cache), self.complete_cache.as_ref()]
            .into_iter()
            .flatten()
            .map(|cache| cache.mapped_bytes().saturating_sub(cache.given_bytes()))
            .sum()
    }

    pub fn held_bytes(&self) -> u64 {
        let rooms: u64 = self.pool_rooms.iter().map(|room| room.committed() as u64).sum();
        let given = crate::engine::reserve_job::caches_given_back(self) + self.shares_given_bytes.load(Ordering::Acquire) + self.job_buffers_given.load(Ordering::Acquire);
        (self.fixed_heap.load(Ordering::Acquire) + rooms + self.lists_in_memory()).saturating_sub(given)
    }

    /// Note an idle job's quiet spell reaches the decay at this time, so the reserve job wakes it then
    pub fn note_idle_deadline(&self, deadline: Nanoseconds) {
        self.idle_deadline.fetch_min(deadline.0, Ordering::AcqRel);
    }

    /// Give a slot back once nothing uses it
    pub fn free_slot(&self, slot: OpenSlot) {
        self.slot_freed_at[slot.0 as usize].store(self.io.now().0.max(1), Ordering::Release);
        hold(&self.free_slots).push(slot);
        self.slot_line.wake();
    }

    /// Note the callers so far on every volume, and read when the last of them could go quiet: a test cools to this time
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn quiet_at(&self, now: Nanoseconds) -> Nanoseconds {
        let total = self.caller_ops.total();
        let mut quiet = now;
        for volume in self.volumes.iter() {
            volume.note_callers(total, now);
            quiet = quiet.max(volume.quiet_at());
        }
        quiet
    }

    /// Read a volume's load: what the planner step under way worked out, or worked out now for a caller outside a step
    pub fn load_of(&self, volume: &Volume<Backend>, now: Nanoseconds) -> Load {
        if !volume.load.is_current() {
            self.refresh_load(volume, now);
        }
        volume.load.get()
    }

    /// Work out a volume's load once for a planner step: callers, the hot window, the table and park, and the disk's room. Every
    /// decision in the step, the lanes' picks and the walk's cap read what this keeps. The disk's room is read once a period
    pub fn refresh_load(&self, volume: &Volume<Backend>, now: Nanoseconds) {
        volume.note_callers(self.caller_ops.total(), now);
        let is_disk_short =
            if volume.load.is_disk_check_due(now) { !has_disk_room(self, volume, ByteCount(0), false) } else { volume.load.get().is_disk_short };
        let load = Load {
            is_busy: volume.is_caller_active(now),
            is_hot: volume.is_hot(now),
            is_ingesting: volume.is_ingesting(now),
            is_table_short: volume.is_short_of_room(),
            is_disk_short,
        };
        volume.load.set(load, volume.quiet_at(), volume.hot_until());
    }

    /// Count a volume's segments waiting for the dead-byte walk
    pub fn pending_walks(&self, volume: usize) -> usize {
        let rows = hold(&self.volumes[volume].summary);
        rows.orders().walk_count(WalkList::Unwalked) + rows.orders().walk_count(WalkList::Backward)
    }

    /// Count the times a volume's walk has had to try a block again
    pub fn walk_retries(&self, volume: usize) -> u64 {
        self.volumes[volume].walk_retries.load(Ordering::Relaxed)
    }

    /// Check a volume's summary lookup still holds every row
    #[cfg(any(test, feature = "test-hooks"))]
    pub fn is_summary_lookup_whole(&self, volume: usize) -> bool {
        hold(&self.volumes[volume].summary).is_lookup_whole()
    }

    /// Remove a data file that's in no list and say so, or hold it in the park for a retry. A full park leaves it for the next
    /// open, and only an empty file may come this far with one, so the count of those is the report's
    pub fn remove_or_park(&self, volume: &Volume<Backend>, root: &Path, number: SegmentNumber) -> bool {
        let is_gone = match self.io.remove_file(&data_path(root, number)) {
            Ok(()) => true,
            Err(error) => error.kind() == ErrorKind::NotFound,
        };
        // the directory has to know before the rows go: a power cut could keep their removal and lose this one, and a data file
        // with no rows and no tail reads as damage
        let is_gone = is_gone && self.io.sync_directory(root).is_ok();
        if !is_gone {
            if !volume.can_park(1) {
                volume.empties_left.fetch_add(1, Ordering::Relaxed);
            }
            park(volume, None, number, true);
        }
        is_gone
    }

    /// Remove a parked segment's file and close it, after saving the summary if the save that dropped its row failed. Any
    /// failure hands the segment back to stay parked, since no grave may drop while a file that could bring its key back is
    /// on disk
    pub fn clear_parked(
        &self,
        volume: &Volume<Backend>,
        parked: ParkedSegment<Backend::File>,
    ) -> Result<(), ParkedSegment<Backend::File>> {
        // the file goes only behind a saved summary, or open would find a row with no file
        if !parked.is_saved && self.save_summary(volume).is_err() {
            volume.reclaim_retries.fetch_add(1, Ordering::Relaxed);
            return Err(parked);
        }
        for root in &volume.roots {
            // a retry finds the file gone, and its removal still has to reach the directory
            match self.io.remove_file(&data_path(root, parked.segment)) {
                Ok(()) => {},
                Err(error) if error.kind() == ErrorKind::NotFound => {},
                Err(_error) => {
                    volume.reclaim_retries.fetch_add(1, Ordering::Relaxed);
                    return Err(parked);
                },
            }
            // a file open held can still have its rows beside it, and the rows go only once the data file's going is on disk
            if self.io.sync_directory(root).is_err() {
                volume.reclaim_retries.fetch_add(1, Ordering::Relaxed);
                return Err(parked);
            }
            match self.io.remove_file(&rows_path(root, parked.segment)) {
                Ok(()) => {},
                Err(error) if error.kind() == ErrorKind::NotFound => {},
                Err(_error) => {
                    volume.reclaim_retries.fetch_add(1, Ordering::Relaxed);
                    return Err(parked);
                },
            }
            if self.io.sync_directory(root).is_err() {
                volume.reclaim_retries.fetch_add(1, Ordering::Relaxed);
                return Err(parked);
            }
        }
        volume.segments_parked.fetch_sub(1, Ordering::AcqRel);
        if let Some(retired) = parked.retired {
            volume.table.free_retired(&retired);
            self.io.close_file(retired.file);
        }
        Ok(())
    }

    /// Remove a rewrite's output under whichever name it reached and close it. A named output that could still come back at a
    /// crash is handed back, since its rows would answer again from under any grave dropped since
    pub fn remove_output(
        &self,
        volume: &Volume<Backend>,
        output: RewriteOutput<Backend::File>,
    ) -> Result<(), RewriteOutput<Backend::File>> {
        let root = &volume.roots[output.root];
        let path = if output.is_named { data_path(root, output.number) } else { output_path(root, output.number) };
        let removed = self.io.remove_file(&path);
        // a file with no segment's name goes at the next open whatever happens here
        if !output.is_named {
            let _synced = self.io.sync_directory(root);
            self.io.close_file(output.file);
            return Ok(());
        }
        match removed {
            Ok(()) => {},
            Err(error) if error.kind() == ErrorKind::NotFound => {},
            Err(_error) => {
                volume.reclaim_retries.fetch_add(1, Ordering::Relaxed);
                return Err(output);
            },
        }
        if self.io.sync_directory(root).is_err() {
            volume.reclaim_retries.fetch_add(1, Ordering::Relaxed);
            return Err(output);
        }
        self.io.close_file(output.file);
        Ok(())
    }

    /// Give a dead record's whole blocks back, or say it has to wait for a live cue or an unpublished replacement. The count
    /// moves first, so a read at an older point that fails its record check starts over, and one that takes its point after
    /// has the replacement under it. A filesystem that refuses leaves the record to a rewrite
    pub fn free_record(&self, volume: &Volume<Backend>, free: &FreeRecord) -> bool {
        if !volume.can_free_blocks {
            return true;
        }
        if self.read_point(volume) < free.replacement {
            return false;
        }
        self.cues.note_free();
        if self.cues.has_cue_between(volume.id.0 as usize, free.place, free.replacement) {
            return false;
        }
        let start = free.offset.0.next_multiple_of(FREE_BLOCK_BYTES);
        let end = (free.offset.0 + free.length.0) / FREE_BLOCK_BYTES * FREE_BLOCK_BYTES;
        if let (Some(pin), true) = (volume.table.pin(free.segment), start < end) {
            let length = ByteCount(end - start);
            let held = pin.file.held_bytes();
            if pin.file.free_range(FileOffset(start), length).is_ok()
                && let (Ok(before), Ok(after)) = (held, pin.file.held_bytes())
            {
                let freed = before.0.saturating_sub(after.0);
                volume.bytes_freed.fetch_add(freed, Ordering::AcqRel);
                hold(&volume.summary).note_freed(free.segment, freed);
            }
        }
        true
    }
    /// Count the segments with filters the arena lacks, and their columns. Gets read those filters through the block cache
    pub fn arena_left_out(&self) -> (SegmentCount, usize) {
        let (mut segments, mut columns) = (0, 0);
        for volume in &self.volumes {
            let rows = hold(&volume.summary);
            for row in rows.rows().filter(|row| !row.facts.is_damaged && !self.filter_arena.has_filters(row.facts.segment)) {
                let searched = (0..MAX_COLUMNS).map(|id| ColumnId(id as u8)).filter(|column| self.complete_table(*column).is_none());
                let left = searched.filter(|column| volume.table.column_blocks(row.facts.segment, *column).is_some()).count();
                segments += u64::from(left > 0);
                columns += left;
            }
        }
        (SegmentCount(segments), columns)
    }

    /// Add up the rows of the segments whose filters the arena holds
    pub fn arena_rows(&self) -> u64 {
        let mut total = 0;
        for volume in &self.volumes {
            let rows = hold(&volume.summary);
            for row in rows.rows().filter(|row| self.filter_arena.has_filters(row.facts.segment)) {
                total += rows_of(&row);
            }
        }
        total
    }

    /// Note whether filters wait for the arena, and keep how long the first fill took after open
    pub fn note_arena(&self, has_filters_left: bool) {
        self.is_arena_full.store(!has_filters_left, Ordering::Release);
        if !has_filters_left && self.arena_fill.load(Ordering::Relaxed) == 0 {
            let took = self.io.now().0.saturating_sub(self.opened_at.0);
            self.arena_fill.store(took.max(1), Ordering::Relaxed);
        }
    }

    /// Map a maintenance job's region when its need fits the host's free memory past the reserve, or when no region is held,
    /// and count a wait when it doesn't
    pub fn admit(&self, role: JobRole, need: ByteCount, may_floor: bool) -> Option<Region> {
        let admit = self.decide_admit(role, need, may_floor)?;
        self.map_admitted(&admit)
    }

    /// Decide a job's need against the host's free memory past the reserve, or let it in when no region is held, and count
    /// it held with no mapping yet, so the job maps on its own thread. A refused start counts a wait
    pub fn decide_admit(&self, role: JobRole, need: ByteCount, may_floor: bool) -> Option<Admit> {
        let memory = self.io.host_memory();
        let footers = ByteCount(self.volumes.iter().map(|volume| hold(&volume.summary).footer_bytes().0).sum());
        let reserve = reserve_for(memory.reserve_total(), footers);
        self.admission.note_reading(memory.free(), reserve);
        let decision = self.admission.decide(need, room_for(&memory, reserve));
        // a need the floor may not take waits, and only a start with no smaller need to try counts the wait
        let is_admitted = matches!(decision, Decision::Admit) || (decision == Decision::Floor && may_floor);
        if !is_admitted {
            if may_floor {
                self.admission.waits.fetch_add(1, Ordering::Relaxed);
            }
            return None;
        }
        self.admission.take(role, need, decision == Decision::Floor);
        Some(Admit { role, need })
    }

    /// Map an admitted need, its pages faulted in here, or give the admission back and count a wait when the map fails
    pub fn map_admitted(&self, admit: &Admit) -> Option<Region> {
        let Ok(region) = Region::map(admit.need) else {
            self.admission.give_back(admit.role, admit.need, ByteCount(0));
            self.admission.waits.fetch_add(1, Ordering::Relaxed);
            return None;
        };
        self.admission.mapped_total.fetch_add(region.mapped_bytes().0, Ordering::Relaxed);
        Some(region)
    }

    /// Note a job gave its region back at the need it was admitted with, and the bytes its lists wrote
    pub fn give_back(&self, role: JobRole, need: ByteCount, touched: ByteCount) {
        self.admission.give_back(role, need, touched);
    }

    /// Bring the planner back to every volume's compaction
    pub fn ask_compaction(&self) {
        for volume in &self.volumes {
            volume.wants_compaction.store(true, Ordering::Release);
        }
        if let Some(task) = self.planner_task.get() {
            task.wake();
        }
    }

    /// Keep a slot only if no job started since the counts were read, and give it back if one did
    pub fn pin_holds(&self, slot: usize, counts: JobCounts) -> bool {
        let is_held = self.cues.counts() == counts;
        if !is_held {
            self.cues.release(slot);
        }
        is_held
    }

    /// Drop the covers a published one holds inside it, unless a live cue reads below it and still needs them
    pub fn drop_covers_inside(&self, volume: &Volume<Backend>, cover: &Cover) {
        self.drop_covers_found(volume, cover, volume.covers.has_inside(cover));
    }

    /// Drop the covers a published one holds inside it, when its add already found some inside
    pub fn drop_covers_found(&self, volume: &Volume<Backend>, cover: &Cover, has_inside: bool) {
        if !has_inside {
            return;
        }
        self.cues.note_reclaim();
        if !self.cues.has_cue_below(volume.id.0 as usize, cover.place) {
            volume.covers.drop_inside(cover);
        } else {
            // the cue's going looks again, or this cover would stay past its need
            volume.has_kept_covers.store(true, Ordering::Release);
        }
    }

    /// Report the heap each structure holds
    pub fn memory_report(&self) -> MemoryReport {
        let (arena_segments_left_out, arena_columns_left_out) = self.arena_left_out();
        let (arena_used, arena_room) = self.filter_arena.used_bytes();
        let mut report = MemoryReport {
            budget: self.memory_budget,
            pool_committed: ByteCount(self.pool_rooms.iter().map(|room| room.committed() as u64).sum()),
            pool_shares: ByteCount(self.pool_rooms.iter().map(|room| room.share() as u64).sum()),
            pools_held_to_share: self.pool_rooms.iter().filter(|room| room.is_held_to_share()).count() as u64,
            budget_asked: self.budget_asked,
            pools_short: self.pool_rooms.iter().filter(|room| room.is_short()).count(),
            pool_given_back: ByteCount(self.pool_rooms.iter().map(|room| room.given_back()).sum()),
            memory_target: ByteCount(self.memory_target.load(Ordering::Acquire)),
            memory_held: ByteCount(self.held_bytes()),
            is_under_pressure: self.is_under_pressure.load(Ordering::Acquire),
            is_target_short: self.is_target_short.load(Ordering::Acquire),
            pressure_source: self.pressure_source.get().copied().unwrap_or_default(),
            pressure_events: self.pressure_events.load(Ordering::Relaxed),
            pressed_steps: self.pressed_steps.load(Ordering::Relaxed),
            sorted_drops: self.sorted_drops.load(Ordering::Relaxed),
            sorted_refills: self.sorted_refills.load(Ordering::Relaxed),
            populate_failures: self.populate_failures.load(Ordering::Relaxed),
            compress_given_back: ByteCount(self.shares_given_bytes.load(Ordering::Acquire)),
            job_buffers_given: ByteCount(self.job_buffers_given.load(Ordering::Acquire)),
            spot_absent_shards: self.spot.absent_shards() as u64,
            block_absent_shards: (self.row_cache.absent_shards() + self.filter_cache.absent_shards() + self.complete_cache.as_ref().map_or(0, BlockCache::absent_shards)) as u64,
            cache_shards_given: self.cache_shards_given.load(Ordering::Relaxed),
            cache_ceilings: crate::engine::rebalance::cache_ceilings(self).map(ByteCount),
            cache_present: crate::engine::rebalance::cache_present(self).map(ByteCount),
            index_past_share: ByteCount(self.sorted.iter().flatten().map(|index| index.room().ceiling().saturating_sub(index.room().share()) as u64).sum()),
            rebalances: self.rebalances.load(Ordering::Relaxed),
            indexes_at_cap: self.indexes_at_cap.load(Ordering::Relaxed),
            write_index: self.index.heap_bytes(),
            spot_cache: self.spot.heap_bytes(),
            record_cache: self.record_cache.heap_bytes(),
            dead_bits: ByteCount(self.volumes.iter().map(|volume| volume.dead_bits.heap_bytes().0 + volume.bits_save_bytes()).sum()),
            complete_tables: ByteCount(self.complete.iter().flatten().map(|table| table.heap_bytes().0).sum()),
            sorted_indexes: ByteCount(self.sorted.iter().flatten().map(|index| index.heap_bytes().0).sum()),
            block_cache: ByteCount(self.filter_arena.heap_bytes().0 + self.filter_cache.heap_bytes().0 + self.row_cache.heap_bytes().0 + self.complete_cache_bytes()),
            footer_space: ByteCount(self.seal_heap.load(Ordering::Acquire) + self.walk_heap.load(Ordering::Acquire)),
            compaction: ByteCount(self.compaction_heap.load(Ordering::Acquire)),
            thread_stacks: ByteCount(self.job_count.load(Ordering::Acquire) * self.io.job_stack_bytes().0),
            open_slots: self.queues.len(),
            maintenance_workers: self.sizing.workers,
            is_read_only: self.is_read_only,
            read_threads: self.read_tasks.len(),
            read_slots: self.read_pool.slot_count(),
            least_budget: self.sizing.least_budget,
            room: self.sizing.room,
            open_time: Nanoseconds(self.open_time.load(Ordering::Acquire)),
            prefault_time: Nanoseconds(self.prefault_time.load(Ordering::Acquire)),
            huge_pages: ByteCount(self.huge_pages.load(Ordering::Acquire)),
            is_arena_full: self.is_arena_full.load(Ordering::Acquire),
            arena_segments_left_out,
            arena_columns_left_out,
            arena_used,
            arena_room,
            arena_rows: self.arena_rows(),
            entry_line: self.sizing.entry_line,
            disk_bytes: ByteCount(self.volumes.iter().filter_map(|volume| volume.disk_bytes).map(|bytes| bytes.0).sum()),
            disk_covered: ByteCount(self.volumes.iter().map(|volume| volume.disk_covered.0).sum()),
            ..MemoryReport::default()
        };
        for (index, directory) in self.directories.iter().enumerate().filter_map(|(index, directory)| Some((index, directory.as_ref()?))) {
            report.block_indexes = ByteCount(report.block_indexes.0 + directory.heap_bytes().0);
            report.list_committed = ByteCount(report.list_committed.0 + directory.heap_bytes().0);
            // a volume's columns share one spare, which counts once
            let is_first = !self.directories[..index].iter().flatten().any(|earlier| earlier.shares_spare(directory));
            if is_first {
                report.block_indexes = ByteCount(report.block_indexes.0 + directory.spare_bytes().0);
                report.list_committed = ByteCount(report.list_committed.0 + directory.spare_bytes().0);
            }
        }
        for volume in &self.volumes {
            report.segment_table = ByteCount(report.segment_table.0 + volume.table.heap_bytes().0);
            report.list_committed = ByteCount(report.list_committed.0 + volume.table.lines_in_memory());
            report.damaged_spans = ByteCount(report.damaged_spans.0 + volume.damage.heap_bytes().0);
            report.range_deletes = ByteCount(report.range_deletes.0 + volume.covers.heap_bytes().0);
            let buffer = volume.summary_buffer.heap_bytes(|buffer| ByteCount(buffer.heap_bytes() as u64));
            report.summary = ByteCount(report.summary.0 + hold(&volume.summary).heap_bytes().0 + buffer.0);
        }
        // the write index's key tables and the filter arena grow the same way, and count in their heaps too
        report.list_committed = ByteCount(report.list_committed.0 + self.index.key_tables_in_memory() + self.filter_arena.ready_bytes() + self.spot.tables_in_memory() + self.record_cache.indexes_in_memory() + self.block_caches_present());
        let readers = self.record_readers.heap_bytes(RecordReader::heap_bytes);
        let footers = self.footer_readers.heap_bytes(FooterReader::heap_bytes);
        report.read_buffers = ByteCount(readers.0 + footers.0 + self.job_footer_readers.heap_bytes(FooterReader::heap_bytes).0);
        report.scans = self.scan_heap;
        // the tables and their block lines come on top of the budget
        // the declared indexes come out of the budget, so the report's budget is the one number the store was given
        let ring_readers = self.ring_record_readers.heap_bytes(RecordReader::heap_bytes).0 + self.ring_footer_readers.heap_bytes(FooterReader::heap_bytes).0;
        let ring = self.ring.as_ref().map_or(0, |ring| ring.heap_bytes().0 + ring.driver.heap_bytes().0);
        // each complete and sorted column keeps a chunk its image goes through at close and at open
        let images: u64 = self.complete_images.iter().flatten().map(|files| hold(files).chunk.len() as u64).sum();
        report.read_buffers = ByteCount(report.read_buffers.0 + self.read_pool.heap_bytes().0 + ring + ring_readers + images);
        let encoders = self.encoders.heap_bytes(RecordEncoder::heap_bytes);
        let shares = self.stored_shares.heap_bytes(|share| ByteCount(share.capacity() as u64));
        report.compress_buffers = ByteCount(encoders.0 + shares.0);
        let batch_rows = self.batch_rows.heap_bytes(RowGroupBuffer::heap_bytes);
        let batch_lengths = self.batch_lengths.heap_bytes(|lengths| ByteCount((lengths.capacity() * size_of::<u32>()) as u64));
        let batch_records = self.batch_records.heap_bytes(|records| ByteCount(records.capacity() as u64));
        report.queues = ByteCount(report.queues.0 + batch_rows.0 + batch_records.0 + batch_lengths.0);
        for queue in &self.queues {
            let queue = hold(queue);
            report.queues = ByteCount(report.queues.0 + queue.filling.heap_bytes().0);
        }
        for windows in &self.windows {
            report.queues = ByteCount(report.queues.0 + windows[0].heap_bytes().0 + windows[1].heap_bytes().0);
        }
        for group in &self.spare_groups {
            if let Some(group) = hold(group).as_ref() {
                report.queues = ByteCount(report.queues.0 + group.heap_bytes().0);
            }
        }
        report
    }

    /// Add up the heap the shared parts hold
    /// Read the bytes the lists that grow with the segments hold in memory: every column directory's list, each volume's shared
    /// spare once, and the tables' line lists
    pub fn lists_in_memory(&self) -> u64 {
        let mut total = 0;
        for (index, directory) in self.directories.iter().enumerate().filter_map(|(index, directory)| Some((index, directory.as_ref()?))) {
            total += directory.heap_bytes().0;
            if !self.directories[..index].iter().flatten().any(|earlier| earlier.shares_spare(directory)) {
                total += directory.spare_bytes().0;
            }
        }
        total + self.volumes.iter().map(|volume| volume.table.lines_in_memory()).sum::<u64>() + self.index.key_tables_in_memory() + self.filter_arena.ready_bytes() + self.spot.tables_in_memory() + self.record_cache.indexes_in_memory() + self.block_caches_present()
    }

    pub fn heap_bytes(&self) -> ByteCount {
        self.memory_report().heap_total()
    }
}


/// Keeps the planner aside while a writer waits for index room
#[derive(Debug)]
pub struct IndexWait<'state> {
    waiters: &'state AtomicU64,
}

impl<'state> IndexWait<'state> {
    /// Count one more writer waiting
    pub fn new(waiters: &'state AtomicU64) -> Self {
        waiters.fetch_add(1, Ordering::AcqRel);
        Self { waiters }
    }
}

impl Drop for IndexWait<'_> {
    fn drop(&mut self) {
        self.waiters.fetch_sub(1, Ordering::AcqRel);
    }
}

impl<Backend: Io> EngineState<Backend> {
    /// Check the row at a place is still its key's newest. A failed lookup reads as no
    pub fn is_newest_row(&self, index: usize, column: ColumnId, key: &[u8], place: WritePlace) -> bool {
        self.newest_place(index, column, key) == Some(place)
    }

    /// Find the place of a key's newest row below the read point, as a get finds it: its open row or its newest sealed one. None
    /// when it has none, or the search couldn't say
    pub fn newest_place(&self, index: usize, column: ColumnId, key: &[u8]) -> Option<WritePlace> {
        let volume = &self.volumes[index];
        let read = self.key_read(column, key, self.read_point(volume), false).ok()?;
        let found = self.index.lookup(column, key, read.read_point, volume.view());
        let sealed = in_place(self.search_sealed(&InPlace, volume, &read)).ok()?;
        newest_of(found.row, sealed).place()
    }

    /// Move the count and every volume's mark past a place an open found, so no volume starts below a row it holds
    pub fn resume_past(&self, place: WritePlace) {
        self.places.resume_past(place);
        for volume in &self.volumes {
            volume.order.resume_past(place);
        }
    }
}

impl<Backend: Io> EngineState<Backend> {
    /// Save a volume's exact dead bits, and clear the changed flag first, so a change made during the save saves again and a
    /// failed save leaves the flag as it found it
    pub fn save_dead_bits(&self, volume: &Volume<Backend>) -> Result<(), Error> {
        let was_changed = volume.dead_bits.is_changed.swap(false, Ordering::AcqRel);
        let saved = self.write_dead_bits(volume);
        if saved.is_err() && was_changed {
            volume.dead_bits.is_changed.store(true, Ordering::Release);
        }
        saved
    }

    /// Write a volume's exact dead bits beside its summary, a chunk at a time under its own checksum, through a fresh file moved
    /// into place, so a crash leaves the old file or the new one
    pub fn write_dead_bits(&self, volume: &Volume<Backend>) -> Result<(), Error> {
        let mut save = hold(&volume.bits_save);
        let BitsSave { heads, chunk } = &mut *save;
        match self.io.remove_file(&volume.new_bits_path) {
            Ok(()) => {},
            Err(error) if error.kind() == ErrorKind::NotFound => {},
            Err(error) => return Err(error),
        }
        let file = self.io.create_file(&volume.new_bits_path, ByteCount(0))?;
        let mut at = 0;
        let mut written = Ok(());
        // a page of heads at a time, and an extent that comes or goes between pages is left out or saved twice, which a load
        // takes as a missing bit or the same bits again
        let mut skip = 0;
        loop {
            volume.dead_bits.saved_heads(heads, skip);
            skip += heads.len();
            for head in heads.iter() {
                let head_bytes = head.bytes();
                written = written.and_then(|()| file.write_at(FileOffset(at), &[IoSlice::new(&head_bytes)]));
                at += head_bytes.len() as u64;
                for index in 0..head.words().div_ceil(CHUNK_WORDS) {
                    // an extent that changed under the save writes the rest of its chunks with sums that fail, so open drops it
                    let sum = match volume.dead_bits.copy_chunk(head, index, chunk) {
                        true => chunk_sum(head.segment, index, chunk),
                        false => {
                            let length = (head.words() - index * CHUNK_WORDS).min(CHUNK_WORDS) * size_of::<u64>();
                            chunk.clear();
                            chunk.resize(length, 0);
                            !chunk_sum(head.segment, index, chunk)
                        },
                    };
                    let sum_bytes = sum.to_le_bytes();
                    written = written.and_then(|()| file.write_at(FileOffset(at), &[IoSlice::new(chunk), IoSlice::new(&sum_bytes)]));
                    at += (chunk.len() + sum_bytes.len()) as u64;
                }
        }
        if heads.len() < heads.capacity() {
            break;
        }
        }
        let synced = written.and_then(|()| file.sync());
        self.io.close_file(file);
        synced?;
        self.note_written(WriteSource::Summaries, ByteCount(at));
        volume.bits_saved_at.store(self.io.now().0.max(1), Ordering::Release);
        move_into_place(&self.io, &volume.summary_paths.root, &volume.new_bits_path, &volume.bits_path)
    }

    /// Save the bits once a period has passed since the last save, beside the summary that just went out
    pub fn save_dead_bits_if_due(&self, volume: &Volume<Backend>) -> Result<(), Error> {
        // none before open loaded what the last run saved, or an early save would write over it
        let saved_at = volume.bits_saved_at.load(Ordering::Acquire);
        if saved_at == 0 || self.io.now().0.saturating_sub(saved_at) < DEAD_BITS_SAVE_PERIOD.0 {
            return Ok(());
        }
        self.save_dead_bits(volume)
    }

    /// Load a volume's saved dead bits at open, each segment only where every block's set bits match its count in the summary
    /// open read, and none at all when open found damage
    pub fn load_dead_bits(&self, volume: &Volume<Backend>) -> Result<u64, Error> {
        volume.bits_saved_at.store(self.io.now().0.max(1), Ordering::Release);
        let file = match self.io.open_read_only(&volume.bits_path) {
            Ok(file) => file,
            Err(error) if error.kind() == ErrorKind::NotFound => return Ok(0),
            Err(error) => return Err(error),
        };
        let bytes = read_readable(&file);
        self.io.close_file(file);
        let bytes = bytes?;
        let rows = hold(&volume.summary);
        let loaded = volume.dead_bits.restore(&bytes, |segment, block, set| {
            rows.get(segment).is_some_and(|row| {
                let at = block as usize * size_of::<u32>();
                row.block_dead.get(at..at + size_of::<u32>()).is_some_and(|dead| u32::from_le_bytes(dead.try_into().unwrap_or_default()) == set)
            })
        });
        drop(rows);
        if !hold(&volume.damaged).is_empty() || !volume.damage.is_empty() {
            volume.dead_bits.spoil_all();
        }
        Ok(loaded)
    }
}

/// The compress shares' give-back after a quiet spell. The job counts the large values that took shares, gives the shares back once
/// the decay passes with none, and brings them back when a large put asks, which waits on the line meanwhile
#[derive(Debug)]
pub struct IdleShares {
    /// Encodes of large lz4 values that took shares since open, which a batch makes twice for a value: once to measure it
    pub compressed: AtomicU64,
    /// The count the job saw last, and the time it last moved
    pub seen: AtomicU64,
    pub quiet_since: AtomicU64,
    /// The shares went back for a quiet spell, so a large put waits for them. A give-back for pressure lowers it, and a put stores
    /// its value as written then
    pub is_idle: AtomicBool,
    /// A large put waits for the shares
    pub is_wanted: AtomicBool,
    /// The line a waiting put sleeps on, which moves when the shares come back or pressure keeps them away
    pub line: WakeLine,
    /// Waits large puts took on the line since open
    pub waits: AtomicU64,
}

impl Default for IdleShares {
    fn default() -> Self {
        Self::new()
    }
}

impl IdleShares {
    /// Start with the shares in and nothing counted
    pub fn new() -> Self {
        Self {
            compressed: AtomicU64::new(0),
            seen: AtomicU64::new(0),
            quiet_since: AtomicU64::new(0),
            is_idle: AtomicBool::new(false),
            is_wanted: AtomicBool::new(false),
            line: WakeLine::new(),
            waits: AtomicU64::new(0),
        }
    }

    /// Note the shares came back or went to pressure, so a waiting put looks again
    pub fn end_idle(&self) {
        self.is_idle.store(false, Ordering::Release);
        self.line.wake();
    }
}
