//! A cache of sealed live keys' locations, one slot per key, cold keys out first
//!
//! Each shard of keys splits into small tables, each behind its own lock. A table starts at what the rows on disk need and doubles in
//! place as seals hand it keys, up to its share, so a store whose keys are in sorted columns holds a few pages here. A key's bucket
//! comes from its tag, so a doubling moves each slot to its own bucket or the one a table's old size past it, under one short hold

use std::io::Result;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::RwLock;

use reel_core::units::{ByteCount, FileOffset, WritePlace};

use crate::engine::caller_activity::CallerCounts;
use crate::growing_list::GrowingList;
use crate::pool_room::{give_back_buffer, take_back_buffer, whole_pages};
use crate::index::key_hash::KeyHash;
use crate::guard::Shards;
use crate::index::write_index::{SHARD_COUNT, shard_of};
use crate::region::page_bytes;
use crate::segment::segment_tail::SegmentNumber;

/// Slots a key can land in
pub const BUCKET_SLOTS: usize = 4;
/// Marks an unused slot, which no segment number reaches
pub const NO_SEGMENT: u32 = u32::MAX;
/// Bits a tag starts above, clear of the table bits and the shard bits
pub const TAG_SHIFT: u32 = 28;
/// Bits a key's table within its shard starts above, under the tag's
pub const TABLE_SHIFT: u32 = 20;
/// The most tables a shard splits into
pub const MOST_TABLES: usize = 256;
/// The share a table takes at most, so a doubling holds its lock for a short move
pub const TABLE_BYTES: usize = 256 * 1024;
/// Bits in one word of the clock
pub const CLOCK_WORD_BITS: usize = u64::BITS as usize;
/// Slots planned for every key on disk at open, so a table starts under its doubling load
pub const FLOOR_SLOTS_PER_KEY: u64 = 6;
/// A table doubles once one slot in this many holds a key. A bucket of four overflows for about a key in 250 at a quarter's load
/// and a key in 30 at half, and an overflow pushes a key out for good, so the loss of each step before a doubling adds up
pub const DOUBLING_LOAD_SLOTS: usize = 4;

/// One key's location in a sealed segment
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SpotLocation {
    pub segment: SegmentNumber,
    pub offset: FileOffset,
    pub length: ByteCount,
    pub place: WritePlace,
}

/// One slot: a tag of the key's hash and where the record sits
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SpotSlot {
    pub tag: u32,
    pub segment: u32,
    pub offset: u32,
    pub length: u32,
    pub place: u64,
}

// a slot stays under the 28 bytes a cached key may cost
const _: () = assert!(size_of::<SpotSlot>() < 28);

/// A table's slots, which come into memory as it doubles
#[derive(Debug)]
pub struct SpotShard {
    slots: GrowingList<SpotSlot>,
    bucket_mask: usize,
    /// The most buckets the table's share takes
    most_buckets: usize,
    /// Slots holding a key
    used: usize,
    /// Cleared while the reserve job has the slots' pages given back. An absent table finds nothing and keeps nothing
    is_present: bool,
}

/// The cache, sharded by a hash of the key and split into tables
#[derive(Debug)]
pub struct SpotIndex {
    /// Every table, a shard's together
    pub shards: Shards<SpotShard>,
    clocks: Vec<Vec<AtomicU64>>,
    /// Tables a shard splits into, a power of two
    tables_per_shard: usize,
    /// Tables whose pages are given back
    absent: AtomicUsize,
    /// The shards keys spread over: all of them, or fewer once a rebalance lowered the cache's ceiling by whole shards
    live_shards: AtomicUsize,
    /// Each table's presence, read with no lock so a reader misses an absent table without waiting on a fill
    present: Vec<AtomicBool>,
    /// Bytes the tables given back hold no more
    given: AtomicU64,
    /// Lookups that found a slot for the key. A slot a read then turns down, as older than a row or a false match, counts here too
    pub hits: CallerCounts,
    /// Lookups that found none
    pub misses: CallerCounts,
    /// Each table's inserts that pushed out a key read since the clock last swept its bucket, so a larger table would have kept it
    pub hot_evictions: Vec<AtomicU64>,
    /// Doublings the seals and the job made
    pub doublings: AtomicU64,
    /// Hits whose record failed its check: another key whose tag matched in the bucket, or a record that moved
    pub failed_checks: CallerCounts,
}

impl SpotSlot {
    /// Build an unused slot
    pub fn empty() -> Self {
        Self {
            tag: 0,
            segment: NO_SEGMENT,
            offset: 0,
            length: 0,
            place: 0,
        }
    }

    /// Check whether the slot holds a key
    pub fn is_used(&self) -> bool {
        self.segment != NO_SEGMENT
    }

    /// Read the location back
    pub fn location(&self) -> SpotLocation {
        SpotLocation {
            segment: SegmentNumber(u64::from(self.segment)),
            offset: FileOffset(u64::from(self.offset)),
            length: ByteCount(u64::from(self.length)),
            place: WritePlace(self.place),
        }
    }
}

impl SpotShard {
    /// Reserve a table for its most buckets and bring in its first ones, every slot empty
    pub fn new(first_buckets: usize, most_buckets: usize) -> Result<Self> {
        let mut slots = GrowingList::reserved_exact(most_buckets * BUCKET_SLOTS)?;
        slots.make_ready(first_buckets * BUCKET_SLOTS)?;
        let _filled = slots.extend_from(std::iter::repeat_n(SpotSlot::empty(), first_buckets * BUCKET_SLOTS));
        Ok(Self { slots, bucket_mask: first_buckets - 1, most_buckets, used: 0, is_present: true })
    }

    /// Find the first slot of a key's bucket
    pub fn bucket_of(&self, hash: KeyHash) -> usize {
        (tag_of(hash) as usize & self.bucket_mask) * BUCKET_SLOTS
    }

    /// Find the slot holding a key
    pub fn find(&self, hash: KeyHash) -> Option<usize> {
        if !self.is_present {
            return None;
        }
        let tag = tag_of(hash);
        let bucket = self.bucket_of(hash);
        for index in bucket..bucket + BUCKET_SLOTS {
            let slot = &self.slots[index];
            if slot.is_used() && slot.tag == tag {
                return Some(index);
            }
        }
        None
    }

    /// Check the table is past its doubling load and has room to double
    pub fn wants_doubling(&self) -> bool {
        self.is_present && self.used * DOUBLING_LOAD_SLOTS >= self.slots.len() && (self.bucket_mask + 1) * 2 <= self.most_buckets
    }

    /// Read the bytes the table's slots take in memory
    pub fn ready_bytes(&self) -> usize {
        self.slots.ready_bytes()
    }
}

impl SpotIndex {
    /// Reserve tables that share a part of the budget, each brought in for its part of the keys on disk in the columns that read
    /// through the cache
    pub fn new(share: ByteCount, keys_on_disk: u64) -> Result<Self> {
        let per_shard = share.0 as usize / SHARD_COUNT;
        let tables_per_shard = prev_power_of_two(per_shard / TABLE_BYTES).clamp(1, MOST_TABLES);
        let tables = SHARD_COUNT * tables_per_shard;
        let slot_bytes = size_of::<SpotSlot>() + 1;
        let most_buckets = prev_power_of_two(per_shard / tables_per_shard / (slot_bytes * BUCKET_SLOTS)).max(1);
        // a table covers a whole page at least, so the ladder has a page to give back, and what the keys on disk want past that
        let page_buckets = page_bytes().div_ceil(size_of::<SpotSlot>() * BUCKET_SLOTS).next_power_of_two();
        let wanted_slots = keys_on_disk.saturating_mul(FLOOR_SLOTS_PER_KEY).div_ceil(tables as u64) as usize;
        let first_buckets = wanted_slots.div_ceil(BUCKET_SLOTS).next_power_of_two().max(page_buckets).min(most_buckets);

        let mut shards = Vec::with_capacity(tables);
        let mut clocks = Vec::with_capacity(tables);
        for _table in 0..tables {
            shards.push(RwLock::new(SpotShard::new(first_buckets, most_buckets)?));
            clocks.push((0..(most_buckets * BUCKET_SLOTS).div_ceil(CLOCK_WORD_BITS)).map(|_word| AtomicU64::new(0)).collect());
        }
        Ok(Self {
            shards: Shards(shards),
            clocks,
            tables_per_shard,
            absent: AtomicUsize::new(0),
            live_shards: AtomicUsize::new(SHARD_COUNT),
            present: (0..tables).map(|_table| AtomicBool::new(true)).collect(),
            given: AtomicU64::new(0),
            hits: CallerCounts::default(),
            misses: CallerCounts::default(),
            hot_evictions: (0..tables).map(|_table| AtomicU64::new(0)).collect(),
            doublings: AtomicU64::new(0),
            failed_checks: CallerCounts::default(),
        })
    }

    /// Read the heap the cache holds
    pub fn heap_bytes(&self) -> ByteCount {
        let mut total = 0;
        for table in 0..self.shards.len() {
            total += self.shards.read(table).ready_bytes();
            total += self.clocks[table].capacity() * size_of::<AtomicU64>();
        }
        ByteCount((total as u64).saturating_sub(self.given_bytes()))
    }

    /// Find a key's location, and mark it as recently used
    pub fn lookup(&self, hash: KeyHash) -> Option<SpotLocation> {
        let table = self.table_of(hash);
        if !self.is_present(table) {
            self.misses.note();
            return None;
        }
        let guard = self.shards.read(table);
        let Some(index) = guard.find(hash) else {
            self.misses.note();
            return None;
        };
        self.touch(table, index);
        self.hits.note();
        Some(guard.slots[index].location())
    }

    /// Set the clock bit of a slot
    pub fn touch(&self, table: usize, index: usize) {
        let word = &self.clocks[table][index / CLOCK_WORD_BITS];
        let bit = 1 << (index % CLOCK_WORD_BITS);
        if word.load(Ordering::Relaxed) & bit == 0 {
            word.fetch_or(bit, Ordering::Relaxed);
        }
    }

    /// Check the clock bit of a slot
    pub fn is_touched(&self, table: usize, index: usize) -> bool {
        let word = &self.clocks[table][index / CLOCK_WORD_BITS];
        word.load(Ordering::Relaxed) & (1 << (index % CLOCK_WORD_BITS)) != 0
    }

    /// Clear the clock bit of a slot
    pub fn clear_touch(&self, table: usize, index: usize) {
        let word = &self.clocks[table][index / CLOCK_WORD_BITS];
        word.fetch_and(!(1 << (index % CLOCK_WORD_BITS)), Ordering::Relaxed);
    }

    /// Fill a slot from a read, unless a seal has started handing rows over since the read began. A read never grows a table: the
    /// job does that, off the caller's thread
    pub fn insert_from_read(&self, hash: KeyHash, location: &SpotLocation, is_current: impl Fn() -> bool) {
        let table = self.table_of(hash);
        if !self.is_present(table) {
            return;
        }
        let mut guard = self.shards.write(table);
        if is_current() && !holds_newer(&guard, hash, location.place) {
            self.store(table, &mut guard, hash, location);
        }
    }

    /// Point a key at a new location, taking the slot of a cold key when its bucket is full
    pub fn insert(&self, hash: KeyHash, location: &SpotLocation) {
        let table = self.table_of(hash);
        if !self.is_present(table) {
            return;
        }
        let mut guard = self.shards.write(table);
        self.store(table, &mut guard, hash, location);
    }

    /// Point a key at a location, unless its slot holds a newer place. A seal calls this, so a table past its doubling load
    /// doubles here first, on the seal's thread, before the key can push another out
    pub fn insert_newer(&self, hash: KeyHash, location: &SpotLocation) {
        let table = self.table_of(hash);
        if !self.is_present(table) {
            return;
        }
        let mut guard = self.shards.write(table);
        if guard.wants_doubling() {
            let _doubled = self.double(table, &mut guard);
        }
        if !holds_newer(&guard, hash, location.place) {
            self.store(table, &mut guard, hash, location);
        }
    }

    /// Double every table past its doubling load, one table's lock at a time, and say whether one doubled. The reserve job runs
    /// this for the tables reads filled
    pub fn double_full_tables(&self) -> bool {
        let mut is_doubled = false;
        for table in 0..self.shards.len() {
            if !self.shards.read(table).wants_doubling() {
                continue;
            }
            let mut guard = self.shards.write(table);
            if guard.wants_doubling() {
                is_doubled |= self.double(table, &mut guard);
            }
        }
        is_doubled
    }

    /// Double a table's buckets in place under its lock: a slot whose tag has the old size's bit moves to the bucket that far past
    /// its own, its clock bit with it, and every other stays. Say whether it doubled, which it can't when its pages won't come in
    fn double(&self, table: usize, guard: &mut SpotShard) -> bool {
        let buckets = guard.bucket_mask + 1;
        let slots = buckets * BUCKET_SLOTS;
        if guard.slots.make_ready(slots * 2).is_err() || !guard.slots.extend_from(std::iter::repeat_n(SpotSlot::empty(), slots)) {
            return false;
        }
        for bucket in 0..buckets {
            let mut free = (bucket + buckets) * BUCKET_SLOTS;
            for index in bucket * BUCKET_SLOTS..(bucket + 1) * BUCKET_SLOTS {
                let slot = guard.slots[index];
                if !slot.is_used() || slot.tag as usize & buckets == 0 {
                    continue;
                }
                guard.slots[free] = slot;
                guard.slots[index] = SpotSlot::empty();
                if self.is_touched(table, index) {
                    self.touch(table, free);
                    self.clear_touch(table, index);
                }
                free += 1;
            }
        }
        guard.bucket_mask = buckets * 2 - 1;
        self.doublings.fetch_add(1, Ordering::Relaxed);
        true
    }

    /// Forget a key, unless its slot holds a newer place than this one
    pub fn remove_older(&self, hash: KeyHash, place: WritePlace) {
        let table = self.table_of(hash);
        if !self.is_present(table) {
            return;
        }
        let mut guard = self.shards.write(table);
        if let Some(index) = guard.find(hash).filter(|index| guard.slots[*index].place < place.0) {
            self.empty_slot(table, &mut guard, index);
        }
    }

    /// Empty a slot that holds a key
    fn empty_slot(&self, table: usize, guard: &mut SpotShard, index: usize) {
        guard.slots[index] = SpotSlot::empty();
        guard.used -= 1;
        self.clear_touch(table, index);
    }

    /// Write a location into a key's slot under the table's lock
    pub fn store(&self, table: usize, guard: &mut SpotShard, hash: KeyHash, location: &SpotLocation) {
        if !guard.is_present {
            return;
        }
        let found = guard.find(hash);

        // a slot keeps 32 bits of the number, and an older location must never stay behind
        let Ok(segment) = u32::try_from(location.segment.0) else {
            if let Some(index) = found {
                self.empty_slot(table, guard, index);
            }
            return;
        };

        let index = match found {
            Some(index) => index,
            None => self.pick_slot(table, guard, hash),
        };
        if !guard.slots[index].is_used() {
            guard.used += 1;
        }
        guard.slots[index] = SpotSlot {
            tag: tag_of(hash),
            segment,
            offset: location.offset.0 as u32,
            length: location.length.0 as u32,
            place: location.place.0,
        };
    }

    /// Pick an empty slot, then a cold one, and age the bucket only when every key in it is hot
    pub fn pick_slot(&self, table: usize, guard: &SpotShard, hash: KeyHash) -> usize {
        let bucket = guard.bucket_of(hash);
        for index in bucket..bucket + BUCKET_SLOTS {
            if !guard.slots[index].is_used() {
                return index;
            }
        }

        for index in bucket..bucket + BUCKET_SLOTS {
            if !self.is_touched(table, index) {
                return index;
            }
        }

        for index in bucket..bucket + BUCKET_SLOTS {
            self.clear_touch(table, index);
        }
        self.hot_evictions[table].fetch_add(1, Ordering::Relaxed);
        bucket + tag_of(hash) as usize % BUCKET_SLOTS
    }

    /// Give one table's slot pages back to the kernel, and return the bytes given. Its keys read as missing until it comes back
    pub fn give_back_shard(&self, table: usize) -> usize {
        // a table with no whole page gives nothing, and stays
        let mut guard = self.shards.write(table);
        let bytes = guard.slots.len() * size_of::<SpotSlot>();
        if !guard.is_present || whole_pages(guard.slots.as_mut_ptr().cast(), bytes).is_none() {
            return 0;
        }
        // a reader that loads the flag false misses with no lock taken
        self.present[table].store(false, Ordering::Release);
        guard.is_present = false;
        guard.used = 0;
        self.absent.fetch_add(1, Ordering::AcqRel);
        let given = give_back_buffer(guard.slots.as_mut_ptr().cast(), bytes);
        self.given.fetch_add(given as u64, Ordering::AcqRel);
        given
    }

    /// Bring a table given back into memory again with every slot empty, and say whether it was absent. Readers load the flag false
    /// for the whole fill and miss with no lock taken, so the fill holds up nobody
    pub fn bring_back_shard(&self, table: usize) -> bool {
        let mut guard = self.shards.write(table);
        if guard.is_present {
            return false;
        }
        let bytes = guard.slots.len() * size_of::<SpotSlot>();
        take_back_buffer(guard.slots.as_mut_ptr().cast(), bytes);
        guard.slots.fill(SpotSlot::empty());
        for word in &self.clocks[table] {
            word.store(0, Ordering::Relaxed);
        }
        let given = whole_pages(guard.slots.as_mut_ptr().cast(), bytes).map_or(0, |(_first, length)| length);
        self.given.fetch_sub(given as u64, Ordering::AcqRel);
        guard.is_present = true;
        self.present[table].store(true, Ordering::Release);
        self.absent.fetch_sub(1, Ordering::AcqRel);
        true
    }

    /// Find a key's table: its shard among the live ones, then a table in that shard by bits under the tag
    pub fn table_of(&self, hash: KeyHash) -> usize {
        let shard = shard_of(hash) % self.live_shards.load(Ordering::Acquire).max(1);
        shard * self.tables_per_shard + ((hash.0 >> TABLE_SHIFT) as usize & (self.tables_per_shard - 1))
    }

    /// Spread keys over the shards whose tables the first `tables` are, the rest given back above a lowered ceiling, so every key
    /// keeps a place a reopen at the smaller share would give it. The count only halves, so a key whose shard moves misses until it
    /// is cached again and never reaches the slot an older version of it left. A ceiling under one shard's tables keeps one shard,
    /// whose tables past the ceiling read as missing
    pub fn set_live_shards(&self, tables: usize) {
        // a spot slot answers a get, so the count stays a power of two, rounded down here whatever the caller asks
        let live = (tables / self.tables_per_shard).clamp(1, SHARD_COUNT);
        self.live_shards.store(1 << live.ilog2(), Ordering::Release);
    }

    /// Read the bytes the tables given back hold no more
    pub fn given_bytes(&self) -> u64 {
        self.given.load(Ordering::Acquire)
    }

    /// Check a table is present, with no lock taken
    fn is_present(&self, table: usize) -> bool {
        self.present[table].load(Ordering::Acquire)
    }

    /// Count the tables whose pages are given back
    pub fn absent_shards(&self) -> usize {
        self.absent.load(Ordering::Acquire)
    }

    /// Read the bytes a table's slots take once it has doubled to its share. A rebalance counts every live table at this, so a
    /// ceiling it lowers is one the tables left can't grow past, and a table coming back takes no more
    pub fn shard_bytes(&self) -> usize {
        self.shards.read(0).most_buckets * BUCKET_SLOTS * size_of::<SpotSlot>()
    }

    /// Read the bytes the tables' slots hold in memory, which grow as tables double. The store's held count reads this each time,
    /// as it does the key tables' and the filter arena's
    pub fn tables_in_memory(&self) -> u64 {
        (0..self.shards.len()).map(|table| self.shards.read(table).ready_bytes() as u64).sum()
    }

    /// Count the tables, which the ladder gives back one at a time
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Count the tables a shard splits into
    pub fn tables_per_shard(&self) -> usize {
        self.tables_per_shard
    }

    /// Forget a key
    pub fn remove(&self, hash: KeyHash) {
        let table = self.table_of(hash);
        if !self.is_present(table) {
            return;
        }
        let mut guard = self.shards.write(table);
        if let Some(index) = guard.find(hash) {
            self.empty_slot(table, &mut guard, index);
        }
    }
}

/// Pick the bits that tell keys in one bucket apart, whose low bits pick the bucket too
pub fn tag_of(hash: KeyHash) -> u32 {
    (hash.0 >> TAG_SHIFT) as u32
}

/// Check a key's slot holds a place newer than this one
pub fn holds_newer(guard: &SpotShard, hash: KeyHash, place: WritePlace) -> bool {
    guard.find(hash).is_some_and(|index| guard.slots[index].place > place.0)
}

/// Round down to a power of two, and 0 to 0
fn prev_power_of_two(value: usize) -> usize {
    if value == 0 { 0 } else { 1 << value.ilog2() }
}
