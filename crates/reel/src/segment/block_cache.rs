//! One store-wide cache of checked filter and row blocks, cold blocks out first

use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{RwLock, RwLockReadGuard};

use reel_core::units::ByteCount;

use crate::engine::caller_activity::CallerCounts;
use crate::pool::ask_huge_pages;
use crate::pool_room::{give_back_buffer, map_room, populate, take_back_buffer, unmap_room};
use crate::region::page_bytes;
use crate::guard::Shards;
use crate::segment::segment_tail::SegmentNumber;

/// The fewest shards a cache has
pub const CACHE_SHARDS: usize = 16;
/// The most shards a cache has. A visit over several blocks holds a shard for each, so a large cache splits finer and a visit
/// holds a small share of it
pub const MOST_CACHE_SHARDS: usize = 256;
/// Buckets a shard keeps at least before a cache splits into more shards
pub const LEAST_SHARD_BUCKETS: usize = 16;
/// Slots a block can land in
pub const CACHE_WAYS: usize = 4;
/// The most blocks one visit over several takes
pub const MOST_MANY_BLOCKS: usize = 16;
/// Marks an unused slot
pub const NO_BLOCK: BlockKey = BlockKey {
    segment: SegmentNumber(u64::MAX),
    offset: u32::MAX,
};
/// Spreads block offsets over the buckets
pub const OFFSET_MIX: u64 = 0x9E37_79B9_7F4A_7C15;

/// A block's place in the store
#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub struct BlockKey {
    pub segment: SegmentNumber,
    pub offset: u32,
}

/// One of a shard's arrays, a page-bound part of its cache's mapping that only the shard's lock reaches
#[derive(Debug)]
pub struct SlotArray<Item> {
    start: std::ptr::NonNull<Item>,
    length: usize,
}

// SAFETY: the array is a part of a mapping its cache owns for its life, reached through the shard's lock alone
unsafe impl<Item: Send> Send for SlotArray<Item> {}
// SAFETY: as for Send, a shared shard hands out only shared slices of the array
unsafe impl<Item: Sync> Sync for SlotArray<Item> {}

impl<Item> std::ops::Deref for SlotArray<Item> {
    type Target = [Item];
    fn deref(&self) -> &[Item] {
        // SAFETY: the array lies inside the mapping, which lives as long as the cache, and its pages are in when it is read
        unsafe { std::slice::from_raw_parts(self.start.as_ptr(), self.length) }
    }
}

impl<Item> std::ops::DerefMut for SlotArray<Item> {
    fn deref_mut(&mut self) -> &mut [Item] {
        // SAFETY: as for deref, and the shard's write lock makes the borrow unique
        unsafe { std::slice::from_raw_parts_mut(self.start.as_ptr(), self.length) }
    }
}

impl<Item> SlotArray<Item> {
    /// Read the bytes the array takes in its mapping, whole pages, which no other array shares
    pub fn mapped_bytes(&self) -> usize {
        (self.length * size_of::<Item>()).next_multiple_of(page_bytes())
    }

    /// Read the array's first byte
    fn base(&self) -> *mut u8 {
        self.start.as_ptr().cast()
    }
}

/// A cache's slots in one mapping of their own, outside the allocator, each shard's arrays on page bounds, so a shard comes in and
/// goes back by whole pages of its own
#[derive(Debug)]
struct CacheMap {
    base: std::ptr::NonNull<u8>,
    bytes: usize,
}

// SAFETY: the mapping is the cache's alone, and its shards reach their parts through their locks
unsafe impl Send for CacheMap {}
// SAFETY: as for Send
unsafe impl Sync for CacheMap {}

impl Drop for CacheMap {
    fn drop(&mut self) {
        if self.bytes > 0 {
            unmap_room(self.base.as_ptr(), self.bytes);
        }
    }
}

/// One shard's slots
#[derive(Debug)]
pub struct CacheShard {
    keys: SlotArray<BlockKey>,
    lengths: SlotArray<u32>,
    bytes: SlotArray<u8>,
    /// Cleared while the reserve job has the shard's pages given back. An absent shard holds no block and keeps none
    is_present: bool,
}

/// A cache of blocks up to a fixed size
#[derive(Debug)]
pub struct BlockCache {
    pub shards: Shards<CacheShard>,
    /// Shards whose pages are given back
    absent: AtomicUsize,
    /// Each shard's presence, read with no lock so a reader misses an absent shard without waiting on a fill
    present: Vec<AtomicBool>,
    /// Bytes the shards given back hold no more
    given: AtomicU64,
    touched: Vec<Vec<AtomicU64>>,
    /// Inserts that found their shard locked and kept nothing, since a reader would otherwise queue behind the wait
    skipped: AtomicU64,
    slot_bytes: usize,
    buckets: usize,
    /// The shards blocks spread over: all of them, or fewer once a rebalance lowered the cache's ceiling by whole shards
    live_shards: AtomicUsize,
    /// Blocks a read found
    pub hits: CallerCounts,
    /// Blocks a read missed
    pub misses: CallerCounts,
    /// Each shard's inserts that pushed out a block read since the clock last swept its bucket, so a larger shard would have kept it
    pub hot_evictions: Vec<AtomicU64>,
    /// Each shard's inserts that pushed out a block no read had used since the clock last swept its bucket. A floor too small for
    /// the reads' spread pushes every block out before its next read, so these are all it counts
    pub cold_evictions: Vec<AtomicU64>,
    /// The slots' mapping, which drops after the shards that point into it
    map: CacheMap,
}

impl BlockCache {
    /// Map and bring in slots that fill a share of the budget
    pub fn new(share: ByteCount, slot_bytes: usize) -> std::io::Result<Self> {
        Self::with_floor(share, slot_bytes, usize::MAX)
    }

    /// Map slots that fill a share of the budget, bringing the first shards in and leaving the rest absent with no page in memory,
    /// as shards given back are. The job brings the absent ones in as reads ask for more
    pub fn with_floor(share: ByteCount, slot_bytes: usize, first_shards: usize) -> std::io::Result<Self> {
        let fits = share.0 as usize / (slot_bytes * CACHE_WAYS * LEAST_SHARD_BUCKETS);
        let shard_count = (1_usize << fits.max(1).ilog2()).clamp(CACHE_SHARDS, MOST_CACHE_SHARDS);
        let per_shard = share.0 as usize / shard_count;
        // a slot takes its key and length beside its bytes, and each of a shard's three arrays rounds up to a page in the mapping,
        // so the slots leave that room inside the share
        let slot_cost = slot_bytes + size_of::<BlockKey>() + size_of::<u32>();
        let buckets = (per_shard.saturating_sub(3 * page_bytes()) / (slot_cost * CACHE_WAYS)).max(1);
        let slots = buckets * CACHE_WAYS;

        let first = first_shards.clamp(1, shard_count);
        let page = page_bytes();
        let (keys_bytes, lengths_bytes, data_bytes) =
            ((slots * size_of::<BlockKey>()).next_multiple_of(page), (slots * size_of::<u32>()).next_multiple_of(page), (slots * slot_bytes).next_multiple_of(page));
        let stride = keys_bytes + lengths_bytes + data_bytes;
        let map = CacheMap { base: map_room(stride * shard_count)?, bytes: stride * shard_count };
        let mut shards = Vec::with_capacity(shard_count);
        let mut touched = Vec::with_capacity(shard_count);
        let mut given = 0;
        for shard in 0..shard_count {
            // SAFETY: each shard's part lies inside the mapping, which holds every shard's stride
            let at = |offset: usize| unsafe { map.base.add(shard * stride + offset) };
            let mut slots_of = CacheShard {
                keys: SlotArray { start: at(0).cast(), length: slots },
                lengths: SlotArray { start: at(keys_bytes).cast(), length: slots },
                bytes: SlotArray { start: at(keys_bytes + lengths_bytes), length: slots * slot_bytes },
                is_present: shard < first,
            };
            // a large shard's random reads miss the TLB less on huge pages, and the advice stays through a give-back
            ask_huge_pages(slots_of.keys.start.as_ptr(), slots);
            ask_huge_pages(slots_of.bytes.base(), slots * slot_bytes);
            if shard < first {
                // the open brings the floor's shards in and writes them, so no call faults on them
                populate(at(0).as_ptr(), stride, page)?;
                slots_of.keys.fill(NO_BLOCK);
                slots_of.lengths.fill(0);
                slots_of.bytes.fill(1);
            } else {
                // a shard past the floor holds no page until it comes in, and counts as given back
                given += shard_pages(&slots_of);
            }
            shards.push(RwLock::new(slots_of));
            let mut bits = Vec::with_capacity(slots);
            for _slot in 0..slots {
                bits.push(AtomicU64::new(0));
            }
            touched.push(bits);
        }
        Ok(Self {
            shards: Shards(shards),
            touched,
            skipped: AtomicU64::new(0),
            absent: AtomicUsize::new(shard_count - first),
            present: (0..shard_count).map(|shard| AtomicBool::new(shard < first)).collect(),
            given: AtomicU64::new(given as u64),
            slot_bytes,
            buckets,
            live_shards: AtomicUsize::new(first),
            hits: CallerCounts::default(),
            misses: CallerCounts::default(),
            hot_evictions: (0..shard_count).map(|_shard| AtomicU64::new(0)).collect(),
            cold_evictions: (0..shard_count).map(|_shard| AtomicU64::new(0)).collect(),
            map,
        })
    }

    /// Read the bytes the slots' mapping holds, every shard's, in memory or given back
    pub fn mapped_bytes(&self) -> u64 {
        self.map.bytes as u64
    }

    /// Count the inserts that found their shard locked
    pub fn skipped_inserts(&self) -> u64 {
        self.skipped.load(Ordering::Relaxed)
    }

    /// Read the most bytes a block can have
    pub fn slot_bytes(&self) -> usize {
        self.slot_bytes
    }

    /// Empty the cache
    pub fn clear(&self) {
        for index in 0..self.shards.len() {
            let mut guard = self.shards.write(index);
            if guard.is_present {
                guard.keys.fill(NO_BLOCK);
            }
        }
    }

    /// Read the heap the cache holds
    pub fn heap_bytes(&self) -> ByteCount {
        let mut total = 0;
        for shard in 0..self.shards.len() {
            let guard = self.shards.read(shard);
            total += guard.bytes.mapped_bytes() + guard.keys.mapped_bytes() + guard.lengths.mapped_bytes();
            total += self.touched[shard].capacity() * size_of::<AtomicU64>();
        }
        ByteCount((total as u64).saturating_sub(self.given_bytes()))
    }

    /// Find a block's shard and first slot
    pub fn place_of(&self, key: BlockKey) -> (usize, usize) {
        let mixed = key.segment.0.wrapping_add(u64::from(key.offset)).wrapping_mul(OFFSET_MIX);
        let shard = (mixed >> 56) as usize % self.live_shards.load(Ordering::Acquire).clamp(1, self.shards.len());
        let bucket = (mixed >> 20) as usize % self.buckets;
        (shard, bucket * CACHE_WAYS)
    }

    /// Spread blocks over the first shards alone, the rest given back above a lowered ceiling, so every block keeps a place a reopen
    /// at the smaller share would give it. A block whose shard moves misses until it is kept again, and a lookup compares the whole
    /// block key, so its old slot answers for nothing else. The count may be any number: a block's key is its segment and offset,
    /// whose bytes never change, so a slot a key's shard left behind can only miss. The spot index answers gets and halves instead
    pub fn set_live_shards(&self, shards: usize) {
        self.live_shards.store(shards.clamp(1, self.shards.len()), Ordering::Release);
    }

    /// Run a function over a cached block, with no lock held past it
    pub fn with<Answer>(&self, key: BlockKey, visit: impl FnOnce(&[u8]) -> Answer) -> Option<Answer> {
        let (shard, first) = self.place_of(key);
        if !self.present[shard].load(Ordering::Acquire) {
            self.misses.note();
            return None;
        }
        let guard = self.shards.read(shard);
        if !guard.is_present {
            self.misses.note();
            return None;
        }
        for slot in first..first + CACHE_WAYS {
            if guard.keys[slot] == key {
                self.touched[shard][slot].store(1, Ordering::Relaxed);
                self.hits.note();
                let start = slot * self.slot_bytes;
                let end = start + guard.lengths[slot] as usize;
                return Some(visit(&guard.bytes[start..end]));
            }
        }
        self.misses.note();
        None
    }

    /// Run a function over several cached blocks at once, with no lock held past it. Each shard's read lock is taken once, in
    /// shard order, so two callers with writers waiting between them can't hold one lock each and wait for the other's. A block
    /// the cache doesn't hold comes as nothing
    pub fn with_many<Answer>(&self, keys: &[BlockKey], visit: impl FnOnce(&[Option<&[u8]>]) -> Answer) -> Answer {
        let count = keys.len().min(MOST_MANY_BLOCKS);
        let mut places = [(0_usize, 0_usize); MOST_MANY_BLOCKS];
        // the shards the keys fall in, each once, in shard order
        let mut wanted = [0_usize; MOST_MANY_BLOCKS];
        let mut wanted_count = 0;
        for (key, place) in keys.iter().zip(&mut places).take(count) {
            *place = self.place_of(*key);
            if self.present[place.0].load(Ordering::Acquire) && !wanted[..wanted_count].contains(&place.0) {
                wanted[wanted_count] = place.0;
                wanted_count += 1;
            }
        }
        let wanted = &mut wanted[..wanted_count];
        wanted.sort_unstable();
        let mut guards: [Option<RwLockReadGuard<'_, CacheShard>>; MOST_MANY_BLOCKS] = [const { None }; MOST_MANY_BLOCKS];
        for (shard, guard) in wanted.iter().zip(&mut guards) {
            *guard = Some(self.shards.read(*shard));
        }
        let mut blocks: [Option<&[u8]>; MOST_MANY_BLOCKS] = [None; MOST_MANY_BLOCKS];
        for ((key, &(shard, first)), block) in keys.iter().zip(&places).zip(&mut blocks).take(count) {
            let Some(guard) = wanted.iter().position(|held| *held == shard).and_then(|at| guards[at].as_ref()).filter(|guard| guard.is_present) else {
                self.misses.note();
                continue;
            };
            if let Some(slot) = (first..first + CACHE_WAYS).find(|slot| guard.keys[*slot] == *key) {
                self.touched[shard][slot].store(1, Ordering::Relaxed);
                self.hits.note();
                let start = slot * self.slot_bytes;
                *block = Some(&guard.bytes[start..start + guard.lengths[slot] as usize]);
            } else {
                self.misses.note();
            }
        }
        visit(&blocks[..count])
    }

    /// Keep a checked block, in place of a cold one when its bucket is full
    pub fn insert(&self, key: BlockKey, block: &[u8]) {
        if block.len() > self.slot_bytes {
            return;
        }

        let (shard, first) = self.place_of(key);
        if !self.present[shard].load(Ordering::Acquire) {
            return;
        }
        // a cache can go without a block, so an insert never waits for a shard a visit holds
        let Some(mut guard) = self.shards.try_write(shard) else {
            self.skipped.fetch_add(1, Ordering::Relaxed);
            return;
        };
        if !guard.is_present {
            return;
        }
        let slot = self.pick_slot(shard, &guard, first, key);
        guard.keys[slot] = key;
        guard.lengths[slot] = block.len() as u32;
        let start = slot * self.slot_bytes;
        guard.bytes[start..start + block.len()].copy_from_slice(block);
    }

    /// Give one shard's pages back to the kernel, and return the bytes given. Its blocks read as missing until it comes back
    pub fn give_back_shard(&self, shard: usize) -> usize {
        let mut guard = self.shards.write(shard);
        if !guard.is_present {
            return 0;
        }
        // a reader that loads the flag false misses with no lock taken
        self.present[shard].store(false, Ordering::Release);
        guard.is_present = false;
        self.absent.fetch_add(1, Ordering::AcqRel);
        // each array is whole pages of the shard's own, so all of it goes
        let given = give_back_buffer(guard.keys.base(), guard.keys.mapped_bytes())
            + give_back_buffer(guard.lengths.base(), guard.lengths.mapped_bytes())
            + give_back_buffer(guard.bytes.base(), guard.bytes.mapped_bytes());
        self.given.fetch_add(given as u64, Ordering::AcqRel);
        given
    }

    /// Bring a shard given back into memory again with every slot empty, touching each page here so no caller faults one in, and
    /// say whether it was absent. Readers load the flag false for the whole fill and miss with no lock taken
    pub fn bring_back_shard(&self, shard: usize) -> bool {
        let mut guard = self.shards.write(shard);
        if guard.is_present {
            return false;
        }
        take_back_buffer(guard.keys.base(), guard.keys.mapped_bytes());
        take_back_buffer(guard.lengths.base(), guard.lengths.mapped_bytes());
        take_back_buffer(guard.bytes.base(), guard.bytes.mapped_bytes());
        guard.keys.fill(NO_BLOCK);
        guard.lengths.fill(0);
        guard.bytes.fill(1);
        for bit in &self.touched[shard] {
            bit.store(0, Ordering::Relaxed);
        }
        let given = shard_pages(&guard);
        self.given.fetch_sub(given as u64, Ordering::AcqRel);
        guard.is_present = true;
        self.present[shard].store(true, Ordering::Release);
        self.absent.fetch_sub(1, Ordering::AcqRel);
        true
    }

    /// Read the bytes the shards given back hold no more
    pub fn given_bytes(&self) -> u64 {
        self.given.load(Ordering::Acquire)
    }

    /// Count the shards whose pages are given back
    pub fn absent_shards(&self) -> usize {
        self.absent.load(Ordering::Acquire)
    }

    /// Read the bytes one shard's slots take
    pub fn shard_bytes(&self) -> usize {
        shard_pages(&self.shards.read(0))
    }

    /// Count the shards
    pub fn shard_count(&self) -> usize {
        self.shards.len()
    }

    /// Pick the block's own slot, an empty one, a cold one, or age the bucket
    pub fn pick_slot(&self, shard: usize, guard: &CacheShard, first: usize, key: BlockKey) -> usize {
        for slot in first..first + CACHE_WAYS {
            if guard.keys[slot] == key || guard.keys[slot] == NO_BLOCK {
                return slot;
            }
        }
        for slot in first..first + CACHE_WAYS {
            if self.touched[shard][slot].load(Ordering::Relaxed) == 0 {
                self.cold_evictions[shard].fetch_add(1, Ordering::Relaxed);
                return slot;
            }
        }
        for slot in first..first + CACHE_WAYS {
            self.touched[shard][slot].store(0, Ordering::Relaxed);
        }
        self.hot_evictions[shard].fetch_add(1, Ordering::Relaxed);
        first
    }
}

/// Count the bytes of whole pages a shard's slots take, which a give-back hands the kernel and a bring-back takes in again
fn shard_pages(shard: &CacheShard) -> usize {
    shard.keys.mapped_bytes() + shard.lengths.mapped_bytes() + shard.bytes.mapped_bytes()
}
