use std::collections::{BTreeMap, BTreeSet};

use reel::index::record_cache::{CACHE_SHARDS, CacheLookup, MOST_CACHED_BYTES, RecordCache, place_hash};
use reel_core::units::{ByteCount, FileOffset};
use reel::segment::segment_tail::SegmentNumber;

const SEGMENT: SegmentNumber = SegmentNumber(7);
const KEY: &[u8] = b"the-key";
const CACHE_BYTES: ByteCount = ByteCount((CACHE_SHARDS * 64 * 1024) as u64);
const VALUES: u64 = 20_000;
const HOT: u64 = 50;

fn value(offset: u64, length: usize) -> Vec<u8> {
    (0..length).map(|at| (offset as usize * 31 + at) as u8).collect()
}

// a get as the read path makes it: a miss reads the record and puts it in when the cache admitted it
fn read(cache: &RecordCache, offset: u64, bytes: &[u8], out: &mut Vec<u8>) -> bool {
    match cache.get(SEGMENT, FileOffset(offset), KEY, out) {
        CacheLookup::Hit => true,
        CacheLookup::Miss { is_admitted } => {
            if is_admitted {
                cache.admit(SEGMENT, FileOffset(offset), KEY, bytes);
            }
            false
        },
    }
}

fn read_twice(cache: &RecordCache, offset: u64, bytes: &[u8]) {
    let mut out = Vec::new();
    read(cache, offset, bytes, &mut out);
    read(cache, offset, bytes, &mut out);
}

// a value goes in on its second miss, and a get copies it back whole or in a window
#[test]
fn second_miss_admits() {
    let cache = RecordCache::new(CACHE_BYTES, None).expect("build cache");
    let bytes = value(1, 300);
    let mut out = Vec::new();
    assert!(!read(&cache, 1, &bytes, &mut out));
    assert!(!read(&cache, 1, &bytes, &mut out), "a first miss went in");
    assert!(read(&cache, 1, &bytes, &mut out));
    assert_eq!(out, bytes);
    assert_eq!(cache.get_window(SEGMENT, FileOffset(1), KEY, ByteCount(10), ByteCount(20), &mut out), CacheLookup::Hit);
    assert_eq!(out, bytes[10..30]);
    assert_ne!(cache.get(SegmentNumber(8), FileOffset(1), KEY, &mut out), CacheLookup::Hit, "another segment's record read as cached");
}

// values past the cap stay out
#[test]
fn big_values_stay_out() {
    let cache = RecordCache::new(CACHE_BYTES, None).expect("build cache");
    let bytes = value(2, MOST_CACHED_BYTES + 1);
    read_twice(&cache, 2, &bytes);
    assert_ne!(cache.get(SEGMENT, FileOffset(2), KEY, &mut Vec::new()), CacheLookup::Hit);
}

// every value the cache answers with is the one read for that place, through any number of wraps of every shard's log
#[test]
fn wraps_keep_every_answer_right() {
    let cache = RecordCache::new(CACHE_BYTES, None).expect("build cache");
    let mut offered = BTreeMap::new();
    let mut out = Vec::new();
    let mut state = 0x2545_F491_4F6C_DD1D_u64;
    for round in 0..VALUES {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        let offset = state % (VALUES / 4);
        let length = 1 + (state >> 20) as usize % 3000;
        let bytes = offered.entry(offset).or_insert_with(|| value(offset, length)).clone();
        read_twice(&cache, offset, &bytes);
        let probe = (state >> 40) % (VALUES / 4);
        if cache.get(SEGMENT, FileOffset(probe), KEY, &mut out) == CacheLookup::Hit {
            assert_eq!(Some(&out), offered.get(&probe), "round {round}: place {probe} answered with other bytes");
        }
    }
    assert!(cache.value_count() > 0);
}

// a hot set read between a scan's reads stays, since the scan's values each miss once and never go in
#[test]
fn scan_leaves_the_hot_set() {
    let cache = RecordCache::new(CACHE_BYTES, None).expect("build cache");
    let mut out = Vec::new();
    for offset in 0..HOT {
        read_twice(&cache, offset, &value(offset, 200));
    }
    for offset in HOT..HOT + VALUES {
        read(&cache, offset, &value(offset, 200), &mut out);
        if offset % 64 == 0 {
            for hot in 0..HOT {
                assert_eq!(cache.get(SEGMENT, FileOffset(hot), KEY, &mut out), CacheLookup::Hit, "hot place {hot} left under the scan at {offset}");
            }
        }
    }
}

// places read once each go in only when two share an admission byte and its fingerprint
#[test]
fn single_misses_stay_out() {
    let cache = RecordCache::new(CACHE_BYTES, None).expect("build cache");
    let mut out = Vec::new();
    for offset in 0..VALUES {
        read(&cache, offset, &value(offset, 100), &mut out);
    }
    assert!(cache.value_count() < VALUES as usize / 100, "{} of {VALUES} single misses went in", cache.value_count());
}

// a place answers only for the key whose record sits there, so a lookup another key's hash led to it misses
#[test]
fn another_key_misses() {
    let cache = RecordCache::new(CACHE_BYTES, None).expect("build cache");
    let bytes = value(3, 100);
    read_twice(&cache, 3, &bytes);
    let mut out = Vec::new();
    assert_eq!(cache.get(SEGMENT, FileOffset(3), KEY, &mut out), CacheLookup::Hit);
    assert_ne!(cache.get(SEGMENT, FileOffset(3), b"other-key", &mut out), CacheLookup::Hit, "another key read this key's value");
}

// records of one size still spread over every slot, since a slot takes the hash's low bits
#[test]
fn even_sizes_spread() {
    for size in [4096, 4120] {
        let slots: BTreeSet<u64> = (0..4096).map(|record| place_hash(SEGMENT.0, record * size) & 1023).collect();
        assert!(slots.len() > 1000, "records of {size} bytes fell on {} of 1024 slots", slots.len());
    }
}

const WIDE_MEAN_RECORD: u64 = 4_112;
const WIDE_VALUE_BYTES: usize = 4_096;

fn values_held(cache: &RecordCache) -> usize {
    let value = vec![9; WIDE_VALUE_BYTES];
    for number in 0..(CACHE_BYTES.0 / WIDE_VALUE_BYTES as u64) * 2 {
        cache.admit(SegmentNumber(1), FileOffset(number * 8_192), &number.to_le_bytes(), &value);
    }
    cache.value_count()
}

// a cache planned for wide records spends its bytes on values in place of index slots for 48 B ones, so it holds more of them
#[test]
fn wide_mean_holds_more_wide_values() {
    let planned = values_held(&RecordCache::new(CACHE_BYTES, None).expect("build cache"));
    let wide = values_held(&RecordCache::new(CACHE_BYTES, Some(WIDE_MEAN_RECORD)).expect("build cache"));
    assert!(wide > planned, "a cache sized for wide records held {wide} values, the plain one {planned}");
}

// small records keep the plain layout
#[test]
fn small_mean_keeps_the_plan() {
    assert_eq!(RecordCache::new(CACHE_BYTES, Some(64)).expect("build cache").heap_bytes(), RecordCache::new(CACHE_BYTES, None).expect("build cache").heap_bytes());
}

// a fresh cache fills its first part, takes nothing in past it until the room grows, and then holds more, every value intact
#[test]
fn fresh_cache_grows_with_its_room() {
    let cache = RecordCache::fresh(CACHE_BYTES, None, CACHE_BYTES).expect("build cache");
    let fill = |cache: &RecordCache, from: u64| {
        for offset in from..from + VALUES {
            read_twice(cache, offset, &value(offset, 200));
        }
        cache.value_count()
    };
    let first = fill(&cache, 0);
    assert!(first > 0);
    assert_eq!(fill(&cache, VALUES), first, "a full first part took values in before its room grew");
    let rooms = cache.rooms();
    assert!(rooms.iter().all(|room| room.committed() < room.reserved()));
    for room in &rooms {
        room.grow_to(room.reserved()).expect("grow");
    }
    assert!(rooms.iter().all(|room| room.committed() == room.reserved()), "a room stopped short of its share");
    // the job doubles the indexes that filled, as it grows the rooms, and the next fills take values in past them
    let mut grown = 0;
    for round in 0..INDEX_DOUBLINGS {
        let _doubled = cache.double_full_indexes();
        grown = fill(&cache, (2 + round) * VALUES);
    }
    assert!(grown > first, "a grown cache held {grown} values against {first}");
    let mut out = Vec::new();
    for offset in (1 + INDEX_DOUBLINGS) * VALUES..(2 + INDEX_DOUBLINGS) * VALUES {
        if cache.get(SEGMENT, FileOffset(offset), KEY, &mut out) == CacheLookup::Hit {
            assert_eq!(out, value(offset, 200));
        }
    }
}

// a small cut takes one whole shard, and the values in the others still answer
#[test]
fn a_small_cut_empties_one_shard() {
    let cache = RecordCache::new(CACHE_BYTES, None).expect("build cache");
    for offset in 0..VALUES {
        read_twice(&cache, offset, &value(offset, 200));
    }
    let before = cache.value_count();
    assert!(cache.give_back(1) > 0, "a cut gave nothing back");
    let after = cache.value_count();
    assert!(after < before && after >= before - before.div_ceil(CACHE_SHARDS) * 2, "{before} values before, {after} after");
    let mut out = Vec::new();
    let hits = (0..VALUES).filter(|&offset| cache.get(SEGMENT, FileOffset(offset), KEY, &mut out) == CacheLookup::Hit).count();
    assert_eq!(hits, after, "a value left in the cache stopped answering");
}

// a second cut gives back what the job grew after the caps lifted, before any value came in
#[test]
fn a_second_cut_gives_back_what_grew() {
    let bytes = ByteCount((CACHE_SHARDS * 4 * 1024 * 1024) as u64);
    let cache = RecordCache::fresh(bytes, None, bytes).expect("build cache");
    let committed = |cache: &RecordCache| cache.rooms().iter().map(|room| room.committed()).sum::<usize>();
    let start = committed(&cache);
    let first = cache.give_back(usize::MAX);
    let after_cut = committed(&cache);
    // the ladder lifts the caps once the store has held under its target for the decay, and the job grows every room a step
    for room in cache.rooms() {
        room.set_cap(usize::MAX);
        let _grew = room.grow_step(&mut u64::MAX.clone()).expect("grow");
    }
    let regrown = committed(&cache);
    let second = cache.give_back(usize::MAX);
    let after_second = committed(&cache);
    println!("in memory at open {start}, after a cut {after_cut} ({first} given), after the caps lift and a step {regrown}, after a second cut {after_second} ({second} given)");
    assert!(regrown > after_cut, "the rooms never grew back");
    assert_eq!(after_second, after_cut, "a second cut left {} bytes in memory under caps of one extent", after_second - after_cut);
}

// rounds of the job's index doubling a fresh cache takes to reach its plan
const INDEX_DOUBLINGS: u64 = 4;

// a fresh cache's index starts at a part of what its share plans, so an empty cache holds far less than a whole one, and a full index
// asks the job to double it, after which it takes values in again
#[test]
fn a_fresh_index_starts_small_and_doubles_on_the_job() {
    let fresh = RecordCache::fresh(CACHE_BYTES, None, CACHE_BYTES).expect("build cache");
    let whole = RecordCache::new(CACHE_BYTES, None).expect("build cache");
    assert!(fresh.index_slots() * 4 <= whole.index_slots(), "a fresh index planned {} slots against {}", fresh.index_slots(), whole.index_slots());
    let before = fresh.index_slots();
    for offset in 0..VALUES {
        read_twice(&fresh, offset, &value(offset, 8));
    }
    assert!(fresh.double_full_indexes(), "no index filled and asked to double");
    assert!(fresh.index_slots() > before);
    for offset in VALUES..2 * VALUES {
        read_twice(&fresh, offset, &value(offset, 8));
    }
    assert!(fresh.value_count() > 0, "a doubled index took nothing in");
}

// the bytes a cache's arenas hold in memory, and the most they hold at one extent each
fn arena_bytes(cache: &RecordCache) -> (usize, usize) {
    let rooms = cache.rooms();
    (rooms.iter().map(|room| room.committed()).sum(), rooms.iter().map(|room| room.extent()).sum())
}

// a grown cache full of values
fn grown_cache() -> RecordCache {
    let cache = RecordCache::fresh(CACHE_BYTES, None, CACHE_BYTES).expect("build cache");
    for room in &cache.rooms() {
        room.grow_to(room.reserved()).expect("grow");
    }
    for offset in 0..VALUES {
        read_twice(&cache, offset, &value(offset, 200));
    }
    cache
}

// a cache with no hit and no value taken in for the decay starts every shard's log over in one extent and gives the rest back.
// The values it dropped come in again from their records, intact
#[test]
fn an_unread_cache_gives_its_room_back() {
    let cache = grown_cache();
    let (before, extents) = arena_bytes(&cache);
    assert!(before > extents && cache.value_count() > 0, "the cache held {before} bytes against {extents} of extents");
    let decay = reel::pool_room::decay_nanos();
    // the first look notes each shard's reads, and one short of the decay gives nothing
    assert_eq!(cache.give_back_idle(1), 0);
    assert_eq!(cache.give_back_idle(decay), 0, "a shard gave back before the decay");
    let given = cache.give_back_idle(1 + decay);
    let (after, _extents) = arena_bytes(&cache);
    assert_eq!(after, extents, "an unread cache kept {after} bytes past one extent a shard");
    assert_eq!(given, before - after);
    assert_eq!(cache.value_count(), 0);
    // reads come back: each value is read from its record, comes in on its second miss, and answers whole
    for offset in 0..VALUES / 10 {
        read_twice(&cache, offset, &value(offset, 200));
    }
    let mut out = Vec::new();
    let hits = (0..VALUES / 10).filter(|&offset| cache.get(SEGMENT, FileOffset(offset), KEY, &mut out) == CacheLookup::Hit && out == value(offset, 200)).count();
    assert!(hits > 0, "no value came back after the give-back");
}

// a cache read between the job's looks keeps every value and every page, and a later quiet decay still gives it back
#[test]
fn a_read_cache_keeps_its_room() {
    let cache = grown_cache();
    let (before, _extents) = arena_bytes(&cache);
    let values = cache.value_count();
    let decay = reel::pool_room::decay_nanos();
    assert_eq!(cache.give_back_idle(1), 0);
    // a hit in every shard before the next look
    let mut out = Vec::new();
    let mut read_shards = BTreeSet::new();
    for offset in 0..VALUES {
        if cache.get(SEGMENT, FileOffset(offset), KEY, &mut out) == CacheLookup::Hit {
            read_shards.insert((place_hash(SEGMENT.0, offset) >> 58) as usize % CACHE_SHARDS);
        }
    }
    assert_eq!(read_shards.len(), CACHE_SHARDS, "the reads missed a shard");
    assert_eq!(cache.give_back_idle(1 + decay), 0, "a read cache gave back");
    assert_eq!(arena_bytes(&cache).0, before);
    assert_eq!(cache.value_count(), values);
    // no read since that look, and a decay on it gives the room back
    assert!(cache.give_back_idle(2 + 2 * decay) > 0, "a cache quiet for a decay after its reads kept its room");
}

// one thread takes values of most of an extent into one shard in bursts and reads each back, while another runs the idle give-back
// a decay apart and grows the room again, as the job does. Every hit returns the bytes that went in, and no reader's log runs onto
// an extent the give-back is taking, which a debug build's guard turns into a fault. `pause` widens the gap between the shard's
// unlock and the give-back, as a job preempted there would
fn idle_give_back_beside_reads(pause: u64) {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    const LENGTH: usize = 12_000;
    const RUN: std::time::Duration = std::time::Duration::from_secs(2);
    reel::index::record_cache::IDLE_TRIM_PAUSE_MICROS.store(pause, Ordering::Release);
    let past_before = reel::index::record_cache::IDLE_TRIM_PAST_ROOM.load(Ordering::Acquire);
    let cache = RecordCache::fresh(CACHE_BYTES, None, CACHE_BYTES).expect("build cache");
    let rooms = cache.rooms();
    for room in &rooms {
        room.grow_to(room.reserved()).expect("grow");
    }
    let shard_of = |offset: u64| (place_hash(SEGMENT.0, offset) >> 58) as usize % CACHE_SHARDS;
    let offsets: Vec<u64> = (0..4_000_000_u64).filter(|offset| shard_of(*offset) == 0).take(200_000).collect();
    let room = &rooms[0];
    let is_done = AtomicBool::new(false);
    let (trims, wrong, hits) = (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let decay = reel::pool_room::decay_nanos();
            let mut now = 1_u64;
            while !is_done.load(Ordering::Acquire) {
                now += decay;
                if cache.give_back_idle(now) > 0 {
                    trims.fetch_add(1, Ordering::Relaxed);
                    let _grown = room.grow_to(room.reserved());
                }
            }
        });
        scope.spawn(|| {
            let mut out = Vec::new();
            let started = std::time::Instant::now();
            let mut at = 0_usize;
            while started.elapsed() < RUN {
                for _burst in 0..4 {
                    let offset = offsets[at % offsets.len()];
                    at += 1;
                    let bytes = value(offset, LENGTH);
                    read(&cache, offset, &bytes, &mut out);
                    read(&cache, offset, &bytes, &mut out);
                    if cache.get(SEGMENT, FileOffset(offset), KEY, &mut out) == CacheLookup::Hit {
                        hits.fetch_add(1, Ordering::Relaxed);
                        if out != bytes {
                            wrong.fetch_add(1, Ordering::Relaxed);
                        }
                    }
                }
                let quiet = std::time::Instant::now();
                while quiet.elapsed() < std::time::Duration::from_micros(30) {
                    std::hint::spin_loop();
                }
            }
            is_done.store(true, Ordering::Release);
        });
    });
    reel::index::record_cache::IDLE_TRIM_PAUSE_MICROS.store(0, Ordering::Release);
    let (trims, wrong, hits) = (trims.load(Ordering::Relaxed), wrong.load(Ordering::Relaxed), hits.load(Ordering::Relaxed));
    let past = reel::index::record_cache::IDLE_TRIM_PAST_ROOM.load(Ordering::Acquire) - past_before;
    println!("pause {pause} us: give-backs {trims}, hits {hits}, wrong {wrong}, logs past the room {past}");
    assert!(trims > 0 && hits > 0, "the race never ran: {trims} give-backs, {hits} hits");
    assert_eq!(wrong, 0, "a hit returned other bytes than went in");
    assert_eq!(past, 0, "a reader's log ran onto extents the give-back took");
}

// both arms in one test, since they share the pause switch
#[test]
fn an_idle_give_back_beside_reads_keeps_every_value() {
    idle_give_back_beside_reads(0);
    idle_give_back_beside_reads(200);
}
