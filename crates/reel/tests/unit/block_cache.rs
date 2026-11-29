use reel::segment::block_cache::*;
use reel::segment::segment_tail::SegmentNumber;
use reel_core::units::ByteCount;

const SLOT: usize = 64;
const SHARE: ByteCount = ByteCount(64 * 1024);

fn key(offset: u32) -> BlockKey {
    BlockKey {
        segment: SegmentNumber(7),
        offset,
    }
}

// a block reads back whole, and a block past the slot size isn't kept
#[test]
fn cache_round() {
    let cache = BlockCache::new(SHARE, SLOT).expect("cache");

    cache.insert(key(1), b"block");
    cache.insert(key(2), &[0; SLOT + 1]);

    assert_eq!(cache.with(key(1), <[u8]>::to_vec), Some(b"block".to_vec()));
    assert_eq!(cache.with(key(2), <[u8]>::len), None);
}

// many blocks go through without growing the cache
#[test]
fn cache_budget() {
    let cache = BlockCache::new(SHARE, SLOT).expect("cache");
    let before = cache.heap_bytes();

    for offset in 0..100_000 {
        cache.insert(key(offset), b"block");
    }

    assert_eq!(cache.heap_bytes(), before);
}

const LARGE_SHARE: ByteCount = ByteCount(512 * 1024 * 1024);
const LARGE_SLOT: usize = 16 * 1024;

// a large cache splits into more shards, so a visit over several blocks holds a small share of it
#[test]
fn large_cache_splits_finer() {
    let cache = BlockCache::new(LARGE_SHARE, LARGE_SLOT).expect("cache");
    assert_eq!(cache.shards.len(), MOST_CACHE_SHARDS);
    assert_eq!(BlockCache::new(SHARE, SLOT).expect("cache").shards.len(), CACHE_SHARDS);
}

// an insert into a shard a visit holds keeps nothing and never waits, and the cache counts it. Reads stay right
#[test]
fn insert_skips_a_held_shard() {
    let cache = BlockCache::new(SHARE, SLOT).expect("cache");
    cache.insert(key(1), b"first");
    let held = cache.with_many(&[key(1)], |blocks| {
        assert_eq!(blocks[0], Some(&b"first"[..]));
        // the visit holds key 1's shard, so a block there finds it held
        let same = (2..10_000).find(|offset| cache.place_of(key(*offset)).0 == cache.place_of(key(1)).0).expect("a key in the shard");
        cache.insert(key(same), b"second");
        same
    });
    assert_eq!(cache.skipped_inserts(), 1);
    assert_eq!(cache.with(key(held), <[u8]>::len), None);
    cache.insert(key(held), b"second");
    assert_eq!(cache.with(key(held), <[u8]>::to_vec), Some(b"second".to_vec()));
    assert_eq!(cache.skipped_inserts(), 1);
}

// a shard given back holds no block and keeps none, a many visit skips it, and it comes back empty and takes blocks again
#[test]
fn a_shard_given_back_reads_as_missing_and_comes_back_empty() {
    let cache = BlockCache::new(ByteCount(4 * 1024 * 1024), SLOT).expect("cache");
    for offset in 0..2_000 {
        cache.insert(key(offset), b"block");
    }
    let held: Vec<u32> = (0..2_000).filter(|offset| cache.with(key(*offset), <[u8]>::len).is_some()).collect();
    assert!(!held.is_empty());
    let mut given = 0;
    for shard in 0..cache.shard_count() {
        given += cache.give_back_shard(shard);
    }
    assert!(given > 0, "no page went back");
    assert_eq!(cache.absent_shards(), cache.shard_count());
    assert_eq!(cache.give_back_shard(0), 0, "a shard went back twice");
    for &offset in &held {
        assert_eq!(cache.with(key(offset), <[u8]>::len), None, "an absent shard answered");
        cache.insert(key(offset), b"again");
    }
    let keys: Vec<BlockKey> = held.iter().take(MOST_MANY_BLOCKS).map(|offset| key(*offset)).collect();
    cache.with_many(&keys, |blocks| assert!(blocks.iter().all(Option::is_none)));
    for shard in 0..cache.shard_count() {
        assert!(cache.bring_back_shard(shard));
    }
    assert_eq!(cache.absent_shards(), 0);
    assert!(held.iter().all(|offset| cache.with(key(*offset), <[u8]>::len).is_none()), "a shard came back with old blocks");
    cache.insert(key(held[0]), b"fresh");
    assert_eq!(cache.with(key(held[0]), <[u8]>::to_vec), Some(b"fresh".to_vec()));
}

// a shard of a tiny cache still owns whole pages of its own, since each array starts on a page in the cache's mapping, so it goes
// back whole and comes back empty to take blocks again
#[test]
fn a_small_shard_gives_back_its_own_pages() {
    let cache = BlockCache::new(ByteCount(1024), SLOT).expect("cache");
    let shard_bytes = cache.shard_bytes();
    assert_eq!(shard_bytes % reel::region::page_bytes(), 0, "a shard's arrays share a page with another's");
    assert_eq!(cache.give_back_shard(0), shard_bytes);
    assert_eq!(cache.absent_shards(), 1);
    assert!(cache.bring_back_shard(0));
    assert_eq!(cache.given_bytes(), 0);
    cache.insert(key(1), b"block");
    assert!((0..cache.shard_count()).any(|_shard| cache.with(key(1), <[u8]>::len).is_some()));
}

// a visit and an insert on a shard that is coming back return at once, with no wait on the fill's lock
#[test]
fn a_shard_coming_back_holds_up_no_visit() {
    let cache = std::sync::Arc::new(BlockCache::new(ByteCount(4 * 1024 * 1024), SLOT).expect("cache"));
    let (shard, _first) = cache.place_of(key(9));
    assert!(cache.give_back_shard(shard) > 0);
    let held = cache.shards.write(shard);
    let visitor = std::sync::Arc::clone(&cache);
    let answer = std::thread::spawn(move || {
        visitor.insert(key(9), b"block");
        let many = visitor.with_many(&[key(9)], |blocks| blocks[0].is_some());
        (visitor.with(key(9), <[u8]>::len), many)
    });
    let started = std::time::Instant::now();
    while !answer.is_finished() {
        assert!(started.elapsed() < std::time::Duration::from_secs(5), "a visit waited on a fill");
        std::thread::yield_now();
    }
    drop(held);
    assert_eq!(answer.join().expect("visitor"), (None, false));
}

// a read counts a hit or a miss, and an insert that pushes out a block read since its bucket's last sweep counts a hot eviction
#[test]
fn reads_and_hot_evictions_are_counted() {
    let cache = BlockCache::new(SHARE, SLOT).expect("cache");
    let blocks = (SHARE.0 as usize / SLOT * 4) as u32;
    for offset in 0..blocks {
        cache.insert(key(offset), b"block");
        let _read = cache.with(key(offset), <[u8]>::len);
    }
    assert_eq!(cache.with(key(blocks), <[u8]>::len), None);
    assert!(cache.hits.total() > 0 && cache.misses.total() >= 1, "hits {} misses {}", cache.hits.total(), cache.misses.total());
    assert_eq!(cache.hits.total() + cache.misses.total(), u64::from(blocks) + 1);
    let hot: u64 = cache.hot_evictions.iter().map(|count| count.load(std::sync::atomic::Ordering::Relaxed)).sum();
    assert!(hot > 0, "four times the cache's blocks, each read once, pushed out no read block");
}

// a cache opened at a floor holds that many shards in memory and the rest absent, far under a whole one, and blocks read into it
#[test]
fn a_floored_cache_opens_its_first_shards() {
    let share = ByteCount(4 * 1024 * 1024);
    // a row block's slot, beside which the keys and clock bits every shard keeps touched are small
    let floored = BlockCache::with_floor(share, 4096, 1).expect("cache");
    let whole = BlockCache::new(share, 4096).expect("cache");
    assert_eq!(floored.absent_shards(), floored.shard_count() - 1);
    assert!(floored.heap_bytes().0 * 4 < whole.heap_bytes().0, "the floor held {:?} of a whole {:?}", floored.heap_bytes(), whole.heap_bytes());
    floored.insert(key(1), b"block");
    assert_eq!(floored.with(key(1), <[u8]>::to_vec), Some(b"block".to_vec()), "a block read into the floor went missing");
}

// reads cycle over more blocks than the floor shard holds and half what the whole cache holds, so no block is read again
// while the floor still has it. The job's rule, double the floor when evictions moved, is applied after every cycle
#[test]
fn a_floored_cache_grows_under_reads_wider_than_its_floor() {
    use std::sync::atomic::Ordering;
    let share = ByteCount(16 * 1024 * 1024);
    let floored = BlockCache::with_floor(share, 4096, 1).expect("cache");
    let whole = BlockCache::new(share, 4096).expect("cache");
    let slots = share.0 as u32 / 4096;
    let blocks = slots / 2;
    let block = vec![7_u8; 4096];
    let (mut floor, mut hot_seen) = (1, 0);
    let mut last = [(0, 0); 2];
    for _cycle in 0..12 {
        let before = [floored.hits.total(), whole.hits.total()];
        for number in 0..blocks {
            let key = BlockKey { segment: SegmentNumber(1 + u64::from(number / 256)), offset: (number % 256) * 4096 };
            for cache in [&floored, &whole] {
                if cache.with(key, <[u8]>::len).is_none() {
                    cache.insert(key, &block);
                }
            }
        }
        last = [(floored.hits.total() - before[0], u64::from(blocks)), (whole.hits.total() - before[1], u64::from(blocks))];
        // the job's rule: any block pushed out, read or not, says the floor is full
        let hot: u64 = floored.hot_evictions.iter().chain(&floored.cold_evictions).map(|count| count.load(Ordering::Relaxed)).sum();
        if hot != hot_seen && floor < floored.shard_count() {
            let grown = (floor * 2).min(floored.shard_count());
            for shard in floor..grown {
                let _back = floored.bring_back_shard(shard);
            }
            floor = grown;
            floored.set_live_shards(floor);
        }
        hot_seen = hot;
    }
    println!("floor: {blocks} blocks read in turn, 12 cycles: floored cache at {floor} of {} shards, {hot_seen} evictions, last cycle hits {} of {}; whole cache hits {} of {}", floored.shard_count(), last[0].0, last[0].1, last[1].0, last[1].1);
    assert!(last[0].0 * 2 >= last[1].0, "the floored cache answered {} reads of a cycle the whole cache answered {} of, at {floor} of {} shards", last[0].0, last[1].0, floored.shard_count());
}

// every shard's arrays round up to whole pages in the mapping, and the slots leave that room, so a cache whose shards each have room
// past their three pages maps no more than its share
#[test]
fn a_cache_maps_no_more_than_its_share() {
    for share in [ByteCount(64 << 20), ByteCount(1 << 30)] {
        let cache = BlockCache::new(share, SLOT).expect("cache");
        assert!(cache.mapped_bytes() <= share.0, "a cache of {} B maps {} B", share.0, cache.mapped_bytes());
    }
}
