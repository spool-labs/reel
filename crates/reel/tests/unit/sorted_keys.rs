//! A sorted index answers every get and scan as a model of newest rows does, through splits, drops, moves and range removes

use std::collections::BTreeMap;

use reel::index::sorted_keys::{Floors, KeyBatch, KeyEntry, MOST_LOOKED, NO_FLOOR, PARTS, PURGE_GRAVES, ScanFrom, SortedKeys, Upserted};
use reel::segment::segment_tail::SegmentNumber;
use reel_core::units::{ByteCount, FileOffset, RowCount, WritePlace};

const SEEDS: u64 = 40;
const ROWS: u64 = 30_000;
const KEYS: u64 = 4_000;
const WINDOW: usize = 64;
const BATCH: usize = 37;
const DEEP_SEEDS: u64 = 4;
const DEEP_KEYS: u64 = 40_000;
const DEEP_ROWS: u64 = 200_000;

struct Mixer(u64);

impl Mixer {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut mixed = self.0;
        mixed = (mixed ^ (mixed >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        mixed = (mixed ^ (mixed >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        mixed ^ (mixed >> 31)
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }
}

#[derive(Clone, Copy, Debug)]
struct Row {
    key: u64,
    entry: KeyEntry,
}

fn key_bytes(width: usize, key: u64) -> Vec<u8> {
    // a few first bytes, so parts hold many keys and some hold none
    let mut bytes = vec![0; width];
    bytes[0] = (key % 5) as u8 * 50;
    let tail = key.to_be_bytes();
    let length = (width - 1).min(8);
    bytes[width - length..].copy_from_slice(&tail[8 - length..]);
    bytes
}

fn entry(place: u64, is_grave: bool) -> KeyEntry {
    KeyEntry {
        place: WritePlace(place),
        segment: SegmentNumber(place / 1000),
        offset: FileOffset(place * 7 % 1_000_000),
        length: ByteCount(if is_grave { 0 } else { place % 999 + 1 }),
        is_grave,
    }
}

// rows with rising places, delivered out of order inside a window, as segments seal out of place order
fn rows_of(mixer: &mut Mixer, count: u64, keys: u64) -> Vec<Row> {
    let mut rows: Vec<Row> = (1..=count)
        .map(|place| Row {
            key: mixer.below(keys),
            entry: entry(place, mixer.below(4) == 0),
        })
        .collect();
    for start in (0..rows.len()).step_by(WINDOW) {
        let end = (start + WINDOW).min(rows.len());
        for at in start..end {
            let other = start + mixer.below((end - start) as u64) as usize;
            rows.swap(at, other);
        }
    }
    rows
}

// the lowest place a row not yet delivered has
fn floors_of(rows: &[Row]) -> Vec<WritePlace> {
    let mut floors = vec![WritePlace(u64::MAX); rows.len()];
    let mut lowest = u64::MAX;
    for at in (0..rows.len()).rev() {
        floors[at] = WritePlace(lowest);
        lowest = lowest.min(rows[at].entry.place.0);
    }
    floors
}

fn newest(model: &mut BTreeMap<Vec<u8>, KeyEntry>, key: Vec<u8>, entry: KeyEntry) {
    let held = model.entry(key).or_insert(entry);
    if entry.place > held.place {
        *held = entry;
    }
}

fn live(model: &BTreeMap<Vec<u8>, KeyEntry>) -> Vec<(Vec<u8>, KeyEntry)> {
    model.iter().filter(|(_key, entry)| !entry.is_grave).map(|(key, entry)| (key.clone(), *entry)).collect()
}

fn assert_matches(index: &SortedKeys, model: &BTreeMap<Vec<u8>, KeyEntry>, width: usize, keys: u64) {
    assert_eq!(index.check(), Ok(()));
    for key in 0..keys {
        let bytes = key_bytes(width, key);
        let found = index.find(&bytes).filter(|entry| !entry.is_grave);
        let expected = model.get(&bytes).filter(|entry| !entry.is_grave);
        assert_eq!(found, expected.copied(), "key {key}");
    }
    let mut seen = Vec::new();
    index.visit(|key, entry| {
        if !entry.is_grave {
            seen.push((key.to_vec(), *entry));
        }
    });
    assert_eq!(seen, live(model));
}

fn scan(index: &SortedKeys, width: usize, is_descending: bool, start: Option<(Vec<u8>, bool)>) -> Vec<(Vec<u8>, KeyEntry)> {
    let mut batch = KeyBatch::new(width, BATCH);
    let mut out: Vec<(Vec<u8>, KeyEntry)> = Vec::new();
    let mut from = start;
    loop {
        let scan_from = match &from {
            None => ScanFrom::Edge,
            Some((key, is_inclusive)) => ScanFrom::Key { key, is_inclusive: *is_inclusive },
        };
        let is_done = if is_descending { index.read_before(scan_from, BATCH, &mut batch) } else { index.read_after(scan_from, BATCH, &mut batch) };
        for at in 0..batch.len() {
            out.push((batch.key(at).to_vec(), batch.entries[at]));
        }
        if is_done {
            return out;
        }
        from = Some((batch.resume_key().to_vec(), false));
    }
}

fn run_seed(seed: u64, width: usize, is_many: bool, keys: u64, row_count: u64) {
    let mut mixer = Mixer(seed);
    let index = SortedKeys::new(width, RowCount(keys)).expect("build index");
    let rows = rows_of(&mut mixer, row_count, keys);
    let floors = floors_of(&rows);
    let mut model = BTreeMap::new();
    if is_many {
        // runs in key order, as a seal hands them over, each under the floor of its last row
        for (start, chunk) in rows.chunks(WINDOW).enumerate() {
            let mut sorted = chunk.to_vec();
            sorted.sort_by(|left, right| key_bytes(width, left.key).cmp(&key_bytes(width, right.key)).then(right.entry.place.cmp(&left.entry.place)));
            sorted.dedup_by_key(|row| row.key);
            let keys: Vec<u8> = sorted.iter().flat_map(|row| key_bytes(width, row.key)).collect();
            let entries: Vec<KeyEntry> = sorted.iter().map(|row| row.entry).collect();
            let floor = floors[(start * WINDOW + chunk.len() - 1).min(rows.len() - 1)];
            index.upsert_many(&keys, &entries, Floors::at(floor), |_row, upserted| assert_ne!(upserted, Upserted::NoRoom));
            for row in chunk {
                newest(&mut model, key_bytes(width, row.key), row.entry);
            }
        }
    } else {
        for (at, row) in rows.iter().enumerate() {
            assert_ne!(index.upsert(&key_bytes(width, row.key), row.entry, Floors::at(floors[at])), Upserted::NoRoom);
            newest(&mut model, key_bytes(width, row.key), row.entry);
        }
    }
    assert_matches(&index, &model, width, keys);

    let expected = live(&model);
    assert_eq!(scan(&index, width, false, None), expected);
    let mut reversed = expected.clone();
    reversed.reverse();
    assert_eq!(scan(&index, width, true, None), reversed);
    for _probe in 0..20 {
        let start = key_bytes(width, mixer.below(keys));
        let is_inclusive = mixer.below(2) == 0;
        let after: Vec<_> = expected.iter().filter(|(key, _entry)| if is_inclusive { *key >= start } else { *key > start }).cloned().collect();
        assert_eq!(scan(&index, width, false, Some((start.clone(), is_inclusive))), after);
        let mut before: Vec<_> = expected.iter().filter(|(key, _entry)| if is_inclusive { *key <= start } else { *key < start }).cloned().collect();
        before.reverse();
        assert_eq!(scan(&index, width, true, Some((start, is_inclusive))), before);
    }

    // a merge moves the entries whose place it kept, and no other
    for (key, entry) in model.iter_mut() {
        let segment = SegmentNumber(entry.segment.0 + 1_000);
        let is_kept = mixer.below(2) == 0;
        let place = if is_kept { entry.place } else { WritePlace(entry.place.0 + 1) };
        let is_held = index.find(key) == Some(*entry);
        let moved = index.move_entry(key, place, segment, FileOffset(5));
        assert_eq!(moved, is_kept && is_held);
        if moved {
            entry.segment = segment;
            entry.offset = FileOffset(5);
        }
    }
    assert_matches(&index, &model, width, keys);

    // a cover takes out the older entries in its range
    for _cover in 0..6 {
        let (low, high) = (mixer.below(keys), mixer.below(keys));
        let (start, end) = (key_bytes(width, low.min(high)), key_bytes(width, low.max(high)));
        let below = WritePlace(mixer.below(row_count));
        let is_open = mixer.below(4) == 0;
        let end = (!is_open).then_some(end);
        index.remove_range(&start, end.as_deref(), below);
        model.retain(|key, entry| *key < start || end.as_ref().is_some_and(|end| key >= end) || entry.place >= below);
        assert_matches(&index, &model, width, keys);
    }

    if keys == DEEP_KEYS {
        assert!(index.deepest() >= 3, "{} levels", index.deepest());
    }

    // graves past the floor drop every entry, and every page goes back
    for key in 0..keys {
        index.upsert(&key_bytes(width, key), entry(row_count + 1 + key, true), Floors::at(WritePlace(u64::MAX)));
    }
    assert_eq!(index.check(), Ok(()));
    assert_eq!(index.entry_count(), RowCount(0));
    assert_eq!(index.free_pages(), index.page_count());
}

#[test]
fn matches_the_model_one_row_at_a_time() {
    for seed in 0..SEEDS {
        for width in [3, 16, 17, 64] {
            run_seed(seed, width, false, KEYS, ROWS);
        }
    }
}

#[test]
fn matches_the_model_in_runs() {
    for seed in 0..SEEDS {
        for width in [3, 16, 17, 64] {
            run_seed(seed + 1_000, width, true, KEYS, ROWS);
        }
    }
}

// a grave sealed before an older value of its key keeps the value out, until the floor passes it
#[test]
fn a_grave_holds_back_an_older_value() {
    let index = SortedKeys::new(16, RowCount(100)).expect("build index");
    let key = [9; 16];
    assert_eq!(index.upsert(&key, entry(20, true), Floors::at(WritePlace(10))), Upserted::Added);
    assert_eq!(index.upsert(&key, entry(10, false), Floors::at(WritePlace(11))), Upserted::Kept);
    assert!(index.find(&key).is_some_and(|entry| entry.is_grave));
    assert_eq!(index.upsert(&key, entry(30, true), Floors::at(WritePlace(40))), Upserted::Dropped);
    assert_eq!(index.find(&key), None);
    assert_eq!(index.check(), Ok(()));
}

// keys in order fill each leaf whole
#[test]
fn keys_in_order_fill_their_leaves() {
    let rows = 50_000;
    let index = SortedKeys::new(16, RowCount(rows)).expect("build index");
    for key in 0..rows {
        let mut bytes = [0; 16];
        bytes[8..].copy_from_slice(&key.to_be_bytes());
        assert_eq!(index.upsert(&bytes, entry(key + 1, false), Floors::at(WritePlace(0))), Upserted::Added);
    }
    assert_eq!(index.check(), Ok(()));
    let used = index.page_count() - index.free_pages();
    let leaves = rows.div_ceil(index.leaf_capacity() as u64) as u32;
    assert!(used <= leaves + leaves.div_ceil(64) + 2, "{used} pages for {leaves} full leaves");
}

// a pool with no page left marks the row's segment, and a clear after a refill takes the mark away
#[test]
fn past_capacity_sets_a_mark() {
    let index = SortedKeys::new(16, RowCount(1)).expect("build index");
    let mut no_room = None;
    for key in 0..1_000_000u64 {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&key.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
        let mut row = entry(key + 1, false);
        row.segment = SegmentNumber(7);
        if index.upsert(&bytes, row, Floors::at(WritePlace(0))) == Upserted::NoRoom {
            no_room = Some(key);
            break;
        }
    }
    assert!(no_room.is_some());
    assert_eq!(index.check(), Ok(()));
    assert_eq!(index.mark(), Some(SegmentNumber(7)));
    assert_eq!(index.past_capacity(), RowCount(1));
    assert!(index.clear_mark(SegmentNumber(7), RowCount(1)));
    assert_eq!(index.mark(), None);
}

// a mark keeps the floor its first missed row's call offered. Under it a row whose key has no entry is passed, one at or over it
// goes in, and a key with an entry takes its newer row, by one upsert or many. A drop passes nothing, and after a clear the next
// mark takes the floor of its own call
#[test]
fn a_mark_passes_rows_its_index_took_before_it() {
    let index = SortedKeys::new(16, RowCount(1)).expect("build index");
    let key_of = |key: u64| {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&key.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
        bytes
    };
    let offered = WritePlace(5_000_000);
    let seal = Floors { offered, ..Floors::at(WritePlace(0)) };
    let mut filled = 0;
    loop {
        let mut row = entry(offered.0 + filled, false);
        row.segment = SegmentNumber(7);
        match index.upsert(&key_of(filled), row, seal) {
            Upserted::NoRoom => break,
            upserted => assert_eq!(upserted, Upserted::Added),
        }
        filled += 1;
    }
    assert_eq!(index.mark(), Some(SegmentNumber(7)));
    assert_eq!(index.add_floor(), offered);
    // the lower half of the keys go, which gives their leaves' pages back
    let mut half = [0; 16];
    half[0] = 0x80;
    index.remove_range(&[0; 16], Some(&half), WritePlace(u64::MAX));
    let gone = (0..filled).find(|key| index.find(&key_of(*key)).is_none()).expect("a key that went");
    let kept = (0..filled).find(|key| index.find(&key_of(*key)).is_some()).expect("a key that stayed");
    let late = Floors { adds: index.add_floor(), offered: index.add_floor(), ..Floors::at(WritePlace(0)) };
    assert_eq!(index.upsert(&key_of(gone), entry(offered.0 - 1, false), late), Upserted::Passed);
    assert_eq!(index.find(&key_of(gone)), None);
    let mut passed = Vec::new();
    index.upsert_many(&key_of(gone), &[entry(offered.0 - 2, false)], late, |_row, upserted| passed.push(upserted));
    assert_eq!(passed, vec![Upserted::Passed]);
    assert_eq!(index.find(&key_of(gone)), None);
    assert_eq!(index.upsert(&key_of(gone), entry(offered.0 * 3, false), late), Upserted::Added);
    assert_eq!(index.upsert(&key_of(kept), entry(offered.0 * 2, false), late), Upserted::Replaced);
    assert_eq!(index.mark(), Some(SegmentNumber(7)), "nothing found no room");
    assert_eq!(index.check(), Ok(()));
    // a drop leaves every row missing, so a refill passes none
    let _freed = index.drop_entries(|| {});
    assert_eq!(index.add_floor(), WritePlace(0));
    let missed = index.past_capacity();
    assert!(index.end_refill(SegmentNumber(0), missed, index.drop_count().expect("no drop runs")));
    assert_eq!(index.add_floor(), WritePlace(0));
    // the next mark takes the floor its own call offered
    let mut key = 0;
    let second = Floors { offered: WritePlace(9), ..Floors::at(WritePlace(0)) };
    while index.upsert(&key_of(key), entry(offered.0 + key, false), second) != Upserted::NoRoom {
        key += 1;
    }
    assert_eq!(index.add_floor(), WritePlace(9));
}

// a merge's dropped grave takes its key's entry out only when the entry is that grave: a value, a grave at another place and a
// key of another width stay, and the grave count follows
#[test]
fn a_dropped_grave_takes_out_its_own_entry() {
    let index = SortedKeys::new(16, RowCount(1_000)).expect("build index");
    let (grave, value, newer) = ([1; 16], [2; 16], [3; 16]);
    index.upsert(&grave, entry(10, true), Floors::at(WritePlace(0)));
    index.upsert(&value, entry(11, false), Floors::at(WritePlace(0)));
    index.upsert(&newer, entry(12, true), Floors::at(WritePlace(0)));
    assert_eq!(index.grave_count(), RowCount(2));
    assert!(!index.remove_grave(&value, WritePlace(11)), "a value went");
    assert!(!index.remove_grave(&newer, WritePlace(9)), "a grave at another place went");
    assert!(!index.remove_grave(&grave[..8], WritePlace(10)), "a short key went");
    assert!(index.remove_grave(&grave, WritePlace(10)));
    assert!(!index.remove_grave(&grave, WritePlace(10)), "the grave went twice");
    assert_eq!(index.find(&grave), None);
    assert!(index.find(&value).is_some() && index.find(&newer).is_some());
    assert_eq!(index.grave_count(), RowCount(1));
    assert_eq!(index.graves_removed(), 1);
    assert_eq!(index.check(), Ok(()));
}

// a purge walk over every part takes out the graves under its floor and keeps the rest, values and newer graves, with the
// lowest kept grave's place. Leaves it empties leave the tree, and nothing goes while a mark stands
#[test]
fn a_purge_walk_takes_out_the_graves_its_floor_passed() {
    let keys = 6 * PURGE_GRAVES;
    let index = SortedKeys::new(16, RowCount(keys)).expect("build index");
    let floor = WritePlace(2 * keys);
    // a run of keys holds only old graves, so its leaves empty
    for key in 0..keys {
        let (place, is_grave) = match key % 3 {
            _ if key < keys / 3 => (key + 1, true),
            0 => (key + 1, false),
            1 => (key + 1, true),
            _ => (floor.0 + key, true),
        };
        index.upsert(&ordered_key(key), entry(place, is_grave), Floors::at(WritePlace(0)));
    }
    let (live, old, new) = (
        (keys / 3..keys).filter(|key| key % 3 == 0).count() as u64,
        keys / 3 + (keys / 3..keys).filter(|key| key % 3 == 1).count() as u64,
        (keys / 3..keys).filter(|key| key % 3 == 2).count() as u64,
    );
    assert_eq!(index.grave_count(), RowCount(old + new));
    let pages = index.free_pages();
    assert!(index.is_purge_due(|| floor));
    let (mut removed, mut lowest_kept, mut steps) = (0, WritePlace(NO_FLOOR), 0);
    for part in 0..PARTS {
        let mut from = None;
        loop {
            let step = index.purge_step(part, from.as_ref(), floor);
            assert!(step.leaves <= 4, "a step went through {} leaves", step.leaves);
            removed += step.removed;
            lowest_kept = lowest_kept.min(step.lowest_kept);
            steps += 1;
            if step.next.is_none() {
                break;
            }
            from = step.next;
        }
    }
    index.end_purge(lowest_kept);
    assert_eq!(removed, old);
    assert_eq!(index.grave_count(), RowCount(new));
    assert_eq!(index.entry_count(), RowCount(live + new));
    let first_new = (keys / 3..keys).find(|key| key % 3 == 2).expect("a newer grave");
    assert_eq!(lowest_kept, WritePlace(floor.0 + first_new));
    assert!(index.free_pages() > pages, "no emptied leaf gave its page back");
    assert!(steps > PARTS, "{steps} steps");
    for key in 0..keys {
        let found = index.find(&ordered_key(key));
        match key % 3 {
            _ if key < keys / 3 => assert_eq!(found, None),
            0 => assert!(found.is_some_and(|found| !found.is_grave)),
            1 => assert_eq!(found, None),
            _ => assert!(found.is_some_and(|found| found.is_grave)),
        }
    }
    assert_eq!(index.graves_removed(), old);
    assert_eq!(index.check(), Ok(()));
    // the walk waits now for the floor to pass a grave it kept, or for the graves to grow
    assert!(index.grave_count().0 >= PURGE_GRAVES, "too few graves left to test the wait");
    assert!(!index.is_purge_due(|| floor));
    assert!(!index.is_purge_due(|| lowest_kept));
    assert!(index.is_purge_due(|| WritePlace(lowest_kept.0 + 1)));
    // a mark stops a step
    index.mark_from(reel::segment::segment_tail::SegmentNumber(3));
    let step = index.purge_step(0, None, WritePlace(u64::MAX));
    assert_eq!(step.removed, 0);
    assert!(!index.is_purge_due(|| WritePlace(u64::MAX)));
}

// a walk over an index that lost seven keys in eight takes the graves out, packs the sparse leaves in one pass to near what the
// live keys fill, and keeps every live key
#[test]
fn a_walk_packs_a_sparse_index() {
    let keys = 400_000u64;
    let index = SortedKeys::new(16, RowCount(keys)).expect("build index");
    let key_of = |key: u64| {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&key.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
        bytes
    };
    for key in 0..keys {
        index.upsert(&key_of(key), entry(key + 1, false), Floors::at(WritePlace(0)));
    }
    for key in (0..keys).filter(|key| key % 8 != 0) {
        index.upsert(&key_of(key), entry(keys + key + 1, true), Floors::at(WritePlace(0)));
    }
    let used = |index: &SortedKeys| u64::from(index.page_count() - index.free_pages());
    let loaded = used(&index);
    assert!(index.is_purge_due(|| WritePlace(u64::MAX)));
    for part in 0..PARTS {
        let mut from = None;
        loop {
            let step = index.purge_step(part, from.as_ref(), WritePlace(u64::MAX));
            assert!(step.leaves <= 4, "a step went through {} leaves", step.leaves);
            if step.next.is_none() {
                break;
            }
            from = step.next;
        }
    }
    index.end_purge(WritePlace(NO_FLOOR));
    let dense = index.entry_count().0.div_ceil(index.leaf_capacity() as u64 * 3 / 4);
    assert_eq!(index.entry_count(), RowCount(keys / 8));
    assert_eq!(index.grave_count(), RowCount(0));
    assert!(used(&index) * 3 < loaded, "{} pages in use of the {loaded} loaded", used(&index));
    assert!(used(&index) <= dense * 2, "{} pages in use for {dense} dense", used(&index));
    assert!(!index.is_purge_due(|| WritePlace(u64::MAX)), "a packed index asks for another walk");
    for key in 0..keys {
        assert_eq!(index.find(&key_of(key)).is_some(), key % 8 == 0, "key {key}");
    }
    assert_eq!(index.check(), Ok(()));
}

// a value pool whose few held values sit in every extent keeps them all at a give-back and notes itself pinned. A sweep that lets
// go of the values past what it meant to keep empties the extents past that, and the next give-back takes them, while the values
// under the line stay held
#[test]
fn a_value_sweep_unpins_the_high_extents() {
    use reel::index::value_pages::{VALUE_PAGE_BYTES, ValuePages};
    use std::sync::Arc;
    let keys = 20_000u64;
    let pages = 4_096u32;
    let pool = Arc::new(ValuePages::growing(pages, &[pages], pages, pages).expect("pool"));
    let index = SortedKeys::new(16, RowCount(keys)).expect("build index").holding_values(Arc::clone(&pool), (0, true));
    for key in 0..keys {
        index.upsert(&ordered_key(key), entry(key + 1, false), Floors::at(WritePlace(0)));
    }
    let value = [7u8; 600];
    let hold = |key: u64| {
        let row = entry(key + 1, false);
        index.hold_value(&ordered_key(key), (row.place, row.segment, row.offset), &value)
    };
    for key in 0..keys {
        assert!(hold(key), "key {key} held nothing");
    }
    // keys in order fill each leaf whole and its chain takes the pool's next pages, so a key taken out of three leaves in four
    // lets their chains go and leaves one chain in about every extent
    let leaf = index.leaf_capacity() as u64;
    for first in (0..keys).step_by(leaf as usize).filter(|first| !(first / leaf).is_multiple_of(4)) {
        index.remove_range(&ordered_key(first), Some(&ordered_key(first + 1)), WritePlace(u64::MAX));
    }
    let room = pool.room();
    let decay = reel::pool_room::decay_nanos();
    let committed = room.committed();
    room.release_idle(1);
    room.release_idle(1 + decay);
    let _released = room.finish_releases();
    let pinned = room.take_pinned().expect("a pool held in every extent reads as pinned");
    assert!(room.committed() > pinned + room.extent(), "the pool gave back {} of {committed} B with a page in every extent", committed - room.committed());
    let line = pinned.div_ceil(VALUE_PAGE_BYTES) as u32;
    for part in 0..PARTS {
        let mut from = None;
        loop {
            from = index.drop_values_past(part, from.as_ref(), line);
            if from.is_none() {
                break;
            }
        }
    }
    room.release_idle(2 * decay);
    room.release_idle(3 * decay + 1);
    let _released = room.finish_releases();
    assert!(room.committed() <= pinned + room.extent(), "the pool holds {} B past the line at {pinned} B", room.committed());
    assert!(room.used() > 0 && room.used() <= pinned, "{} B in use, the line at {pinned} B", room.used());
    assert_eq!(index.check(), Ok(()));
}

// a drop gives every page back and marks the index from segment 0 with every entry counted past capacity, the parts read empty,
// and the index takes rows again and clears its mark once a refill puts them back
#[test]
fn a_drop_empties_the_index_and_a_refill_brings_it_back() {
    let index = SortedKeys::new(16, RowCount(20_000)).expect("build index");
    let key_of = |key: u64| {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&key.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
        bytes
    };
    for key in 0..10_000u64 {
        assert_eq!(index.upsert(&key_of(key), entry(key + 1, false), Floors::at(WritePlace(0))), Upserted::Added);
    }
    let used = index.page_count() - index.free_pages();
    assert!(used > 10, "{used} pages in use");
    let freed = index.drop_entries(|| {});
    assert_eq!(freed, used, "the drop left pages in use");
    assert_eq!(index.check(), Ok(()));
    assert_eq!(index.entry_count(), RowCount(0));
    assert_eq!(index.mark(), Some(SegmentNumber(0)));
    assert_eq!(index.past_capacity(), RowCount(10_000));
    assert!(index.is_dropped());
    assert!(index.find(&key_of(5)).is_none());
    let mut batch = KeyBatch::new(16, 64);
    assert!(index.read_after(ScanFrom::Edge, 64, &mut batch));
    assert!(batch.is_empty());
    // a refill that started before a second drop can't clear the mark
    let missed = index.past_capacity();
    let drops = index.drop_count().expect("no drop runs");
    for key in 0..10_000u64 {
        index.upsert(&key_of(key), entry(key + 1, false), Floors::at(WritePlace(0)));
    }
    let _freed = index.drop_entries(|| {});
    assert!(!index.end_refill(SegmentNumber(0), missed, drops));
    assert_eq!(index.mark(), Some(SegmentNumber(0)));
    assert!(index.is_dropped());
    let missed = index.past_capacity();
    index.set_may_refill(true);
    assert!(index.may_refill());
    // a refill that met an unreadable block keeps the drop, and the next waits out the back-off
    index.refill_failed(1_000);
    assert!(index.is_dropped());
    assert!(!index.is_refill_due(1_000 + reel::index::sorted_keys::REFILL_RETRY_NANOS - 1));
    assert!(index.is_refill_due(1_000 + reel::index::sorted_keys::REFILL_RETRY_NANOS));
    for key in 0..10_000u64 {
        index.upsert(&key_of(key), entry(key + 1, false), Floors::at(WritePlace(0)));
    }
    assert!(index.end_refill(SegmentNumber(0), missed, index.drop_count().expect("no drop runs")));
    assert_eq!(index.mark(), None);
    assert!(!index.is_dropped() && !index.may_refill());
    assert_eq!(index.past_capacity(), RowCount(0));
    assert_eq!(index.entry_count(), RowCount(10_000));
    assert_eq!(index.check(), Ok(()));
}

// wide keys and many rows reach three levels, so inner pages split and empty
#[test]
fn matches_the_model_three_levels_deep() {
    for seed in 0..DEEP_SEEDS {
        run_seed(seed + 2_000, 64, seed % 2 == 0, DEEP_KEYS, DEEP_ROWS);
    }
}

fn ordered_key(key: u64) -> [u8; 16] {
    let mut bytes = [0; 16];
    bytes[8..].copy_from_slice(&key.to_be_bytes());
    bytes
}

// a full leaf keeps its graves over the floor when it makes room, and drops the ones under it
#[test]
fn a_full_leaf_drops_only_graves_under_the_floor() {
    let index = SortedKeys::new(16, RowCount(10_000)).expect("build index");
    let capacity = index.leaf_capacity() as u64;
    for key in 0..capacity {
        assert_eq!(index.upsert(&ordered_key(key), entry(1_000 + key, true), Floors::at(WritePlace(0))), Upserted::Added);
    }
    assert_eq!(index.upsert(&ordered_key(capacity), entry(5_000, false), Floors::at(WritePlace(0))), Upserted::Added);
    for key in 0..capacity {
        assert_eq!(index.upsert(&ordered_key(key), entry(key + 1, false), Floors::at(WritePlace(0))), Upserted::Kept, "key {key}");
    }
    assert_eq!(index.check(), Ok(()));

    let index = SortedKeys::new(16, RowCount(10_000)).expect("build index");
    for key in 0..capacity {
        index.upsert(&ordered_key(key), entry(key + 1, true), Floors::at(WritePlace(0)));
    }
    assert_eq!(index.upsert(&ordered_key(capacity), entry(5_000, false), Floors::at(WritePlace(capacity + 1))), Upserted::Added);
    assert_eq!(index.entry_count(), RowCount(1));
    assert_eq!(index.page_count() - index.free_pages(), 1);
    assert_eq!(index.check(), Ok(()));
}

// a root left with one child folds into it
#[test]
fn a_root_with_one_child_folds() {
    let index = SortedKeys::new(16, RowCount(10_000)).expect("build index");
    let capacity = index.leaf_capacity() as u64;
    for key in 0..2 * capacity {
        index.upsert(&ordered_key(key), entry(key + 1, false), Floors::at(WritePlace(0)));
    }
    assert_eq!(index.deepest(), 2);
    assert_eq!(index.remove_range(&ordered_key(0), Some(&ordered_key(capacity)), WritePlace(u64::MAX)), capacity);
    assert_eq!(index.check(), Ok(()));
    assert_eq!(index.deepest(), 1);
}

// a scan over a run of graves stops after a fixed count of entries and goes on from the last one it looked at
#[test]
fn a_scan_over_graves_stops_and_goes_on() {
    let index = SortedKeys::new(16, RowCount(10_000)).expect("build index");
    let graves = 1_000;
    for key in 0..graves {
        index.upsert(&ordered_key(key), entry(key + 1, true), Floors::at(WritePlace(0)));
    }
    index.upsert(&ordered_key(graves), entry(graves + 1, false), Floors::at(WritePlace(0)));
    let mut batch = KeyBatch::new(16, 10);
    let mut from: Option<Vec<u8>> = None;
    let mut calls = 0;
    loop {
        let scan_from = match &from {
            None => ScanFrom::Edge,
            Some(key) => ScanFrom::Key { key: key.as_slice(), is_inclusive: false },
        };
        let is_done = index.read_after(scan_from, 10, &mut batch);
        calls += 1;
        if is_done {
            break;
        }
        assert!(batch.is_empty(), "graves come before the value");
        from = Some(batch.resume_key().to_vec());
    }
    assert_eq!(batch.len(), 1);
    assert_eq!(calls, (graves + 1).div_ceil(MOST_LOOKED as u64) as usize);
}

// two versions of a key in one run, newest first as a seal hands them over, leave one entry
#[test]
fn a_run_with_two_versions_of_a_key_keeps_one_entry() {
    let index = SortedKeys::new(16, RowCount(10_000)).expect("build index");
    index.upsert(&ordered_key(0), entry(1, false), Floors::at(WritePlace(0)));
    let mut keys = Vec::new();
    let mut entries = Vec::new();
    for key in 1..50u64 {
        keys.extend_from_slice(&ordered_key(key));
        entries.push(entry(1_000 + key, false));
        keys.extend_from_slice(&ordered_key(key));
        entries.push(entry(key, false));
    }
    index.upsert_many(&keys, &entries, Floors::at(WritePlace(0)), |_row, _upserted| {});
    assert_eq!(index.check(), Ok(()));
    assert_eq!(index.entry_count(), RowCount(50));
    for key in 1..50u64 {
        assert_eq!(index.find(&ordered_key(key)).map(|entry| entry.place), Some(WritePlace(1_000 + key)));
    }
}

// a start of another width takes the stored key it packs to only where that key sorts on the scan's side of the start, either
// flag, both ways
#[test]
fn starts_of_another_width() {
    let index = SortedKeys::new(4, RowCount(100)).expect("build index");
    let stored = [[1, 2, 0, 0], [1, 2, 3, 4], [1, 2, 3, 5]];
    for (place, key) in stored.iter().enumerate() {
        index.upsert(key, entry(place as u64 + 1, false), Floors::at(WritePlace(0)));
    }
    let scan = |start: &[u8], is_inclusive: bool, is_ascending: bool| {
        let mut batch = KeyBatch::new(4, 10);
        let from = ScanFrom::Key { key: start, is_inclusive };
        let is_done = if is_ascending { index.read_after(from, 10, &mut batch) } else { index.read_before(from, 10, &mut batch) };
        assert!(is_done);
        (0..batch.len()).map(|at| batch.key(at).to_vec()).collect::<Vec<_>>()
    };
    for is_inclusive in [false, true] {
        // [1, 2] sorts below [1, 2, 0, 0], so going up takes it and going down doesn't
        assert_eq!(scan(&[1, 2], is_inclusive, true), stored.iter().map(|key| key.to_vec()).collect::<Vec<_>>());
        assert_eq!(scan(&[1, 2], is_inclusive, false), Vec::<Vec<u8>>::new());
        // [1, 2, 3, 4, 9] sorts above [1, 2, 3, 4], so going up skips it and going down takes it
        assert_eq!(scan(&[1, 2, 3, 4, 9], is_inclusive, true), vec![vec![1, 2, 3, 5]]);
        assert_eq!(scan(&[1, 2, 3, 4, 9], is_inclusive, false), vec![vec![1, 2, 3, 4], vec![1, 2, 0, 0]]);
    }
    assert_eq!(scan(&[1, 2, 3, 4], false, true), vec![vec![1, 2, 3, 5]]);
    assert_eq!(scan(&[1, 2, 3, 4], true, false), vec![vec![1, 2, 3, 4], vec![1, 2, 0, 0]]);
}

// a width that fills no whole word packs a long start's extra bytes into the last word's padding, and orders it all the same
#[test]
fn starts_past_a_part_word() {
    let index = SortedKeys::new(6, RowCount(100)).expect("build index");
    let stored = [[1, 2, 3, 4, 5, 6], [1, 2, 3, 4, 5, 7]];
    for (place, key) in stored.iter().enumerate() {
        index.upsert(key, entry(place as u64 + 1, false), Floors::at(WritePlace(0)));
    }
    let scan = |start: &[u8], is_ascending: bool| {
        let mut batch = KeyBatch::new(6, 10);
        let from = ScanFrom::Key { key: start, is_inclusive: true };
        let is_done = if is_ascending { index.read_after(from, 10, &mut batch) } else { index.read_before(from, 10, &mut batch) };
        assert!(is_done);
        (0..batch.len()).map(|at| batch.key(at).to_vec()).collect::<Vec<_>>()
    };
    // both seven-byte starts sort above [1, 2, 3, 4, 5, 6] and below [1, 2, 3, 4, 5, 7]
    for start in [[1, 2, 3, 4, 5, 6, 0], [1, 2, 3, 4, 5, 6, 9]] {
        assert_eq!(scan(&start, true), vec![vec![1, 2, 3, 4, 5, 7]]);
        assert_eq!(scan(&start, false), vec![vec![1, 2, 3, 4, 5, 6]]);
    }
}

// the budget's figure for a sorted index is the heap the built index holds
#[test]
fn planned_bytes_match_the_built_index() {
    for (width, rows) in [(8, 1_000), (16, 100_000), (17, 2_000_000), (64, 300_000)] {
        let index = SortedKeys::new(width, RowCount(rows)).expect("build index");
        assert_eq!(reel::index::sorted_keys::planned_index_bytes(width, RowCount(rows)), index.heap_bytes(), "{width} B keys, {rows} rows");
    }
}


// a fresh index fills the pages it starts with, takes no row past them, and takes rows again once its room grows, every one found
#[test]
fn fresh_index_grows_with_its_room() {
    let rows = 200_000u64;
    let index = SortedKeys::growing(16, RowCount(rows), RowCount(0), RowCount(rows), ByteCount(0)).expect("build index");
    let start = index.page_count();
    assert!(start < index.room().reserved() as u32 / 4096 / 2, "a fresh index started with {start} pages");
    let mut first_miss = None;
    for key in 0..rows {
        if index.upsert(&ordered_key(key), entry(key + 1, false), Floors::at(WritePlace(0))) == Upserted::NoRoom {
            first_miss = Some(key);
            break;
        }
    }
    let first_miss = first_miss.expect("the first part held every row");
    index.room().grow_to(index.room().reserved()).expect("grow");
    assert!(index.page_count() > start);
    for key in first_miss..rows {
        assert_eq!(index.upsert(&ordered_key(key), entry(key + 1, false), Floors::at(WritePlace(0))), Upserted::Added);
    }
    assert_eq!(index.check(), Ok(()));
    assert!((0..rows).all(|key| index.find(&ordered_key(key)).is_some()));
}

#[test]
fn a_refill_grows_its_room_to_a_quarter_past_its_plan() {
    use reel::engine::complete_path::{refill_ceiling, refill_growth};
    let plan = 1 << 20;
    // a refill short of pages at every step grows an eighth of the plan at a time and stops at the ceiling
    let mut committed = plan;
    let mut steps = 0;
    while let Some(bytes) = refill_growth(plan, committed, 0) {
        assert!(bytes > committed && bytes <= refill_ceiling(plan));
        committed = bytes;
        steps += 1;
    }
    assert_eq!(committed, refill_ceiling(plan));
    assert_eq!(steps, 2);
    // a sixteenth of the plan free is enough
    assert_eq!(refill_growth(plan, plan, plan / 16), None);
    assert_eq!(refill_growth(plan, plan, plan / 16 - 1), Some(plan + plan / 8));
}

// a seal's row finds no room while a refill's clear sits between its count check and its floor reset. The
// clear goes through, the row's mark stands, and the reset wipes the floor the row's call kept. The next seal's missed row then
// sets a floor above the first row, and a refill passes that row though its key never had an entry
#[test]
fn a_clear_keeps_the_floor_of_a_row_missed_beside_it() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
    // the race shows by chance, about once in 400,000 rounds on a Mac, so the test runs for a time and not a count
    const BUDGET: std::time::Duration = std::time::Duration::from_secs(3);
    const LOOK_EVERY: u64 = 4_096;
    const SPINS_BEFORE_YIELD: u32 = 4_096;
    let spin = |spins: &mut u32| {
        *spins += 1;
        if *spins < SPINS_BEFORE_YIELD {
            std::hint::spin_loop();
        } else {
            std::thread::yield_now();
        }
    };
    let index = SortedKeys::new(16, RowCount(1)).expect("build index");
    let key_of = |key: u64, low: u8| {
        let mut bytes = [0; 16];
        bytes[0] = 0x42;
        bytes[1..9].copy_from_slice(&key.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
        bytes[15] = low;
        bytes
    };
    let quiet = Floors::at(WritePlace(0));
    let mut filled = 0;
    loop {
        let mut row = entry(1_000 + filled, false);
        row.segment = SegmentNumber(7);
        if index.upsert(&key_of(filled, 0), row, quiet) == Upserted::NoRoom {
            break;
        }
        filled += 1;
    }
    // three keys beside the one that found no room fall in its full leaf, so each finds none either
    let (first, second, third) = (key_of(filled, 1), key_of(filled, 2), key_of(filled, 3));
    let base_of = |round: u64| 10_000_000 + round * 1_000;
    let segment_of = |round: u64| SegmentNumber(100 + round);
    let row_at = |place: u64, round: u64| {
        let mut row = entry(place, false);
        row.segment = segment_of(round);
        row
    };
    let seal_of = |round: u64| Floors { offered: WritePlace(base_of(round)), ..Floors::at(WritePlace(0)) };
    let (go, done, stop) = (AtomicU64::new(0), AtomicU64::new(0), AtomicBool::new(false));
    let mut hit = None;
    let (mut put_back, mut cleared_first) = (0u64, 0u64);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            let (mut last, mut spins) = (0, 0);
            loop {
                let turn = go.load(Ordering::Acquire);
                if turn == last {
                    if stop.load(Ordering::Acquire) {
                        return;
                    }
                    spin(&mut spins);
                    continue;
                }
                (last, spins) = (turn, 0);
                let round = turn - 1;
                // the seal's second missed row, under the same floors as its first
                let upserted = index.upsert(&second, row_at(base_of(round) + 6, round), seal_of(round));
                assert_eq!(upserted, Upserted::NoRoom);
                done.store(turn, Ordering::Release);
            }
        });
        let started = std::time::Instant::now();
        for round in 0.. {
            if round % LOOK_EVERY == 0 && started.elapsed() > BUDGET {
                break;
            }
            if let Some(mark) = index.mark() {
                assert!(index.clear_mark(mark, index.past_capacity()), "the reset clear failed");
            }
            assert_eq!(index.upsert(&first, row_at(base_of(round) + 5, round), seal_of(round)), Upserted::NoRoom);
            assert_eq!((index.mark(), index.add_floor()), (Some(segment_of(round)), WritePlace(base_of(round))));
            go.store(round + 1, Ordering::Release);
            for _spin in 0..round % 512 {
                std::hint::spin_loop();
            }
            // the refill that began before the seal ends: it counted one missed row
            let is_cleared = index.clear_mark(segment_of(round), RowCount(1));
            let mut spins = 0;
            while done.load(Ordering::Acquire) != round + 1 {
                spin(&mut spins);
            }
            put_back += u64::from(!is_cleared);
            cleared_first += u64::from(is_cleared && index.mark().is_none());
            if index.mark().is_none() {
                continue;
            }
            // the next seal's missed row, with every open place above the rows before it
            let later = Floors { offered: WritePlace(base_of(round) + 100), ..Floors::at(WritePlace(0)) };
            assert_eq!(index.upsert(&third, row_at(base_of(round) + 105, round), later), Upserted::NoRoom);
            // a refill offers the row the seal missed
            let floor = index.add_floor();
            let refill = Floors { adds: floor, offered: floor, ..Floors::at(WritePlace(0)) };
            if index.upsert(&second, row_at(base_of(round) + 6, round), refill) == Upserted::Passed {
                hit = Some((round, is_cleared, floor, base_of(round) + 6));
                break;
            }
        }
        stop.store(true, Ordering::Release);
    });
    eprintln!("{put_back} clears put back, {cleared_first} cleared with no mark after");
    assert_eq!(hit, None, "a refill passed a row that found no room under the standing mark: (round, cleared, add floor, row place)");
}

// every key in one part, in a hashed order, so the part's tree grows three levels and takes its inner pages
// all through the load. The walk packs and moves leaves down. An inner page stays in the page it was given, so the extents the
// inner pages sit in never empty and the room can't give them back
#[test]
fn a_packed_deep_tree_gives_its_extents_back() {
    let keys = 600_000u64;
    let index = SortedKeys::new(16, RowCount(keys * 2)).expect("build index");
    let key_of = |key: u64| {
        let mut bytes = [0; 16];
        bytes[0] = 0x42;
        bytes[1..9].copy_from_slice(&key.wrapping_mul(0x9E37_79B9_7F4A_7C15).to_be_bytes());
        bytes
    };
    for key in 0..keys {
        assert_eq!(index.upsert(&key_of(key), entry(key + 1, false), Floors::at(WritePlace(0))), Upserted::Added, "key {key}");
    }
    let room = index.room();
    let per_extent = (room.extent() / 4096) as u64;
    let used = |index: &SortedKeys| u64::from(index.page_count() - index.free_pages());
    let held = |index: &SortedKeys| (index.room().committed() / index.room().extent()) as u64 - index.room().empty_extents() as u64;
    eprintln!("loaded: {} pages in use, {} extents of {} pages hold a page, {} levels", used(&index), held(&index), per_extent, index.deepest());
    for key in (0..keys).filter(|key| key % 8 != 0) {
        index.upsert(&key_of(key), entry(keys + key + 1, true), Floors::at(WritePlace(0)));
    }
    for pass in 1..=3 {
        for part in 0..PARTS {
            let mut from = None;
            loop {
                let step = index.purge_step(part, from.as_ref(), WritePlace(u64::MAX));
                if step.next.is_none() {
                    break;
                }
                from = step.next;
            }
        }
        index.end_purge(WritePlace(NO_FLOOR));
        eprintln!("pass {pass}: {} pages in use, {} extents hold a page, {} would do, {} levels", used(&index), held(&index), used(&index).div_ceil(per_extent), index.deepest());
    }
    assert_eq!(index.entry_count(), RowCount(keys / 8));
    for key in 0..keys {
        assert_eq!(index.find(&key_of(key)).is_some(), key % 8 == 0, "key {key}");
    }
    assert_eq!(index.check(), Ok(()));
    let before = room.committed();
    let given = room.release_spare();
    eprintln!("release_spare gave {} KiB of {} KiB back", given >> 10, before >> 10);
    assert!(held(&index) <= used(&index).div_ceil(per_extent) + 2, "{} extents hold a page and {} would do for the {} pages in use", held(&index), used(&index).div_ceil(per_extent), used(&index));
}
