//! A complete column's gets and open: slots point a get at row blocks, and the blocks' keys say which slot is the key's

use std::ops::{Deref, DerefMut};
use std::io::Result as IoResult;
use std::sync::Mutex; use std::sync::atomic::Ordering;
use std::mem;

use reel_core::column_id::ColumnId;
use reel_core::store_error::StoreError;
use reel_core::units::{RowCount, WritePlace};

use crate::config::MAX_KEY_BYTES;
use crate::engine::engine_state::EngineState;
use crate::engine::read_path::{KeyRead, Located, SealedRow, WalkAsk, corruption};
use crate::engine::reports::for_each_column;
use crate::segment::segment_tail::MAX_COLUMNS;
use crate::index::write_row::WriteRow;
use crate::engine::recovery::{point_row, whole_columns, widen_row};
use crate::segment::damage_list::DamagedRange;
use crate::engine::volume::{NO_SEAL, Volume};
use crate::fixed_list::{FixedList, ListFull, ListOut, full};
use crate::guard::hold;
use crate::index::complete_table::{CompleteSlot, CompleteTable, TagMatches, tag_of};
use crate::index::open_slots::OpenSlot;
use crate::index::open_slots::MAX_OPEN_SLOTS;
use crate::index::write_index::{EnterRun, SHARD_COUNT};
use crate::engine::seal_job::SortedRun;
use crate::index::sorted_keys::{Floors, HOLD_ROWS, KeyEntry, LeafAt, NO_FLOOR, PARTS, PackedKey, SortedKeys, planned_index_bytes};
use crate::index::key_hash::{KeyHash, hash_key};
use crate::io::{DeviceReads, InPlace, Io, in_place};
use crate::io::device_error::is_device_error;
use crate::pool::Pool;
use crate::row_kind::RowKind;
use crate::segment::block_cache::BlockKey;
use crate::segment::footer_reader::{FooterAnswer, FooterCaches, FooterQuery, FooterReader, RowAt};
use crate::segment::row_block::{FooterRow, RowBlockWalk};
use crate::segment::segment_tail::SegmentNumber;

/// Row blocks a refill step gives slots, so a unit stays near a walk block's work
pub const REFILL_STEP_BLOCKS: u32 = 16;

/// A span of one segment's row blocks
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct BlockSpan {
    pub segment: SegmentNumber,
    pub first: u32,
    pub end: u32,
}

/// A refill of a complete table past its mark, or of a dropped sorted index, a few row blocks a step
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Refill {
    pub column: ColumnId,
    pub mark: SegmentNumber,
    pub missed: RowCount,
    pub segment: Option<SegmentNumber>,
    pub block: u32,
    /// The sorted index's drops when the refill began, so a refill from before a later drop clears no mark
    pub drops: u64,
    /// The bytes the sorted index planned for its rows when the refill began. Its room grows to a quarter past them at most
    pub plan: usize,
}

/// A walk that takes the grave entries a sorted index's floor passed out of it, a few leaves a step, part by part
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GravePurge {
    pub column: ColumnId,
    pub part: usize,
    /// The key the next step starts from in the part, or its first leaf
    pub from: Option<PackedKey>,
    /// The index's drops when the walk began, so a drop since ends it
    pub drops: u64,
    /// The lowest place of a grave the walk kept so far
    pub lowest_kept: WritePlace,
}

/// The most room a sorted index refill grows to, a quarter past its plan for the leaves random inserts split
pub fn refill_ceiling(plan: usize) -> usize {
    plan + plan / 4
}

/// Read the bytes a refill step grows its room to: an eighth of the plan more once a sixteenth is all that is free, and no
/// further than the ceiling
pub fn refill_growth(plan: usize, committed: usize, free: usize) -> Option<usize> {
    (committed < refill_ceiling(plan) && free < plan / 16).then(|| (committed + plan / 8).min(refill_ceiling(plan)))
}

impl<Backend: Io> EngineState<Backend> {
    /// Read the heap the small block cache holds
    pub fn complete_cache_bytes(&self) -> u64 {
        self.complete_cache.as_ref().map_or(0, |cache| cache.heap_bytes().0)
    }

    /// Find a column's table, if it declares one
    pub fn complete_table(&self, column: ColumnId) -> Option<&CompleteTable> {
        self.complete.get(column.0 as usize).and_then(Option::as_ref)
    }

    /// Check a column's gets go by the spot cache: a complete table or a sorted index answers them with no footer search
    pub fn uses_spot(&self, column: ColumnId) -> bool {
        self.complete_table(column).is_none() && self.sorted_index(column).is_none()
    }

    /// Find a column's sorted index, if it declares one
    pub fn sorted_index(&self, column: ColumnId) -> Option<&SortedKeys> {
        self.sorted.get(column.0 as usize).and_then(Option::as_ref)
    }

    /// Read where an index entry's row lies: an open row while an open slot holds its segment, which an entry made before its seal
    /// names, and a sealed row once the segment sealed
    pub fn located_entry(&self, entry: &KeyEntry) -> Located {
        let open = self.slot_files.iter().position(|slot| slot.segment.load(Ordering::Acquire) == entry.segment.0);
        match open {
            Some(slot) => Located::Open(WriteRow {
                place: entry.place,
                offset: entry.offset,
                length: entry.length,
                kind: if entry.is_grave { RowKind::Grave } else { RowKind::Value },
                slot: OpenSlot(slot as u8),
                segment: entry.segment,
                has_newer_sealed: false,
            }),
            None => Located::Sealed(sealed_of(entry)),
        }
    }

    /// Read the floors a seal gives a sorted index. A seal hands the index one row a key, the key's newest in its segment, so an
    /// older row of a key in the sealing segment never comes, and the drop floor is the lowest place in the other open segments.
    /// The sealing segment's rows of other keys are not in the index yet, so the purge floor counts them too. Past a mark, sealed
    /// rows are out of the index too, so nothing drops. Every row under the purge floor went to the index before, so a mark this
    /// seal sets keeps that as its add floor, marked or not
    pub fn sorted_floor(&self, volume: &Volume<Backend>, index: &SortedKeys, sealing: OpenSlot) -> Floors {
        let claims = hold(&volume.claims);
        let next = WritePlace(self.places.last_given().0.saturating_add(1));
        let lowest = |others: bool| {
            let open = claims.open.iter().filter(|segment| (segment.slot != sealing || !others) && segment.row_count.0 > 0);
            open.map(|segment| segment.lowest_place).min().unwrap_or(next).min(next)
        };
        let offered = lowest(false);
        if index.mark().is_some() {
            return Floors { offered, ..Floors::at(WritePlace(0)) };
        }
        Floors { drops: lowest(true), purges: offered, adds: WritePlace(0), offered }
    }

    /// Enter every open row of a sorted column into its index ahead of its seal, and say how many went in. A volume with a cover
    /// or damage keeps its rows counted, since its walks take the step that answers one key at a time. Each slot's floors are
    /// read before the shards' locks, and a floor read early is lower, so it drops fewer graves
    pub fn enter_open_rows(&self, run: &mut EnterRun) -> u64 {
        run.is_stopped = false;
        if self.is_read_only {
            return 0;
        }
        // an entering holds each shard's write lock for thousands of rows, which a seal's walk and every writer wait behind, so it
        // runs only while no writer waits and no seal is due
        if !self.is_entering_open() {
            run.is_stopped = true;
            return 0;
        }
        self.stop_counting_full_indexes();
        let mut floors = [None; MAX_OPEN_SLOTS];
        for volume in &self.volumes {
            if volume.has_failed() || !volume.covers.is_empty() || !volume.damage.is_empty() {
                continue;
            }
            let claims = hold(&volume.claims);
            let next = WritePlace(self.places.last_given().0.saturating_add(1));
            let lowest = |skip: Option<OpenSlot>| {
                let open = claims.open.iter().filter(|segment| Some(segment.slot) != skip && segment.row_count.0 > 0);
                open.map(|segment| segment.lowest_place).min().unwrap_or(next).min(next)
            };
            for segment in &claims.open {
                if let Some(floor) = floors.get_mut(segment.slot.0 as usize) {
                    // an entering never drops: a grave dropped here would take its key's sealed entry out while a cue under it still
                    // reads by the index, and nothing sends that cue to the footers until the seal. The grave goes in as an entry
                    *floor = Some(Floors { drops: WritePlace(0), purges: lowest(None), adds: WritePlace(0), offered: lowest(None) });
                }
            }
        }
        if floors.iter().all(Option::is_none) {
            return 0;
        }
        let index_of = |column: ColumnId| self.sorted_index(column).filter(|index| index.mark().is_none());
        // a put or a read that came in while the pass held a shard waits on its lock, which no count of waiters sees. Every caller is
        // counted before it takes a lock, so the pass stops at the next look once any caller has come since it began
        let callers_at = self.caller_ops.total();
        let is_open = || self.is_entering_open() && self.caller_ops.total() == callers_at;
        let mut entered = 0;
        for shard in 0..SHARD_COUNT {
            entered += self.index.enter_shard(shard, &floors, index_of, run, &is_open);
            if run.is_stopped {
                break;
            }
        }
        self.rows_entered.fetch_add(entered, Ordering::Relaxed);
        // an entering can fill an index, which marks it
        self.stop_counting_full_indexes();
        entered
    }

    /// Check an entering may take the shards: no writer waits for index room, a slot or its ration, and no volume has a seal due or
    /// running, whose walk would wait behind the entering's holds
    pub fn is_entering_open(&self) -> bool {
        self.index_waiters.load(Ordering::Acquire) == 0
            && !self.slot_line.has_sleepers()
            && self.volumes.iter().all(|volume| !volume.ration.has_line_of_writers() && !crate::engine::reports::has_seal_work(volume))
    }

    /// Stop counting the open rows of a sorted column whose index is missing or full. They stay open, and out of the counts they
    /// hold no other sorted column's buckets open, so those walks can still skip heads
    pub fn stop_counting_full_indexes(&self) {
        for column in (0..self.columns.len()).map(|column| ColumnId(column as u8)) {
            if self.index.is_sorted_counted(column) && self.sorted_index(column).is_none_or(|index| index.mark().is_some()) {
                self.index.stop_counting(column);
            }
        }
    }

    /// Find a key's newest sealed row: through the table on a complete column, and through the footers on any other
    pub async fn search_sealed(
        &self,
        device: &impl DeviceReads<Backend::File>,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
    ) -> Result<Option<SealedRow>, StoreError> {
        Ok(self.search_sealed_at(device, volume, read).await?.0)
    }

    /// Find a key's newest sealed row, with where a sorted index's find left its entry, so a get reads the held value with no second
    /// descent. The spot travels beside the row and not in it, since scans copy rows by the batch
    pub async fn search_sealed_at(
        &self,
        device: &impl DeviceReads<Backend::File>,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
    ) -> Result<(Option<SealedRow>, LeafAt), StoreError> {
        if let Some(index) = self.sorted_index(read.column) {
            return self.search_sorted(device, volume, read, index).await;
        }
        let found = match self.complete_table(read.column) {
            Some(table) => self.search_complete(device, volume, read, table).await?,
            None => self.search_footers(device, volume, read).await?,
        };
        Ok((found, LeafAt::NONE))
    }

    /// Answer a key from its column's sorted index with no footer read, then the footers from the mark on, where rows have no
    /// entry. A read behind the newest sealed row may need a row the index holds no more, and an entry newer than the read point
    /// or in a segment with no pin can't answer, so those reads ask the footers
    pub async fn search_sorted(
        &self,
        device: &impl DeviceReads<Backend::File>,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
        index: &SortedKeys,
    ) -> Result<(Option<SealedRow>, LeafAt), StoreError> {
        // the drop and clear counts go first: a drop, or a mark that clears during the find, shows, and the read asks the footers
        let drops = index.drops_seen();
        let clears = index.clears_seen();
        let noted = index.find_at(read.key);
        volume.between_path_reads();
        let entry = noted.map(|(entry, _at)| entry);
        let leaf = noted.map_or(LeafAt::NONE, |(_entry, at)| at);
        let is_behind = volume.may_hide_under_sealed(read.read_point);
        // a grave answers absent wherever it sits, so only a value needs its segment
        if is_behind || entry.is_some_and(|entry| entry.place > read.read_point || (!entry.is_grave && !volume.table.is_readable(entry.segment))) {
            self.sorted_footer_asks.fetch_add(1, Ordering::Relaxed);
            return Ok((self.search_footers(device, volume, read).await?, LeafAt::NONE));
        }
        let found = entry.as_ref().map(sealed_of);
        let mark = match index.mark() {
            None if index.drops_seen() == drops && index.clears_seen() == clears => {
                self.sorted_answers.fetch_add(1, Ordering::Relaxed);
                return Ok((found, leaf));
            },
            None => {
                self.sorted_footer_asks.fetch_add(1, Ordering::Relaxed);
                return Ok((self.search_footers(device, volume, read).await?, LeafAt::NONE));
            },
            Some(mark) => mark,
        };
        self.sorted_footer_asks.fetch_add(1, Ordering::Relaxed);
        let Some(directory) = &self.directories[read.column.0 as usize] else {
            return Ok((found, leaf));
        };
        let mut reader = self.footer_reader_for(device);
        let ask = WalkAsk { first: mark, ..WalkAsk::EVERY };
        let marked = self.walk_candidates(device, volume, directory, read, &mut reader, ask).await?;
        // a merge output past the mark can carry a row the index took before its mark. With no entry for its key, a grave or a
        // cover took that entry, so the row doesn't answer. The floor reads after the mark, so a drop since gives 0 here
        let floor = index.add_floor();
        // a clear during the walk can leave a floor from a later mark, which a find from before it doesn't match
        if index.clears_seen() != clears {
            return Ok((self.search_footers(device, volume, read).await?, LeafAt::NONE));
        }
        let marked = marked.filter(|row| found.is_some() || row.row.place >= floor);
        // a held-value read checks the row the spot names, so a footer row newer than the entry reads its record
        Ok((newest_sealed(found, marked), leaf))
    }

    /// Ask each block a key's tag points at and take the highest place, then the footers from the mark on, where rows found
    /// no slot
    pub async fn search_complete(
        &self,
        device: &impl DeviceReads<Backend::File>,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
        table: &CompleteTable,
    ) -> Result<Option<SealedRow>, StoreError> {
        let mut matches = TagMatches::new();
        table.find(read.hash, &mut matches);
        // a superseded row's slot goes, so a read behind the newest sealed row, which may need one, asks the footers. The check
        // comes after the slots, so a slot this read saw go has its sealed row counted
        let is_behind = volume.may_hide_under_sealed(read.read_point);
        // a sticky slot says the footers answer for this tag
        if is_behind || matches.slots().iter().any(CompleteSlot::is_sticky) {
            return self.search_footers(device, volume, read).await;
        }
        // a miss asks no footer, so it takes no reader
        if matches.slots().is_empty() && table.mark().is_none() {
            return Ok(None);
        }
        let mut reader = self.footer_reader_for(device);
        let mut best = None;
        for slot in matches.slots() {
            if !slot.is_stale() {
                self.ask_slot(device, volume, read, slot, &mut reader, &mut best).await?;
            }
        }
        let (Some(mark), Some(directory)) = (table.mark(), &self.directories[read.column.0 as usize]) else {
            return Ok(best);
        };
        let ask = WalkAsk { first: mark, ..WalkAsk::EVERY };
        let marked = self.walk_candidates(device, volume, directory, read, &mut reader, ask).await?;
        Ok(newest_sealed(best, marked))
    }

    /// Ask one slot's row block for a key. A segment that left took its rows to wherever the key's other slots point
    pub async fn ask_slot(
        &self,
        device: &impl DeviceReads<Backend::File>,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
        slot: &CompleteSlot,
        reader: &mut FooterReader,
        best: &mut Option<SealedRow>,
    ) -> Result<(), StoreError> {
        let segment = slot.segment_number();
        let Some(pin) = volume.table.pin(segment) else {
            return Ok(());
        };
        let Some((entry, _replacement)) = volume.table.block_line(segment, u32::from(slot.block)) else {
            return Ok(());
        };
        let caches = FooterCaches {
            resident: &self.filter_arena,
            filters: &self.filter_cache,
            rows: self.complete_cache.as_ref().unwrap_or(&self.row_cache),
        };
        let query = FooterQuery {
            hash: read.hash,
            key: read.key,
            read_point: read.read_point,
        };
        let answer = match reader.search_cached(device, &pin.file, (segment, pin.head.place_base), &entry, &caches, &query).await {
            Ok(answer) => answer,
            Err(source) if is_device_error(&source) => FooterAnswer::Damaged,
            Err(source) => {
                return Err(StoreError::Io {
                    action: "reading a footer",
                    source,
                });
            },
        };
        match answer {
            FooterAnswer::Found(row) if best.is_none_or(|current| current.row.place < row.place) => {
                *best = Some(SealedRow { segment, row, block_offset: entry.block_offset, at: reader.found_at });
                Ok(())
            },
            FooterAnswer::Found(..) | FooterAnswer::Absent => Ok(()),
            FooterAnswer::Damaged => Err(corruption(read)),
        }
    }

    /// Find a key's newest row among finished segments through its slots. A stale slot only saves a block read here, since the row
    /// that made it stale stands higher and the highest place wins. Rows past
    /// the mark have no slot, so the footers answer for those
    pub fn newest_walked_complete(
        &self,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
        table: &CompleteTable,
        skipped: &[SegmentNumber],
        above: Option<WritePlace>,
    ) -> Result<Option<SealedRow>, StoreError> {
        let mut matches = TagMatches::new();
        table.find(read.hash, &mut matches);
        if matches.slots().iter().any(CompleteSlot::is_sticky) {
            return self.newest_walked_footers(volume, read, skipped, above);
        }
        self.job_footer_readers.with(|reader| {
            let mut best = None;
            for slot in matches.slots().iter().filter(|slot| !slot.is_stale() && !skipped.contains(&slot.segment_number())) {
                if volume.table.pin(slot.segment_number()).is_some_and(|pin| pin.is_walked) {
                    in_place(self.ask_slot(&InPlace, volume, read, slot, reader, &mut best))?;
                }
            }
            let (Some(mark), Some(directory)) = (table.mark(), &self.directories[read.column.0 as usize]) else {
                return Ok(best);
            };
            let ask = WalkAsk { first: mark, skipped, is_finished_only: true, above };
            let marked = in_place(self.walk_candidates(&InPlace, volume, directory, read, reader, ask))?;
            Ok(newest_sealed(best, marked))
        })
    }

    /// Free a charged row's slot, so a get reads one block for its key and the table holds a slot a key. A slot that may stand for
    /// other keys of its tag goes only once each of them has a newer row than its row in the block, and any answer short of that keeps it
    pub fn free_superseded_slot(&self, volume: &Volume<Backend>, column: ColumnId, hash: KeyHash, segment: SegmentNumber, block_offset: u32) {
        let (Some(table), Some(block)) = (self.complete_table(column), volume.table.block_at(segment, block_offset)) else {
            return;
        };
        let block = block as u16;
        // the count goes first, so a row that shares the slot after it moves the count and the free keeps a slot it never proved
        let seen = table.shares();
        let Some(is_guarded) = table.slot_guard(hash, segment, block) else {
            return;
        };
        let is_proved = is_guarded && self.is_block_superseded(volume, (table, column), hash, (segment, block));
        table.free_superseded(hash, segment, block, (seen, is_proved));
    }

    /// Check every key of a hash's tag in a block, the hash's own apart, has a newer row than its row there. A block that can't be
    /// read or a sticky slot leaves it unproven, and so does a key whose newest row sits in that block
    pub fn is_block_superseded(&self, volume: &Volume<Backend>, (table, column): (&CompleteTable, ColumnId), hash: KeyHash, (segment, block): (SegmentNumber, u16)) -> bool {
        let tag = tag_of(hash);
        let (mut key, mut other) = (KeyBuffer::new(), KeyBuffer::new());
        // one key at a time, so the block's reader goes back before the key's slots are read with another
        let mut from = 0;
        loop {
            let found = self.job_footer_readers.with(|reader| {
                let (Some(pin), Some((entry, _replacement))) = (volume.table.pin(segment), volume.table.block_line(segment, u32::from(block))) else {
                    return Err(());
                };
                let block_key = BlockKey { segment, offset: entry.block_offset };
                let Ok(Some(loaded)) = in_place(reader.load_block(&InPlace, &pin.file, block_key, &entry, self.complete_cache.as_ref().unwrap_or(&self.row_cache))) else {
                    return Err(());
                };
                let Some(mut walk) = RowBlockWalk::open(loaded, WritePlace(pin.head.place_base.0)) else {
                    return Err(());
                };
                let (mut at, mut last) = (0, None);
                while let Some(row) = walk.next_row(&mut key) {
                    at += 1;
                    let row_hash = hash_key(column, &key);
                    // a key's rows in a block run newest first, so its first row is the one to ask about
                    if row.kind == RowKind::RangeDelete || row_hash == hash || tag_of(row_hash) != tag || last == Some(row_hash) {
                        continue;
                    }
                    last = Some(row_hash);
                    if at > from {
                        other.set(&key).map_err(|_full| ())?;
                        return Ok(Some((at, row.place)));
                    }
                }
                Ok(None)
            });
            let (at, place) = match found {
                Ok(Some(found)) => found,
                Ok(None) => return true,
                Err(()) => return false,
            };
            if !self.has_newer_row(volume, (table, column), &other, place) {
                return false;
            }
            from = at;
        }
    }

    /// Check a key's slots locate a row newer than a place
    pub fn has_newer_row(&self, volume: &Volume<Backend>, (table, column): (&CompleteTable, ColumnId), key: &[u8], place: WritePlace) -> bool {
        let Ok(read) = self.key_read(column, key, WritePlace(u64::MAX), false) else {
            return false;
        };
        let mut matches = TagMatches::new();
        table.find(read.hash, &mut matches);
        if matches.slots().iter().any(CompleteSlot::is_sticky) {
            return false;
        }
        self.job_footer_readers.with(|reader| {
            let mut best = None;
            for slot in matches.slots().iter().filter(|slot| !slot.is_stale()) {
                if in_place(self.ask_slot(&InPlace, volume, &read, slot, reader, &mut best)).is_err() {
                    return false;
                }
            }
            best.is_some_and(|found: SealedRow| found.row.place > place)
        })
    }

    /// Check a slot's segment has left the volume. A seal's own segment enters the table only when it finishes
    pub fn is_slot_gone(&self, volume: &Volume<Backend>, segment: u32) -> bool {
        let number = SegmentNumber(u64::from(segment));
        number.0 != volume.sealing.load(Ordering::Acquire) && number.0 < volume.output_floor() && !volume.table.is_readable(number)
    }

    /// Fill every complete table: from its saved image where one stands, then from the row blocks of every segment the image
    /// doesn't cover. A block that can't be read damages its segment, since the keys in it would otherwise read as absent
    pub fn fill_complete_tables(&self) -> IoResult<()> {
        for (id, table) in self.complete.iter().enumerate() {
            let (Some(table), Some(info)) = (table, self.columns[id]) else {
                continue;
            };
            let column = ColumnId(id as u8);
            let index = info.volume.0 as usize;
            let volume = &self.volumes[index];
            let covered = self.take_image(volume, column, table)?;
            let mut numbers = Vec::new();
            volume.table.for_each_segment(|number, _root, _file| numbers.push(number));
            numbers.sort_unstable();
            for number in numbers.into_iter().filter(|number| covered.binary_search(number).is_err()) {
                if !self.fill_from_segment(volume, column, number)? {
                    // the rows past the unread block have no slot, so the table sends reads of this segment on to the footers
                    table.mark_from(number);
                    self.damage_unread(index, number);
                }
            }
        }
        Ok(())
    }

    /// Pick the threads a sorted fill runs on and the footer readers they take: a writer's workers with the job readers, or the
    /// opening thread alone in a store with none, and a reader's read threads with the caller readers no call holds yet
    pub fn fill_threads(&self) -> (usize, &Pool<FooterReader>) {
        if self.is_read_only {
            return (self.read_tasks.len().max(1), &self.footer_readers);
        }
        (self.sizing.workers.max(1), &self.job_footer_readers)
    }

    /// Fill every sorted index from the row blocks of every segment, in any order and on as many threads as fill_threads gives,
    /// since the newest place wins and a grave stays while nothing is dropped at open. Then take out what each live cover
    /// hides. A block that can't be read damages its segment
    pub fn fill_sorted_indexes(&self) -> IoResult<()> {
        let started = self.io.now();
        let (threads, readers) = self.fill_threads();
        for (id, index) in self.sorted.iter().enumerate() {
            let (Some(index), Some(info)) = (index, self.columns[id]) else {
                continue;
            };
            let column = ColumnId(id as u8);
            let volume_index = info.volume.0 as usize;
            let volume = &self.volumes[volume_index];
            let mut numbers = Vec::new();
            volume.table.for_each_segment(|number, _root, _file| numbers.push(number));
            // each segment's blocks split into a piece for each thread, and the units hand out one segment's pieces in turn, so
            // threads at work at once read different key ranges and take different parts' locks
            let failed = Mutex::new(Vec::new());
            let error = Mutex::new(None);
            self.io.run_units(threads, numbers.len() * threads, &|unit| {
                if hold(&error).is_some() {
                    return;
                }
                let number = numbers[unit / threads];
                match self.fill_sorted_piece(volume, (column, index), number, (unit % threads, threads), readers) {
                    Ok(true) => {},
                    Ok(false) => hold(&failed).push(number),
                    Err(fault) => {
                        hold(&error).get_or_insert(fault);
                    },
                }
            });
            if let Some(fault) = hold(&error).take() {
                return Err(fault);
            }
            let mut failed = mem::take(&mut *hold(&failed));
            failed.sort_unstable();
            failed.dedup();
            for number in failed {
                // the rows past the unread block have no entry, so the index sends reads of this segment on to the footers
                index.mark_from(number);
                self.damage_unread(volume_index, number);
            }
            volume.covers.read().visit(|cover, start, end| {
                if cover.column == column {
                    index.remove_covered(start, end, cover.place);
                }
            });
        }
        self.sorted_fill_ns.store(self.io.now().0.saturating_sub(started.0), Ordering::Relaxed);
        Ok(())
    }

    /// Give one piece of a segment's blocks of a sorted column their entries, a block at a time, and say whether every block read
    /// clean. The blocks go through a job's reader with nothing added to the row cache, since no get or scan of a sorted column
    /// reads them
    pub fn fill_sorted_piece(
        &self,
        volume: &Volume<Backend>,
        (column, index): (ColumnId, &SortedKeys),
        number: SegmentNumber,
        (piece, pieces): (usize, usize),
        readers: &Pool<FooterReader>,
    ) -> IoResult<bool> {
        let span = |first: u32, count: u32| (first + count * piece as u32 / pieces as u32, first + count * (piece as u32 + 1) / pieces as u32);
        self.fill_sorted_span(volume, (column, index), number, span, readers)
    }

    /// Give the span of a segment's blocks of a sorted column that `span` picks from its first block and count their entries, and
    /// say whether every block read clean
    pub fn fill_sorted_span(
        &self,
        volume: &Volume<Backend>,
        (column, index): (ColumnId, &SortedKeys),
        number: SegmentNumber,
        span: impl Fn(u32, u32) -> (u32, u32),
        readers: &Pool<FooterReader>,
    ) -> IoResult<bool> {
        let (Some((first, count)), Some(pin)) = (volume.table.column_blocks(number, column), volume.table.pin(number)) else {
            return Ok(true);
        };
        let (start, end) = span(first, count);
        let caches = FooterCaches {
            resident: &self.filter_arena,
            filters: &self.filter_cache,
            rows: &self.row_cache,
        };
        let place_base = WritePlace(pin.head.place_base.0);
        let mut run = SortedRun::new(index.width());
        readers.with(|reader| {
            for block_index in start..end {
                let Some((entry, _replacement)) = volume.table.block_line(number, block_index) else {
                    return Ok(false);
                };
                match in_place(reader.hold_block(&InPlace, &pin.file, (number, place_base), &entry, &caches)) {
                    Ok(true) => {},
                    Ok(false) => return Ok(false),
                    Err(error) if is_device_error(&error) => return Ok(false),
                    Err(error) => return Err(error),
                }
                self.sorted_fill_bytes.fetch_add(entry.block_length().0, Ordering::Relaxed);
                // a key's versions sort newest first, so its first row in the block is the one that can win
                reader.visit_loaded(&entry, place_base, |key, row| {
                    if row.kind == RowKind::RangeDelete || run.is_last(key) {
                        return;
                    }
                    if run.entries.len() == HOLD_ROWS {
                        index.upsert_many(&run.keys, &run.entries, fill_floors(index), |_row, _upserted| {});
                        run.clear();
                    }
                    run.push(column, key, number, row);
                });
                index.upsert_many(&run.keys, &run.entries, fill_floors(index), |_row, _upserted| {});
                run.clear();
            }
            Ok(true)
        })
    }


    /// Point the sorted entries of a merge output's rows at it, each where the entry is that row. The install calls this once the
    /// output is listed and before the inputs retire, so an entry points at a listed segment at every moment. The blocks go through
    /// the reader with nothing added to the row cache, since no get or scan of a sorted column reads them. A block that can't be
    /// read leaves its entries on the inputs, counted, and a get of those keys asks the footers once the inputs go. Nothing here
    /// fails the install
    pub fn move_sorted_entries(&self, volume: &Volume<Backend>, number: SegmentNumber) {
        for (id, index) in self.sorted.iter().enumerate() {
            let (Some(index), Some(info)) = (index, self.columns[id]) else {
                continue;
            };
            if info.volume != volume.id {
                continue;
            }
            let column = ColumnId(id as u8);
            let (Some((first, count)), Some(pin)) = (volume.table.column_blocks(number, column), volume.table.pin(number)) else {
                continue;
            };
            let caches = FooterCaches {
                resident: &self.filter_arena,
                filters: &self.filter_cache,
                rows: &self.row_cache,
            };
            let place_base = WritePlace(pin.head.place_base.0);
            // a marked index lacks rows, and a refill walks down from the newest segment it saw, so an output's rows go in whole
            // here or a refill past the output's place would miss them
            let is_marked = index.mark().is_some();
            self.job_footer_readers.with(|reader| {
                for block_index in first..first + count {
                    let Some((entry, _replacement)) = volume.table.block_line(number, block_index) else {
                        self.sorted_moves_missed.fetch_add(1, Ordering::Relaxed);
                        continue;
                    };
                    if !matches!(in_place(reader.hold_block(&InPlace, &pin.file, (number, place_base), &entry, &caches)), Ok(true)) {
                        self.sorted_moves_missed.fetch_add(1, Ordering::Relaxed);
                        // rows a marked index lacks stay without an entry, so a refill running now can't clear the mark
                        if is_marked {
                            index.note_missed();
                        }
                        continue;
                    }
                    reader.visit_loaded(&entry, place_base, |key, row| {
                        if row.kind == RowKind::RangeDelete || index.move_entry(key, row.place, number, row.offset) || !is_marked || key.len() != index.width() {
                            return;
                        }
                        let entry = KeyEntry { place: row.place, segment: number, offset: row.offset, length: row.length, is_grave: row.kind == RowKind::Grave };
                        // a row the index took before its mark and whose key has no entry now lost it to a grave or a cover
                        let adds = index.add_floor();
                        index.upsert(key, entry, Floors { adds, offered: adds, ..Floors::at(WritePlace(0)) });
                    });
                }
            });
            if is_marked {
                self.remove_sorted_covers(volume, column, index);
            }
        }
    }

    /// Drop a sorted index whole and stop counting its column, and return the pages freed
    pub fn drop_sorted(&self, index: &SortedKeys) -> u32 {
        let _dropping = hold(&self.sorted_drop_lock);
        index.drop_entries(|| self.stop_counting_full_indexes())
    }

    /// Take out of a sorted index the entries of rows a cover hides, after rows went in from the footers
    pub fn remove_sorted_covers(&self, volume: &Volume<Backend>, column: ColumnId, index: &SortedKeys) {
        volume.covers.read().visit(|cover, start, end| {
            if cover.column == column {
                index.remove_covered(start, end, cover.place);
            }
        });
    }

    /// Count the rows a sorted column has in its volume's sealed segments, by the summaries. A fill gives each key one entry, so
    /// this is the most a refill from segment 0 puts in
    pub fn sorted_disk_rows(&self, column: ColumnId) -> RowCount {
        RowCount(self.disk_rows_by_column()[column.0 as usize])
    }

    /// Count every column's rows in sealed segments, one pass over each volume's summaries
    pub fn disk_rows_by_column(&self) -> [u64; MAX_COLUMNS] {
        let mut rows = [0_u64; MAX_COLUMNS];
        for volume in &self.volumes {
            for_each_column(&hold(&volume.summary), |_segment, facts| {
                let slot = &mut rows[facts.column.0 as usize];
                *slot = slot.saturating_add(facts.row_count.0);
            });
        }
        rows
    }

    /// Find a dropped sorted index of a volume the store has room to bring back, and start a refill from the newest segment down
    pub fn start_sorted_refill(&self, index: usize) -> Option<Refill> {
        for (id, sorted) in self.sorted.iter().enumerate() {
            let (Some(sorted), Some(info)) = (sorted, self.columns[id]) else {
                continue;
            };
            if info.volume.0 as usize != index || !sorted.may_refill() || !sorted.is_refill_due(self.io.now().0) {
                continue;
            }
            let Some(mark) = sorted.mark() else {
                continue;
            };
            let volume = &self.volumes[index];
            let sealing = volume.sealing.load(Ordering::Acquire);
            if (sealing != NO_SEAL && sealing >= mark.0) || volume.output_floor() != NO_SEAL {
                sorted.note_refill_wait();
                continue;
            }
            // the reserve job grows a room a step at a time and a refill takes pages faster, so the refill brings in the pages for
            // every row the index held before it starts. The job let it run only with room for them
            // the drop count goes first: a drop after it moves it, so this refill clears no mark that drop set
            let Some(drops) = sorted.drop_count() else {
                continue;
            };
            let missed = sorted.past_capacity();
            sorted.note_disk_rows(self.sorted_disk_rows(ColumnId(id as u8)));
            let plan = planned_index_bytes(sorted.width(), sorted.refill_rows()).0 as usize;
            if sorted.room().grow_to(plan).is_err() {
                continue;
            }
            let segment = hold(&volume.summary).orders().present().iter().rev().find(|segment| **segment >= mark).copied();
            return Some(Refill { column: ColumnId(id as u8), mark, missed, segment, block: 0, drops, plan });
        }
        None
    }

    /// Read the lowest place an open row of a volume holds, or the next place with none. A grave entry under it has every older row
    /// of its key sealed. The lowest only rises: a segment leaves the open list at its seal's switch, after its rows went in
    pub fn open_floor(&self, volume: &Volume<Backend>) -> WritePlace {
        let claims = hold(&volume.claims);
        let next = WritePlace(self.places.last_given().0.saturating_add(1));
        let open = claims.open.iter().filter(|segment| segment.row_count.0 > 0);
        open.map(|segment| segment.lowest_place).min().unwrap_or(next).min(next)
    }

    /// Find a sorted index of a volume whose graves a purge walk could take out, or whose sparse leaves it could pack, and start
    /// one at its first part
    pub fn start_grave_purge(&self, index: usize) -> Option<GravePurge> {
        let volume = &self.volumes[index];
        for (id, sorted) in self.sorted.iter().enumerate() {
            let (Some(sorted), Some(info)) = (sorted, self.columns[id]) else {
                continue;
            };
            if info.volume.0 as usize != index || !sorted.is_purge_due(|| self.open_floor(volume)) {
                continue;
            }
            let Some(drops) = sorted.drop_count() else {
                continue;
            };
            return Some(GravePurge { column: ColumnId(id as u8), part: 0, from: None, drops, lowest_kept: WritePlace(NO_FLOOR) });
        }
        None
    }

    /// Take one step of a purge walk, and say whether it goes on. A mark or a drop ends the walk with nothing noted. A seal that
    /// marks the index after the floor read here takes an add floor at or above it, so an older row of a grave this step takes out
    /// sits under that floor, where no get, install or refill takes it
    pub fn grave_purge_step(&self, index: usize, purge: &mut GravePurge) -> bool {
        let Some(sorted) = self.sorted_index(purge.column) else {
            return false;
        };
        if sorted.mark().is_some() || sorted.is_dropped() || sorted.drops_seen() != purge.drops {
            return false;
        }
        let floor = self.open_floor(&self.volumes[index]);
        let step = sorted.purge_step(purge.part, purge.from.as_ref(), floor);
        if sorted.mark().is_some() || sorted.drops_seen() != purge.drops {
            return false;
        }
        purge.lowest_kept = purge.lowest_kept.min(step.lowest_kept);
        if step.next.is_some() {
            purge.from = step.next;
            return true;
        }
        purge.part += 1;
        purge.from = None;
        if purge.part < PARTS {
            return true;
        }
        sorted.end_purge(purge.lowest_kept);
        false
    }

    /// Give a few row blocks of a dropped sorted index's refill their entries, and clear the mark once no segment past it is left.
    /// Say whether the refill goes on. Pressure ends it with the mark standing, and a block that can't be read gives the refill up
    pub fn sorted_refill_step(&self, index: usize, refill: &mut Refill) -> IoResult<bool> {
        let volume = &self.volumes[index];
        let Some(sorted) = self.sorted_index(refill.column) else {
            return Ok(false);
        };
        if !sorted.may_refill() {
            return Ok(false);
        }
        let Some(segment) = refill.segment else {
            // the column stays out of the open counts: its walks read every shard head from here on
            let ending = hold(&self.sorted_drop_lock);
            if sorted.end_refill(refill.mark, refill.missed, refill.drops) {
                self.sorted_refills.fetch_add(1, Ordering::Relaxed);
                self.index.start_counting(refill.column);
            }
            drop(ending);
            return Ok(false);
        };
        let mark = refill.mark;
        let next = |segment: SegmentNumber| hold(&volume.summary).orders().below(segment).last().copied().filter(|below| *below >= mark);
        let Some((first, count)) = volume.table.column_blocks(segment, refill.column) else {
            refill.segment = next(segment);
            refill.block = 0;
            return Ok(true);
        };
        let from = first + refill.block;
        let end = (from + REFILL_STEP_BLOCKS).min(first + count);
        // leaves split by random inserts fill less than the plan's share on a bad run, so the room grows as the refill goes, an
        // eighth of the plan at a time once a sixteenth is all that is free, up to a quarter past the plan. The plan is fixed at
        // the start: the rows the refill puts in are already in it. The reserve job takes the refill back if the store goes over
        // its target
        let free = sorted.free_pages() as usize * crate::index::sorted_keys::PAGE_BYTES;
        if let Some(bytes) = refill_growth(refill.plan, sorted.room().committed(), free) {
            let _grown = sorted.room().grow_to(bytes);
        }
        // a block that can't be read, or a fault, ends the refill with the mark standing, and another starts after the back-off
        let filled = self.fill_sorted_span(volume, (refill.column, sorted), segment, |_first, _count| (from, end), &self.job_footer_readers);
        // a merge that retired the segment under the step took its lines with it, and nothing on disk is wrong: the merge gave its
        // output's rows their entries, so the refill goes on to the next segment
        if matches!(filled, Ok(false)) && !volume.table.is_readable(segment) {
            sorted.note_refill_skip();
            refill.segment = next(segment);
            refill.block = 0;
            return Ok(true);
        }
        if !matches!(filled, Ok(true)) {
            sorted.refill_failed(self.io.now().0);
            return filled.map(|_filled| false);
        }
        // a row the refill put in may sit under a cover that sealed before it
        self.remove_sorted_covers(volume, refill.column, sorted);
        if end == first + count {
            refill.segment = next(segment);
            refill.block = 0;
        } else {
            refill.block = end - first;
        }
        Ok(true)
    }

    /// Damage a segment with a row block open or a merge couldn't read. The block's keys have no slot, so they would otherwise read
    /// as absent. The segment stays in the table and its row keeps its facts
    pub fn damage_unread(&self, index: usize, number: SegmentNumber) {
        let volume = &self.volumes[index];
        // a bit can't say which row set it, and the row may sit in what was lost
        volume.dead_bits.spoil_all();
        let counter = self.places.last_given();
        for range in whole_columns(self, index, number, counter) {
            volume.damage.add(&range);
        }
        let mut damaged = hold(&volume.damaged);
        if !damaged.contains(&number) {
            damaged.push(number);
            self.damaged_segments.fetch_add(1, Ordering::AcqRel);
        }
        drop(damaged);
        widen_row(self, index, &mut hold(&volume.summary), number, counter);
    }

    /// Damage the one record a merge or the scrub found failing its check, by its key. A read of that key whose newest row is at or
    /// below the record's place refuses, and every other key of the column reads on. The segment is listed damaged, so a caller
    /// finds it and can rebuild it once the key is put back. A row block nobody can read damages whole columns instead, since its
    /// keys are unknown
    pub fn damage_record(&self, index: usize, number: SegmentNumber, column: ColumnId, key: &[u8], place: WritePlace) {
        let volume = &self.volumes[index];
        // the merge that met it stopped part way, so the bits stop answering as they do for any damage
        volume.dead_bits.spoil_all();
        // the span ends at the next key past this one, so it holds this key alone
        let mut end = key.to_vec();
        end.push(0);
        let range = DamagedRange { column, segment: number, highest_place: place, start: key.to_vec(), end: Some(end) };
        volume.damage.add(&range);
        let mut damaged = hold(&volume.damaged);
        if !damaged.contains(&number) {
            damaged.push(number);
            self.damaged_segments.fetch_add(1, Ordering::AcqRel);
        }
        drop(damaged);
        point_row(self, &mut hold(&volume.summary), number, &range);
    }

    /// Give one segment's rows of a column their slots, and say whether every block read clean
    pub fn fill_from_segment(&self, volume: &Volume<Backend>, column: ColumnId, number: SegmentNumber) -> IoResult<bool> {
        let Some((first, count)) = volume.table.column_blocks(number, column) else {
            return Ok(true);
        };
        let blocks = BlockSpan { segment: number, first, end: first + count };
        self.fill_blocks(volume, column, blocks, &self.footer_readers, &mut Vec::new(), None)
    }

    /// Find a complete column of a volume whose table has a mark and room again, holding fewer slots than a pass that failed
    /// left, and start a refill from the mark
    pub fn start_refill(&self, index: usize, below: u64) -> Option<Refill> {
        for (id, table) in self.complete.iter().enumerate() {
            let (Some(table), Some(info)) = (table, self.columns[id]) else {
                continue;
            };
            let is_due = info.volume.0 as usize == index && table.has_room() && table.used_slots().0 < below;
            let Some(mark) = table.mark().filter(|_mark| is_due) else {
                continue;
            };
            // a seal or a merge output can hold rows past the mark that found no slot before the summary lists it, so a refill now
            // would pass it and clear the mark over them
            let volume = &self.volumes[index];
            let sealing = volume.sealing.load(Ordering::Acquire);
            if (sealing != NO_SEAL && sealing >= mark.0) || volume.output_floor() != NO_SEAL {
                continue;
            }
            // newest first, so a key's newest row past the mark takes its slot ahead of the rows it superseded
            let segment = hold(&self.volumes[index].summary).orders().after(SegmentNumber(mark.0.saturating_sub(1))).last().copied();
            return Some(Refill { column: ColumnId(id as u8), mark, missed: table.past_capacity(), segment, block: 0, drops: 0, plan: 0 });
        }
        None
    }

    /// Give a few row blocks past a refill's mark their slots, and clear the mark once no segment past it is left. Say whether the
    /// refill goes on. A block that can't be read ends it with the mark standing, since its rows have no slot
    pub fn refill_step(&self, index: usize, refill: &mut Refill, (key, check): (&mut FixedList<u8>, &mut FooterReader)) -> IoResult<bool> {
        let volume = &self.volumes[index];
        let Some(table) = self.complete_table(refill.column) else {
            return Ok(false);
        };
        let Some(segment) = refill.segment else {
            table.clear_mark(refill.mark, refill.missed);
            return Ok(false);
        };
        let mark = refill.mark;
        let next = |segment: SegmentNumber| hold(&volume.summary).orders().below(segment).last().copied().filter(|below| *below >= mark);
        let Some((first, count)) = volume.table.column_blocks(segment, refill.column) else {
            refill.segment = next(segment);
            refill.block = 0;
            return Ok(true);
        };
        let from = first + refill.block;
        let end = (from + REFILL_STEP_BLOCKS).min(first + count);
        let blocks = BlockSpan { segment, first: from, end };
        if !self.fill_blocks(volume, refill.column, blocks, &self.job_footer_readers, key, Some(check))? {
            return Ok(false);
        }
        if end == first + count {
            refill.segment = next(segment);
            refill.block = 0;
        } else {
            refill.block = end - first;
        }
        Ok(true)
    }

    /// Find a key's slotted row at or above a place, reading its slots' blocks so a tag collision never counts
    pub fn slotted_row(&self, volume: &Volume<Backend>, (table, column): (&CompleteTable, ColumnId), (key, place): (&[u8], WritePlace), reader: &mut FooterReader) -> Option<SealedRow> {
        let Ok(read) = self.key_read(column, key, WritePlace(u64::MAX), false) else {
            return None;
        };
        let mut matches = TagMatches::new();
        table.find(read.hash, &mut matches);
        let mut best = None;
        for slot in matches.slots() {
            // a block that can't be read says nothing, and the row takes a slot of its own
            if !slot.is_stale() && !slot.is_sticky() && in_place(self.ask_slot(&InPlace, volume, &read, slot, reader, &mut best)).is_err() {
                return None;
            }
        }
        best.filter(|found| found.row.place >= place)
    }

    /// Give a span of a segment's row blocks of a column their slots, and say whether every block read clean
    pub fn fill_blocks(
        &self,
        volume: &Volume<Backend>,
        column: ColumnId,
        blocks: BlockSpan,
        readers: &Pool<FooterReader>,
        key: &mut impl ListOut<u8>,
        mut newer: Option<&mut FooterReader>,
    ) -> IoResult<bool> {
        let number = blocks.segment;
        let (Some(table), Some(pin)) = (self.complete_table(column), volume.table.pin(number)) else {
            return Ok(true);
        };
        readers.with(|reader| {
            for index in blocks.first..blocks.end {
                let Some((entry, _replacement)) = volume.table.block_line(number, index) else {
                    return Ok(false);
                };
                let block_key = BlockKey { segment: number, offset: entry.block_offset };
                let block = match in_place(reader.load_block(&InPlace, &pin.file, block_key, &entry, self.complete_cache.as_ref().unwrap_or(&self.row_cache))) {
                    Ok(Some(block)) => block,
                    Ok(None) => return Ok(false),
                    Err(error) if is_device_error(&error) => return Ok(false),
                    Err(error) => return Err(error),
                };
                let Some(mut walk) = RowBlockWalk::open(block, WritePlace(pin.head.place_base.0)) else {
                    return Ok(false);
                };
                let mut last = None;
                while let Some(row) = walk.next_row(key) {
                    if row.kind != RowKind::RangeDelete {
                        let hash = hash_key(column, &key[..]);
                        if last != Some(hash) {
                            last = Some(hash);
                            // a refill gives no slot to a row a slotted row stands at or above, so a superseded row stays out
                            if let Some(check) = newer.as_deref_mut()
                                && let Some(found) = self.slotted_row(volume, (table, column), (&key[..], row.place), check)
                            {
                                // a slot another key of the tag holds in this block stands for this row, and the insert says so
                                if found.segment == number && volume.table.block_at(number, found.block_offset) == Some(index) {
                                    table.insert(hash, number, index as u16, |segment| self.is_slot_gone(volume, segment));
                                }
                                continue;
                            }
                            table.insert(hash, number, index as u16, |segment| self.is_slot_gone(volume, segment));
                        }
                    }
                }
            }
            Ok(true)
        })
    }
}

/// Pick the row with the higher place
pub fn newest_sealed(left: Option<SealedRow>, right: Option<SealedRow>) -> Option<SealedRow> {
    match (left, right) {
        (Some(left), Some(right)) if right.row.place > left.row.place => Some(right),
        (Some(left), _right) => Some(left),
        (None, right) => right,
    }
}

/// Build the sealed row an index entry stands for. Its block is unknown, so a reader of it reads the record by place
pub fn sealed_of(entry: &KeyEntry) -> SealedRow {
    SealedRow {
        segment: entry.segment,
        row: FooterRow {
            place: entry.place,
            offset: entry.offset,
            length: entry.length,
            kind: if entry.is_grave { RowKind::Grave } else { RowKind::Value },
        },
        block_offset: 0,
        at: RowAt::UNKNOWN,
    }
}

/// A key read out of a row block, held on the stack, so a walk's free allocates nothing
pub struct KeyBuffer {
    bytes: [u8; MAX_KEY_BYTES as usize],
    length: usize,
}

impl KeyBuffer {
    /// Build an empty buffer
    pub const fn new() -> Self {
        Self { bytes: [0; MAX_KEY_BYTES as usize], length: 0 }
    }

    /// Hold a copy of a key
    pub fn set(&mut self, key: &[u8]) -> Result<(), ListFull> {
        ListOut::clear(self);
        ListOut::extend_from_slice(self, key)
    }
}

impl Default for KeyBuffer {
    fn default() -> Self {
        Self::new()
    }
}

impl Deref for KeyBuffer {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        &self.bytes[..self.length]
    }
}

impl DerefMut for KeyBuffer {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut self.bytes[..self.length]
    }
}

impl ListOut<u8> for KeyBuffer {
    fn clear(&mut self) {
        self.length = 0;
    }

    fn truncate(&mut self, length: usize) {
        self.length = self.length.min(length);
    }

    fn push(&mut self, item: u8) -> Result<(), ListFull> {
        let Some(slot) = self.bytes.get_mut(self.length) else {
            return Err(full());
        };
        *slot = item;
        self.length += 1;
        Ok(())
    }

    fn extend_from_slice(&mut self, items: &[u8]) -> Result<(), ListFull> {
        let end = self.length + items.len();
        let Some(room) = self.bytes.get_mut(self.length..end) else {
            return Err(full());
        };
        room.copy_from_slice(items);
        self.length = end;
        Ok(())
    }

    fn push_if_room(&mut self, item: u8) -> bool {
        self.push(item).is_ok()
    }
}

/// Read the floors a fill or a refill upserts under: nothing drops or purges, and while a mark stands a row its index took before
/// the mark, whose key has no entry now, stays without one. A row past room sits at or above that floor
fn fill_floors(index: &SortedKeys) -> Floors {
    let adds = index.add_floor();
    Floors { adds, offered: adds, ..Floors::at(WritePlace(0)) }
}
