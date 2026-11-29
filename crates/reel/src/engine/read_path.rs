//! Gets: the write index, then the spot cache, then the footers, newest by place

use std::cmp::Reverse;
use std::io::{Error, ErrorKind};
use std::sync::atomic::Ordering;

use reel_core::column_id::ColumnId;
use reel_core::reads::ValueWindow;
use reel_core::store_error::StoreError;
use reel_core::value_list::{ReadBuffers, ValueList};
use reel_core::units::{ByteCount, FileOffset, WritePlace};

use crate::engine::column_info::ColumnInfo;
use crate::engine::cue::JobCounts;
use crate::engine::engine_state::{EngineState, SlotPin};
use crate::engine::open_segment::MOST_WINDOW_RECORD_BYTES; use crate::engine::scan_state::{BATCH_BYTES, BATCH_KEYS, BatchRow, MOST_BATCH_RECORD};
use crate::engine::volume::Volume;
use crate::index::entry_slab::MOST_INLINE_VALUE;
use crate::index::key_hash::{KeyHash, hash_key};
use crate::index::record_cache::{CacheLookup, MOST_CACHED_BYTES};
use crate::index::sorted_keys::{LeafAt, SortedKeys};
use crate::index::spot_index::SpotLocation;
use crate::index::write_row::{WriteLookup, WriteRow};
use crate::io::{DeviceReads, InPlace, Io, ReadOn, in_place};
use crate::pool::PoolLease;
use crate::io::device_error::is_device_error;
use crate::io::ring::RingWait;
use crate::record::record_check::RecordIdentity;
use crate::record::codec::Codec;
use crate::index::value_pages::MOST_HELD_VALUE;
use crate::record::record_head::SMALL_HEAD_BYTES;
use crate::record::record_reader::{RecordLocation, RecordRead, RecordReader, checks_split, form_of};
use crate::row_kind::RowKind;
use crate::segment::column_directory::ColumnDirectory;
use crate::segment::footer_reader::{FooterAnswer, FooterCaches, FooterQuery, FooterReader, RowAt, WindowRead};
use crate::segment::row_block::FooterRow;
use crate::segment::key_cursor::{CursorAnswer, KeyCursor};
use crate::segment::segment_table::{BlockWindow, SegmentPin, WINDOW_BLOCKS};
use crate::segment::segment_tail::SegmentNumber;

/// Tries a read makes before it takes a pin, and tries it makes for the pin
pub const MOST_READ_TRIES: u32 = 64;

/// A row in a sealed segment
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SealedRow {
    pub segment: SegmentNumber,
    pub row: FooterRow,
    pub block_offset: u32,
    pub at: RowAt,
}

/// Where a key's newest row sits
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Located {
    /// The key has no row
    Absent,
    /// The row is in an open segment
    Open(WriteRow),
    /// The row is in a sealed segment
    Sealed(SealedRow),
}

/// Where a batched read found a key's newest row: the spot cache's guess, which its record check confirms, or the row itself
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyPlace {
    Spot(SealedRow),
    /// The newest row, with where a sorted index's find left a sealed one's entry
    Row(Located, LeafAt),
}

/// How a batched read answers one key once it has located it
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum KeyPlan {
    /// The key has no value at the point
    Missing,
    /// The key's newest row could be in a damaged segment
    Corrupt,
    /// The key takes its own read
    Own,
    /// The spot cache's record, which the batch reads
    Spot(SealedRow, CacheLookup),
    /// A sealed record, which the batch reads unless the record cache holds it or it is too wide
    Sealed(SealedRow, CacheLookup),
    /// An open record, which the batch takes from its slot's window or reads with the rest
    Open(WriteRow),
    /// The value the key's open row keeps, copied into the batch's buffer at this span
    Kept((usize, usize)),
}

/// What a read does with a record once it has found it
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum RecordWant {
    /// All of the value
    Whole,
    /// A window of the value
    Window(ValueWindow),
}

/// How far a read trusts the bytes it reads to be the record its row names
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Trust {
    /// Check every sum
    Check,
    /// Skip the payload's sums while these counts, taken before the read point, still hold once the bytes are in
    While(JobCounts),
    /// Skip the payload's sums: nothing can have changed the bytes under the pin the read holds
    Whole,
}

impl Trust {
    /// Trust a read's counts when it took them
    pub fn of(counts: Option<JobCounts>) -> Self {
        counts.map_or(Self::Check, Self::While)
    }
}

/// One key being read
#[derive(Clone, Copy, Debug)]
pub struct KeyRead<'key> {
    pub column: ColumnId,
    pub info: ColumnInfo,
    pub key: &'key [u8],
    pub hash: KeyHash,
    pub read_point: WritePlace,
    pub cover: Option<WritePlace>,
    pub is_cue: bool,
    /// The job counts taken before the read point, when a sealed record's read may skip its check while they hold
    pub trust: Option<JobCounts>,
}

/// A key being read at the newest point, with the counts its answer has to outlive
#[derive(Clone, Copy, Debug)]
pub struct LatestRead<'key> {
    pub read: KeyRead<'key>,
    pub counts: JobCounts,
    pub handovers: u64,
}

/// Which listed segments a directory walk asks for a key
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WalkAsk<'list> {
    pub first: SegmentNumber,
    pub skipped: &'list [SegmentNumber],
    pub is_finished_only: bool,
    /// Only a row above this place matters to the caller, so the walk stops at the first segment with nothing above it
    pub above: Option<WritePlace>,
}

impl WalkAsk<'_> {
    /// Ask every segment listed
    pub const EVERY: Self = Self {
        first: SegmentNumber(0),
        skipped: &[],
        is_finished_only: false,
        above: None,
    };
}

/// A read's pin on its point, which goes back however the read ends, a dropped read included
pub struct HeldPin<'state, Backend: Io> {
    pub state: &'state EngineState<Backend>,
    pub slot: usize,
    pub counts: JobCounts,
}

impl<Backend: Io> Drop for HeldPin<'_, Backend> {
    fn drop(&mut self) {
        self.state.unpin(self.slot, self.counts);
    }
}

/// Many keys being read at one point
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct ManyRead {
    pub point: WritePlace,
    pub counts: JobCounts,
    pub handovers: u64,
    pub pin: Option<usize>,
}

/// Where a read of keys stands: its read point, and the handovers it counted when it took that point
#[derive(Clone, Copy, Debug)]
pub struct ReadAt {
    pub point: WritePlace,
    pub handovers: u64,
    /// The job counts taken before the point, when the keys' long sealed values may read under them as a single get does
    pub trust: Option<JobCounts>,
}

impl Located {
    /// Read the row's place, if there is a row
    pub fn place(&self) -> Option<WritePlace> {
        match self {
            Located::Absent => None,
            Located::Open(row) => Some(row.place),
            Located::Sealed(sealed) => Some(sealed.row.place),
        }
    }

    /// Read the bytes the row's record takes on disk
    pub fn length(&self) -> ByteCount {
        match self {
            Located::Absent => ByteCount(0),
            Located::Open(row) => row.length,
            Located::Sealed(sealed) => sealed.row.length,
        }
    }

    /// Check whether the key's newest row says it has a value
    pub fn has_value(&self) -> bool {
        match self {
            Located::Absent => false,
            Located::Open(row) => row.kind == RowKind::Value,
            Located::Sealed(sealed) => sealed.row.kind == RowKind::Value,
        }
    }
}

impl<Backend: Io> EngineState<Backend> {
    /// Lease a record reader. One from the blocking pool could wait behind a read that waits on this runtime thread
    pub fn record_reader_for(&self, device: &impl DeviceReads<Backend::File>) -> PoolLease<'_, RecordReader> {
        if device.holds_across_waits() { self.ring_record_readers.lease() } else { self.record_readers.lease() }
    }

    /// Lease a footer reader, as a record reader
    pub fn footer_reader_for(&self, device: &impl DeviceReads<Backend::File>) -> PoolLease<'_, FooterReader> {
        if device.holds_across_waits() { self.ring_footer_readers.lease() } else { self.footer_readers.lease() }
    }

    /// Read through the ring on this thread when the store has one, and in place when it doesn't
    pub fn blocking_reads(&self) -> RingWait<'_, Backend::Ring> {
        RingWait(self.ring.as_ref())
    }

    /// Fill a buffer with a key's newest value, and say whether it has one
    pub fn get_latest(
        &self,
        column: ColumnId,
        key: &[u8],
        want: RecordWant,
        buf: &mut Vec<u8>,
    ) -> Result<bool, StoreError> {
        // a store with a ring reads what the kernel doesn't hold through it, on this thread with no wake
        in_place(self.get_latest_on(&self.blocking_reads(), column, key, want, buf))
    }

    /// Answer a get through a device's read path, starting over when a job crosses it
    pub async fn get_latest_on(
        &self,
        device: &impl DeviceReads<Backend::File>,
        column: ColumnId,
        key: &[u8],
        want: RecordWant,
        buf: &mut Vec<u8>,
    ) -> Result<bool, StoreError> {
        for _try in 0..MOST_READ_TRIES {
            let latest = self.latest_read(column, key)?;
            let answer = self.get_at(device, &latest.read, latest.handovers, want, buf).await;
            let is_bad = matches!(answer, Err(StoreError::Corruption { .. }));
            if self.has_outlived(latest.counts, is_bad) {
                return answer;
            }
        }
        let (read, handovers, _held) = self.pinned_read(column, key)?;
        self.get_at(device, &read, handovers, want, buf).await
    }

    /// Pin a key's read, once starting over has failed, so no job can cross this try. A free needs its replacement at or
    /// below the newest point, and a replacement at or below this fresh point would be the row found here, so the row found
    /// has its replacement above the pin, and the pin stands inside that record's window. A full table has no pin to give,
    /// so the read gives up and the count shows it
    pub fn pinned_read<'key>(&self, column: ColumnId, key: &'key [u8]) -> Result<(KeyRead<'key>, u64, HeldPin<'_, Backend>), StoreError> {
        let info = self.column(column)?;
        let volume = &self.volumes[info.volume.0 as usize];
        let many = (0..MOST_READ_TRIES).find_map(|_try| self.many_read(volume));
        let Some((many, Some(slot))) = many.map(|many| (many, many.pin)) else {
            return self.refuse_read();
        };
        let held = HeldPin { state: self, slot, counts: many.counts };
        let read = self.key_read(column, key, many.point, true)?;
        Ok((read, many.handovers, held))
    }

    /// Give up on a read and count it
    pub fn refuse_read<Answer>(&self) -> Result<Answer, StoreError> {
        self.cues.note_refused_read();
        Err(moving_segments())
    }

    /// Give a pin back. A job that stood aside for it moved a count, and nothing else would look again
    pub fn unpin(&self, slot: usize, counts: JobCounts) {
        self.cues.release(slot);
        if self.cues.counts() != counts {
            self.ask_compaction();
        }
    }

    /// Check a job left a read's answer standing. A reclaim can hide a row from any read, and a free can only fail a record
    /// check, so a read that succeeded never starts over for one
    pub fn has_outlived(&self, counts: JobCounts, is_bad: bool) -> bool {
        let now = self.cues.counts();
        now.reclaims == counts.reclaims && (!is_bad || now.frees == counts.frees)
    }

    /// Take the newest point for a key. The counts come first. A job counted before them has its replacements under
    /// the point, and a seal's walk only starts past its rows' places, so the point can't be below a row a walk under
    /// this count gave out
    pub fn latest_read<'key>(&self, column: ColumnId, key: &'key [u8]) -> Result<LatestRead<'key>, StoreError> {
        let info = self.column(column)?;
        let counts = self.cues.counts();
        let handovers = self.volumes[info.volume.0 as usize].handover_count();
        let mut read = self.key_read_now(column, key)?;
        // a reader follows a writer whose frees its counts can't see
        read.trust = (!self.is_read_only).then_some(counts);
        Ok(LatestRead { read, counts, handovers })
    }

    /// Answer every key at one read point, so a batch from one write_batch is seen whole or not at all
    pub fn get_many_now(&self, column: ColumnId, keys: &[&[u8]], values: &mut ValueList) -> Result<(), StoreError> {
        in_place(self.get_many_on(&self.blocking_reads(), column, keys, values))
    }

    /// Answer every key at one read point through a device's read path
    pub async fn get_many_on(
        &self,
        device: &impl DeviceReads<Backend::File>,
        column: ColumnId,
        keys: &[&[u8]],
        values: &mut ValueList,
    ) -> Result<(), StoreError> {
        let info = self.column(column)?;
        let volume = &self.volumes[info.volume.0 as usize];
        let mut buffers = values.take_buffers();
        let mut outcome = None;
        for _try in 0..MOST_READ_TRIES {
            let Some(many) = self.many_read(volume) else {
                continue;
            };
            if let Some(answer) = self.answer_many(device, &many, column, keys, values, &mut buffers).await {
                outcome = Some(answer);
                break;
            }
        }
        values.put_buffers(buffers);
        outcome.unwrap_or_else(|| self.refuse_read())
    }

    /// Take a point for many keys and pin it as a cue does, so no job reaches below it. A job that got in first costs
    /// the try, and a full table leaves the read unpinned to start over if one crosses it
    pub fn many_read(&self, volume: &Volume<Backend>) -> Option<ManyRead> {
        let counts = self.cues.counts();
        let handovers = volume.handover_count();
        let point = self.read_point(volume);
        self.pin_many(volume, point, counts, handovers)
    }

    /// Pin a point read after these counts, unless a job moved one first
    pub fn pin_many(&self, volume: &Volume<Backend>, point: WritePlace, counts: JobCounts, handovers: u64) -> Option<ManyRead> {
        let pin = self.cues.take(volume.id.0 as usize, point);
        if pin.is_some_and(|slot| !self.pin_holds(slot, counts)) {
            return None;
        }
        Some(ManyRead { point, counts, handovers, pin })
    }

    /// Answer keys at their point and give the pin back, or return nothing when a job crossed an unpinned read
    pub async fn answer_many(
        &self,
        device: &impl DeviceReads<Backend::File>,
        many: &ManyRead,
        column: ColumnId,
        keys: &[&[u8]],
        values: &mut ValueList,
        buffers: &mut ReadBuffers,
    ) -> Option<Result<(), StoreError>> {
        values.clear();
        let held = many.pin.map(|slot| HeldPin { state: self, slot, counts: many.counts });
        let answer = self.read_keys(device, column, keys, ReadAt { point: many.point, handovers: many.handovers, trust: (!self.is_read_only).then_some(many.counts) }, values, buffers).await;
        if held.is_none() {
            return self.has_outlived(many.counts, values.has_corrupt()).then_some(answer);
        }
        drop(held);
        Some(answer)
    }

    /// Answer keys in order at a read point, with a bad record as that key's answer. Keys go a batch at a time: the batch
    /// locates every key, then reads its small sealed records together
    pub async fn read_keys(
        &self,
        device: &impl DeviceReads<Backend::File>,
        column: ColumnId,
        keys: &[&[u8]],
        at: ReadAt,
        values: &mut ValueList,
        buffers: &mut ReadBuffers,
    ) -> Result<(), StoreError> {
        let ReadBuffers { value, records } = buffers;
        if let [key] = keys {
            // a value read below the newest must stay out of the spot cache, as a cue's does, and reads under the counts as a single get
            let mut read = self.key_read(column, key, at.point, true)?;
            read.trust = at.trust;
            return self.read_key(device, &read, at.handovers, values, value).await;
        }
        for batch in keys.chunks(BATCH_KEYS) {
            records.clear();
            records.reserve_exact(BATCH_BYTES);
            self.read_key_batch(device, column, batch, at, values, value, records).await?;
        }
        Ok(())
    }

    /// Copy the value a key's newest open row keeps onto the end of the batch's buffer, when the row is visible at the read point,
    /// nothing sealed is newer and no cover hides it, and say where it went. Otherwise hand back the write index's answer, so
    /// locating the key takes no second lookup
    pub fn kept_value(&self, volume: &Volume<Backend>, read: &KeyRead<'_>, records: &mut Vec<u8>) -> Result<(usize, usize), WriteLookup> {
        let at = records.len();
        if at + MOST_INLINE_VALUE > records.capacity() {
            return Err(self.index.lookup(read.column, read.key, read.read_point, volume.view()));
        }
        let (found, is_kept) = self.index.lookup_value(read.column, read.key, read.read_point, volume.view(), records);
        let is_answer = is_kept
            && !found.should_ask_footers
            && found.row.is_some_and(|row| row.kind == RowKind::Value && read.cover.is_none_or(|cover| cover <= row.place));
        if !is_answer {
            records.truncate(at);
            return Err(found);
        }
        self.kept_values.fetch_add(1, Ordering::Relaxed);
        Ok((at, records.len() - at))
    }

    /// Copy a located sealed key's value onto the end of the batch's buffer from its leaf, or from the record cache on a column
    /// with no leaf values, and say where it went. Otherwise say what the cache said, and the batch reads the record
    pub fn plan_sealed(
        &self,
        read: &KeyRead<'_>,
        (sealed, leaf): (&SealedRow, LeafAt),
        holder: Option<&SortedKeys>,
        records: &mut Vec<u8>,
        scratch: &mut Vec<u8>,
    ) -> Result<(usize, usize), CacheLookup> {
        let at = records.len();
        if let Some(index) = holder {
            let row = (sealed.row.place, sealed.segment, sealed.row.offset);
            if is_holdable(sealed) && at + MOST_HELD_VALUE <= records.capacity() && index.held_value_at(leaf, read.key, row, records) {
                return Ok((at, records.len() - at));
            }
            records.truncate(at);
            return Err(CacheLookup::Miss { is_admitted: false });
        }
        // while the volume has damage marked the cache could hold bytes the scrub found bad, so the batch reads the record
        if !self.volumes[read.info.volume.0 as usize].damage.is_empty() {
            return Err(CacheLookup::Miss { is_admitted: false });
        }
        // a buffer with room for any cached value takes it straight from the cache, with no stop in the scratch
        if at + MOST_CACHED_BYTES <= records.capacity() {
            return match self.record_cache.get_onto(sealed.segment, sealed.row.offset, read.key, records) {
                CacheLookup::Hit => Ok((at, records.len() - at)),
                lookup => Err(lookup),
            };
        }
        let lookup = self.record_cache.get(sealed.segment, sealed.row.offset, read.key, scratch);
        if lookup == CacheLookup::Hit && at + scratch.len() <= records.capacity() {
            records.extend_from_slice(scratch);
            return Ok((at, scratch.len()));
        }
        Err(lookup)
    }

    /// Answer one key by its own read
    pub async fn read_key(
        &self,
        device: &impl DeviceReads<Backend::File>,
        read: &KeyRead<'_>,
        handovers: u64,
        values: &mut ValueList,
        scratch: &mut Vec<u8>,
    ) -> Result<(), StoreError> {
        match self.get_at(device, read, handovers, RecordWant::Whole, scratch).await {
            Ok(true) => values.push_filled(scratch),
            Ok(false) => values.push_missing(),
            Err(StoreError::Corruption { .. }) => values.push_corrupt(),
            Err(error) => return Err(error),
        }
        Ok(())
    }

    /// Answer up to a batch of keys: locate each, read the small sealed records together, then open them in key order. A key
    /// the batch can't settle takes its own read
    #[allow(clippy::too_many_arguments, reason = "a batch of keys, its read point, and the buffers it fills")]
    pub async fn read_key_batch(
        &self,
        device: &impl DeviceReads<Backend::File>,
        column: ColumnId,
        keys: &[&[u8]],
        at: ReadAt,
        values: &mut ValueList,
        scratch: &mut Vec<u8>,
        records: &mut Vec<u8>,
    ) -> Result<(), StoreError> {
        let volume = &self.volumes[self.column(column)?.volume.0 as usize];
        let mut plans = [KeyPlan::Own; BATCH_KEYS];
        let mut rows = [None; BATCH_KEYS];
        let mut spans = [None; BATCH_KEYS];
        let mut reads = [None; BATCH_KEYS];
        // a sorted column's leaves keep the values a read checked, as a single get answers from them, unless damage is marked
        let holder = self.sorted_index(column).filter(|index| index.values.page_count() > 0 && volume.damage.is_empty());
        for (((key, plan), (row, span)), kept_read) in keys.iter().zip(&mut plans).zip(rows.iter_mut().zip(&mut spans)).zip(&mut reads) {
            let read = self.key_read(column, key, at.point, true)?;
            *kept_read = Some(read);
            // a short value its open row keeps goes into the batch's buffer as the key is located, and needs no read
            match self.check_damage(volume, &read, read.cover) {
                Ok(()) => {},
                Err(StoreError::Corruption { .. }) => {
                    *plan = KeyPlan::Corrupt;
                    continue;
                },
                Err(error) => return Err(error),
            }
            let found = match self.kept_value(volume, &read, records) {
                Ok(kept) => {
                    *plan = KeyPlan::Kept(kept);
                    continue;
                },
                Err(found) => found,
            };
            *plan = match self.locate_found(device, volume, &read, found).await {
                // a held or cached value needs no read: it goes into the batch's buffer here, and the answer loop takes it from there
                Ok(KeyPlace::Spot(sealed)) => match self.plan_sealed(&read, (&sealed, LeafAt::NONE), holder, records, scratch) {
                    Ok(kept) => KeyPlan::Kept(kept),
                    Err(lookup) => {
                        *row = Some(BatchRow::sealed(&sealed));
                        KeyPlan::Spot(sealed, lookup)
                    },
                },
                Ok(KeyPlace::Row(Located::Sealed(sealed), leaf)) => {
                    if sealed.row.kind != RowKind::Value || read.cover.is_some_and(|cover| cover > sealed.row.place) {
                        KeyPlan::Missing
                    } else {
                        match self.plan_sealed(&read, (&sealed, leaf), holder, records, scratch) {
                            Ok(kept) => KeyPlan::Kept(kept),
                            Err(lookup) => {
                                *row = Some(BatchRow::sealed(&sealed));
                                KeyPlan::Sealed(sealed, lookup)
                            },
                        }
                    }
                },
                Ok(KeyPlace::Row(Located::Absent, _leaf)) => KeyPlan::Missing,
                // an open value no cover hides reads with the batch, from its slot's window when the window holds it
                Ok(KeyPlace::Row(Located::Open(open), _leaf)) if open.kind == RowKind::Value && read.cover.is_none_or(|cover| cover <= open.place) => {
                    *span = self.window_record(&open, records);
                    if span.is_none() {
                        *row = Some(BatchRow::open(&open));
                    }
                    KeyPlan::Open(open)
                },
                Ok(KeyPlace::Row(Located::Open(_row), _leaf)) => KeyPlan::Own,
                Err(StoreError::Corruption { .. }) => KeyPlan::Corrupt,
                Err(error) => return Err(error),
            };
        }
        let mut words = [0; BATCH_KEYS];
        self.read_records(device, volume, &rows[..keys.len()], records, (&mut spans, &mut []), &mut words).await;

        let mut batched = 0;
        for ((plan, span), kept_read) in plans.into_iter().zip(spans).zip(reads).take(keys.len()) {
            let Some(read) = kept_read else {
                continue;
            };
            let (sealed, lookup) = match plan {
                KeyPlan::Missing => {
                    values.push_missing();
                    continue;
                },
                KeyPlan::Corrupt => {
                    values.push_corrupt();
                    continue;
                },
                KeyPlan::Own => {
                    self.read_key(device, &read, at.handovers, values, scratch).await?;
                    continue;
                },
                KeyPlan::Kept((start, length)) => {
                    values.push_found(&records[start..start + length]);
                    batched += 1;
                    continue;
                },
                KeyPlan::Open(open) => {
                    // a record that fails its check may be from a slot that moved on, and the key's own read settles it
                    if let Some((start, length)) = span
                        && self.open_batched(device, (read.column, read.key), (open.place, false), &records[start..start + length], scratch)
                    {
                        values.push_filled(scratch);
                        batched += 1;
                    } else {
                        self.read_key(device, &read, at.handovers, values, scratch).await?;
                    }
                    continue;
                },
                KeyPlan::Spot(sealed, lookup) | KeyPlan::Sealed(sealed, lookup) => (sealed, lookup),
            };
            if let Some((start, length)) = span
                && self.open_batched(device, (read.column, read.key), (sealed.row.place, false), &records[start..start + length], scratch)
            {
                // a sorted column's leaf keeps the value as a single get's read does, and any other column's goes to the cache
                match holder {
                    Some(index) if is_holdable(&sealed) => {
                        index.hold_value(read.key, (sealed.row.place, sealed.segment, sealed.row.offset), scratch);
                    },
                    _ if lookup == (CacheLookup::Miss { is_admitted: true }) => {
                        self.record_cache.admit(sealed.segment, sealed.row.offset, read.key, scratch);
                    },
                    _ => {},
                }
                values.push_filled(scratch);
                batched += 1;
                continue;
            }
            if span.is_some() && matches!(plan, KeyPlan::Spot(..)) {
                self.spot.failed_checks.note();
            }
            // a wide sealed record reads on its own. A spot's record that fails its check may have moved, and so may a
            // batched one, and the key's own read settles both. A record too long for the batch reads under the batch's counts as a
            // single get does, on a column whose leaves hold values and a volume with no damage marked, and lands in a buffer
            // the list keeps with no copy
            if span.is_none() && matches!(plan, KeyPlan::Sealed(..)) {
                let mut own = read;
                let is_long = sealed.row.length.0 as usize > MOST_BATCH_RECORD;
                let is_passing = self.sorted_index(column).is_some_and(|index| index.values.page_count() > 0) && volume.damage.is_empty();
                if is_long && is_passing {
                    own.trust = at.trust;
                }
                match self.read_sealed(device, volume, &own, (&sealed, LeafAt::NONE), RecordWant::Whole, scratch).await {
                    Ok(true) => {
                        values.push_filled(scratch);
                        continue;
                    },
                    Ok(false) => {},
                    Err(StoreError::Corruption { .. }) => {
                        values.push_corrupt();
                        continue;
                    },
                    Err(error) => return Err(error),
                }
            }
            self.read_key(device, &read, at.handovers, values, scratch).await?;
        }
        self.batched_gets.fetch_add(batched, Ordering::Relaxed);
        Ok(())
    }

    /// Find where a key's newest row sits at its read point, with no value read. The spot cache answers first when its row
    /// is the newest the index knows of, as it does for a get
    pub async fn locate(&self, device: &impl DeviceReads<Backend::File>, volume: &Volume<Backend>, read: &KeyRead<'_>) -> Result<KeyPlace, StoreError> {
        self.check_damage(volume, read, read.cover)?;
        let found = self.index.lookup(read.column, read.key, read.read_point, volume.view());
        self.locate_found(device, volume, read, found).await
    }

    /// Finish locating a key from the write index's answer for it, which a caller that checked damage and looked already holds
    pub async fn locate_found(
        &self,
        device: &impl DeviceReads<Backend::File>,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
        found: WriteLookup,
    ) -> Result<KeyPlace, StoreError> {
        if let Some(row) = found.row
            && !found.should_ask_footers
        {
            return Ok(KeyPlace::Row(Located::Open(row), LeafAt::NONE));
        }
        let newest_below = found.row.map(|row| row.place).max(read.cover);
        if self.uses_spot(read.column)
            && let Some(spot) = self.newest_spot(read, newest_below)
        {
            let row = FooterRow { place: spot.place, offset: spot.offset, length: spot.length, kind: RowKind::Value };
            return Ok(KeyPlace::Spot(SealedRow { segment: spot.segment, row, block_offset: 0, at: RowAt::UNKNOWN }));
        }
        let (sealed, leaf) = self.search_sealed_at(device, volume, read).await?;
        Ok(KeyPlace::Row(newest_of(found.row, sealed), leaf))
    }

    /// Read the spot cache's location for a key when it is at or under the read point and newer than every row below it
    pub fn newest_spot(&self, read: &KeyRead<'_>, newest_below: Option<WritePlace>) -> Option<SpotLocation> {
        let spot = self.spot.lookup(read.hash)?;
        let is_newest = spot.place <= read.read_point && newest_below.is_none_or(|place| place < spot.place);
        is_newest.then_some(spot)
    }

    /// Fill a buffer with a key's newest value at a read point, and say whether it has one
    pub async fn get_at(
        &self,
        device: &impl DeviceReads<Backend::File>,
        read: &KeyRead<'_>,
        handovers: u64,
        want: RecordWant,
        buf: &mut Vec<u8>,
    ) -> Result<bool, StoreError> {
        let volume = &self.volumes[read.info.volume.0 as usize];
        let cover = read.cover;
        self.check_damage(volume, read, cover)?;
        let is_hidden = |place: WritePlace| cover.is_some_and(|cover| cover > place);

        for _try in 0..MOST_READ_TRIES {
            // a short value its open row keeps comes back with the row, with no record read
            buf.clear();
            let (found, is_kept) = match want {
                RecordWant::Whole => self.index.lookup_value(read.column, read.key, read.read_point, volume.view(), buf),
                RecordWant::Window(_) => (self.index.lookup(read.column, read.key, read.read_point, volume.view()), false),
            };
            if let Some(row) = found.row
                && !found.should_ask_footers
            {
                if row.kind != RowKind::Value || is_hidden(row.place) {
                    return Ok(false);
                }
                if is_kept {
                    self.kept_values.fetch_add(1, Ordering::Relaxed);
                    return Ok(true);
                }
                if self.read_open(device, read, (&row, true), want, buf).await? {
                    return Ok(true);
                }
                continue;
            }

            let newest_below = found.row.map(|row| row.place).max(cover);
            if self.uses_spot(read.column)
                && let Some(answer) = self.try_spot(device, volume, read, newest_below, want, buf).await?
            {
                return Ok(answer);
            }

            let (sealed, leaf) = self.search_sealed_at(device, volume, read).await?;
            let located = newest_of(found.row, sealed);
            match located {
                Located::Absent => return Ok(false),
                Located::Open(row) => {
                    if row.kind != RowKind::Value || is_hidden(row.place) {
                        return Ok(false);
                    }
                    if self.read_open(device, read, (&row, true), want, buf).await? {
                        return Ok(true);
                    }
                },
                Located::Sealed(row) => {
                    if row.row.kind != RowKind::Value || is_hidden(row.row.place) {
                        return Ok(false);
                    }
                    if self.read_sealed(device, volume, read, (&row, leaf), want, buf).await? {
                        if self.uses_spot(read.column) {
                            self.fill_spot(volume, read, &row, handovers);
                        }
                        return Ok(true);
                    }
                },
            }
        }
        self.refuse_read()
    }

    /// Refuse a key whose newest row could be in a damaged segment: the row found must be above it
    pub fn check_damage(
        &self,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
        cover: Option<WritePlace>,
    ) -> Result<(), StoreError> {
        let Some(highest) = volume.damage.covering(read.column, read.key) else {
            return Ok(());
        };

        let found = self.index.lookup(read.column, read.key, read.read_point, volume.view());
        let sealed = in_place(self.search_sealed(&InPlace, volume, read))?;
        let newest = newest_of(found.row, sealed);
        match newest.place().max(cover) {
            Some(place) if place > highest => Ok(()),
            Some(_at_or_below) => Err(corruption(read)),
            None => Err(corruption(read)),
        }
    }

    /// Say whether a key has a value at the newest point, without reading the value
    pub fn contains_now(&self, column: ColumnId, key: &[u8]) -> Result<bool, StoreError> {
        for _try in 0..MOST_READ_TRIES {
            let latest = self.latest_read(column, key)?;
            if let Some(answer) = self.contains_latest(&latest) {
                return answer;
            }
        }
        let (read, _handovers, _held) = self.pinned_read(column, key)?;
        self.contains_at(&read)
    }

    /// Say whether a key has a value at its point, or return nothing when a reclaim crossed the read
    pub fn contains_latest(&self, latest: &LatestRead) -> Option<Result<bool, StoreError>> {
        let answer = self.contains_at(&latest.read);
        self.has_outlived(latest.counts, false).then_some(answer)
    }

    /// Say whether a key has a value at a read, without reading the value
    pub fn contains_at(&self, read: &KeyRead<'_>) -> Result<bool, StoreError> {
        let (column, key, read_point) = (read.column, read.key, read.read_point);
        let volume = &self.volumes[read.info.volume.0 as usize];
        let cover = read.cover;
        self.check_damage(volume, read, cover)?;
        let is_hidden = |place: WritePlace| cover.is_some_and(|cover| cover > place);
        let found = self.index.lookup(column, key, read_point, volume.view());
        if let Some(row) = found.row
            && !found.should_ask_footers
        {
            return Ok(row.kind == RowKind::Value && !is_hidden(row.place));
        }

        let sealed = in_place(self.search_sealed(&InPlace, volume, read))?;
        let newest = newest_of(found.row, sealed);
        Ok(newest.has_value() && !newest.place().is_some_and(is_hidden))
    }

    /// Check a key and gather what reading it at the newest point takes
    pub fn key_read_now<'key>(&self, column: ColumnId, key: &'key [u8]) -> Result<KeyRead<'key>, StoreError> {
        let info = self.column(column)?;
        self.check_key(column, key)?;
        let volume = &self.volumes[info.volume.0 as usize];
        let covers = &volume.covers;
        let (cover, read_point) = covers.newest_now(column, key, || self.read_point(volume));
        Ok(KeyRead {
            column,
            info,
            key,
            hash: hash_key(column, key),
            read_point,
            cover,
            is_cue: false,
            trust: None,
        })
    }

    /// Check a key and gather what reading it takes
    pub fn key_read<'key>(
        &self,
        column: ColumnId,
        key: &'key [u8],
        read_point: WritePlace,
        is_cue: bool,
    ) -> Result<KeyRead<'key>, StoreError> {
        let info = self.column(column)?;
        self.check_key(column, key)?;
        Ok(KeyRead {
            column,
            info,
            key,
            hash: hash_key(column, key),
            read_point,
            cover: self.volumes[info.volume.0 as usize].covers.newest_over(column, key, read_point),
            is_cue,
            trust: None,
        })
    }

    /// Answer from the spot cache, when it has a row newer than the index's and its record checks out
    pub async fn try_spot(
        &self,
        device: &impl DeviceReads<Backend::File>,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
        newest_below: Option<WritePlace>,
        want: RecordWant,
        buf: &mut Vec<u8>,
    ) -> Result<Option<bool>, StoreError> {
        let Some(spot) = self.newest_spot(read, newest_below) else {
            return Ok(None);
        };

        let Some(pin) = volume.table.pin(spot.segment) else {
            return Ok(None);
        };
        let location = RecordLocation {
            offset: spot.offset,
            length: spot.length,
        };
        // a failed check here means another key or a moved record: a miss. While the volume has damage marked the cache could
        // hold bytes the scrub found bad, so the record is read past it
        let is_valid = if volume.damage.is_empty() {
            self.read_cached(device, &pin.file, spot.segment, location, (spot.place, Trust::Check), read, want, buf).await?
        } else {
            self.read_record(ReadOn::new(device, &pin.file), location, (spot.place, Trust::Check), read, want, buf).await? == RecordRead::Valid
        };
        if !is_valid {
            self.spot.failed_checks.note();
        }
        Ok(is_valid.then_some(true))
    }

    /// Answer from a record still in its slot's windows, or return nothing when it has reached the kernel. This takes
    /// no lock and waits for nothing, since a window keeps its bytes until the write call that sends them returns
    pub fn read_held(
        &self,
        read: &KeyRead<'_>,
        row: &WriteRow,
        want: RecordWant,
        buf: &mut Vec<u8>,
    ) -> Result<Option<RecordRead>, StoreError> {
        // a reader writes nothing, so no record of its own sits in a window
        let length = row.length.0 as usize;
        if self.is_read_only || length > MOST_WINDOW_RECORD_BYTES {
            return Ok(None);
        }

        let windows = &self.windows[row.slot.0 as usize];
        // the windows hold the last few records, so most gets miss here before any copy
        if !windows.iter().any(|window| window.may_hold(row.offset, length)) {
            return Ok(None);
        }
        let identity = RecordIdentity {
            record_key: self.record_key,
            column: read.column,
            key: read.key,
            kind: RowKind::Value,
            place: row.place,
        };
        // a whole plain value comes out in one copy: the head to the stack and the payload straight into the caller's buffer
        if matches!(want, RecordWant::Whole) && length > SMALL_HEAD_BYTES {
            let mut head = [0; SMALL_HEAD_BYTES];
            buf.clear();
            buf.resize(length - SMALL_HEAD_BYTES, 0);
            if !windows.iter().any(|window| window.read_split(row.offset, (&mut head, buf))) {
                buf.clear();
                return Ok(None);
            }
            if let Some(form) = form_of(&head).filter(|form| !form.is_chunked && form.codec == Codec::None) {
                if checks_split(&head, buf, form, &identity) {
                    return Ok(Some(RecordRead::Valid));
                }
                buf.clear();
                return Ok(Some(RecordRead::Failed));
            }
            buf.clear();
        }
        let window = match want {
            RecordWant::Whole => None,
            RecordWant::Window(window) => Some(window),
        };
        // the window copies the record straight into the reader's room
        let fill = |room: &mut [u8]| windows.iter().any(|window| window.read(row.offset, room));
        Ok(self.record_readers.with(|reader| reader.read_held(length, fill, &identity, window, buf)))
    }

    /// Read a record from an open segment through the record cache, and return false when the slot has moved on. A record stays
    /// at its segment and offset through the seal, so what the cache keeps answers after it too. A read that admits takes a
    /// record in on its first miss
    pub async fn read_open(
        &self,
        device: &impl DeviceReads<Backend::File>,
        read: &KeyRead<'_>,
        (row, is_admitting): (&WriteRow, bool),
        want: RecordWant,
        buf: &mut Vec<u8>,
    ) -> Result<bool, StoreError> {
        let Some(pin) = self.slot_files[row.slot.0 as usize].pin(row.segment) else {
            return Ok(false);
        };
        // the slot is pinned, so its queue still speaks for this segment
        match self.read_held(read, row, want, buf)? {
            Some(RecordRead::Valid) => return Ok(true),
            Some(RecordRead::Failed) => return Err(corruption(read)),
            None => {},
        };
        // the slot is pinned on the row's segment, and the cache holds each value with its key, so a hit is this row's record
        let lookup = match want {
            RecordWant::Whole => self.record_cache.get(row.segment, row.offset, read.key, buf),
            RecordWant::Window(window) => self.record_cache.get_window(row.segment, row.offset, read.key, window.offset, window.length, buf),
        };
        if lookup == CacheLookup::Hit {
            return Ok(true);
        }
        let location = RecordLocation {
            offset: row.offset,
            length: row.length,
        };
        match self.read_record(ReadOn::new(device, &pin.file), location, (row.place, self.open_trust(&pin, row)), read, want, buf).await? {
            RecordRead::Valid => {
                if is_admitting && want == RecordWant::Whole {
                    self.record_cache.admit(row.segment, row.offset, read.key, buf);
                }
                Ok(true)
            },
            RecordRead::Failed => Err(corruption(read)),
        }
    }

    /// Say how far an open row's record is trusted. A row this run wrote enters the write index only once its record's bytes are
    /// in the file or in a window that reaches the file before it resets, and nothing frees in place in an open segment, so
    /// under the slot's pin the bytes are the record. A record open brought back may have rotted since its sync, and a reader
    /// follows a writer in another process, so both check everything
    pub fn open_trust(&self, pin: &SlotPin<'_, Backend::File>, row: &WriteRow) -> Trust {
        if self.is_read_only || row.offset < pin.recovered_end { Trust::Check } else { Trust::Whole }
    }

    /// Read a record from a sealed segment, and return false when the segment has left the table
    pub async fn read_sealed(
        &self,
        device: &impl DeviceReads<Backend::File>,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
        (sealed, leaf): (&SealedRow, LeafAt),
        want: RecordWant,
        buf: &mut Vec<u8>,
    ) -> Result<bool, StoreError> {
        let Some(pin) = volume.table.pin(sealed.segment) else {
            return Ok(false);
        };
        let location = RecordLocation {
            offset: sealed.row.offset,
            length: sealed.row.length,
        };
        let trust = (sealed.row.place, Trust::of(read.trust));
        // a sorted column's leaf keeps the values it read beside their entries, in place of the record cache. While the volume has
        // damage marked, a held value could be bytes the scrub found bad, so gets read and check the record
        let holder = self.sorted_index(read.column).filter(|index| want == RecordWant::Whole && index.values.page_count() > 0 && volume.damage.is_empty());
        if let Some(index) = holder {
            let row = (sealed.row.place, sealed.segment, sealed.row.offset);
            // a record whose payload is longer than a leaf holds, a slice, takes no leaf lookup and no hold
            let is_holdable = is_holdable(sealed);
            buf.clear();
            if is_holdable && index.held_value_at(leaf, read.key, row, buf) {
                return Ok(true);
            }
            if self.read_record(ReadOn::new(device, &pin.file), location, trust, read, want, buf).await? == RecordRead::Failed {
                return Err(corruption(read));
            }
            if is_holdable {
                index.hold_value(read.key, row, buf);
            }
            return Ok(true);
        }
        // while the volume has damage marked, a cached value or a trusted read could be bytes the scrub found bad, so the record
        // is read and checked past the cache
        if !volume.damage.is_empty() {
            if self.read_record(ReadOn::new(device, &pin.file), location, (sealed.row.place, Trust::Check), read, want, buf).await? == RecordRead::Failed {
                return Err(corruption(read));
            }
            return Ok(true);
        }
        // a sealed record never changes where it sits, so the cache answers for its place while the segment is pinned
        let is_valid = self.read_cached(device, &pin.file, sealed.segment, location, trust, read, want, buf).await?;
        if !is_valid {
            return Err(corruption(read));
        }
        Ok(true)
    }

    /// Answer a sealed record through the record cache, and keep a value the cache admitted. The cache holds each value with
    /// its key, so a slot another key's hash led to answers nothing there. False when the record fails its check
    #[allow(clippy::too_many_arguments, reason = "a record's segment, place and location, and the read it answers")]
    pub async fn read_cached(
        &self,
        device: &impl DeviceReads<Backend::File>,
        file: &Backend::File,
        segment: SegmentNumber,
        location: RecordLocation,
        (place, trust): (WritePlace, Trust),
        read: &KeyRead<'_>,
        want: RecordWant,
        buf: &mut Vec<u8>,
    ) -> Result<bool, StoreError> {
        let lookup = match want {
            RecordWant::Whole => self.record_cache.get(segment, location.offset, read.key, buf),
            RecordWant::Window(window) => self.record_cache.get_window(segment, location.offset, read.key, window.offset, window.length, buf),
        };
        if lookup == CacheLookup::Hit {
            return Ok(true);
        }
        match self.read_record(ReadOn::new(device, file), location, (place, trust), read, want, buf).await? {
            RecordRead::Valid => {
                if lookup == (CacheLookup::Miss { is_admitted: true }) {
                    self.record_cache.admit(segment, location.offset, read.key, buf);
                }
                Ok(true)
            },
            RecordRead::Failed => Ok(false),
        }
    }

    /// Read and check one record through a pooled reader. A read with counts taken before its point skips a small record's
    /// check while they hold once the bytes are in, since only a free changes a sealed record's bytes and it moves the count first
    pub async fn read_record(
        &self,
        on: ReadOn<'_, impl DeviceReads<Backend::File>, Backend::File>,
        location: RecordLocation,
        (place, trust): (WritePlace, Trust),
        read: &KeyRead<'_>,
        want: RecordWant,
        buf: &mut Vec<u8>,
    ) -> Result<RecordRead, StoreError> {
        let ReadOn { device, target: file } = on;
        let identity = RecordIdentity {
            record_key: self.record_key,
            column: read.column,
            key: read.key,
            kind: RowKind::Value,
            place,
        };
        let mut reader = self.record_reader_for(device);
        reader.forget_front();
        // a volume with damage marked checks every sealed record, since the bytes could be ones the scrub found bad
        let holds = || match trust {
            Trust::Check => false,
            Trust::While(counts) => self.has_outlived(counts, true) && self.volumes[read.info.volume.0 as usize].damage.is_empty(),
            Trust::Whole => true,
        };
        // an lz4 column whose large records come out as written, a column of noise, reads one in a single read as a none column
        // does. A record that did shrink falls back to its two reads
        let is_guessed = read.info.codec == Codec::Lz4;
        let declared = if is_guessed && self.guesses_plain(read.column) { Codec::None } else { read.info.codec };
        let outcome = match want {
            RecordWant::Whole if trust != Trust::Check => match reader.read_trusted(device, file, location, buf, trust != Trust::Whole).await {
                Ok(Some(answer)) if holds() => Ok(answer),
                Ok(Some(_answer)) => match reader.check_trusted(&identity, buf) {
                    Some(checked) => Ok(checked),
                    // a compressed record whose counts moved reads again with every check
                    None => reader.read_value(device, file, location, &identity, declared, buf).await,
                },
                Ok(None) => reader.read_value_trusting(device, file, location, (&identity, declared), buf, holds).await,
                Err(error) => Err(error),
            },
            RecordWant::Whole => reader.read_value(device, file, location, &identity, declared, buf).await,
            RecordWant::Window(window) => reader.read_window(device, file, location, &identity, read.info.codec, window, buf).await,
        };
        // a whole read put the record's head in the reader, so a chunked record's form says how the column stores large values now
        if is_guessed
            && want == RecordWant::Whole
            && matches!(outcome, Ok(RecordRead::Valid))
            && let Some(form) = reader.form()
            && form.is_chunked
        {
            self.note_large_form(read.column, form.codec == Codec::None);
        }
        let damaged = reader.take_damaged_sums();
        drop(reader);
        if damaged > 0 {
            self.damaged_sums.fetch_add(damaged, Ordering::Relaxed);
        }
        // a bad sector comes back as a read error, and it means what a failed check means
        match outcome {
            Ok(read) => Ok(read),
            Err(source) if is_device_error(&source) => Ok(RecordRead::Failed),
            Err(source) => Err(StoreError::Io {
                action: "reading a record",
                source,
            }),
        }
    }

    /// Find the key's newest row in the sealed segments, asking every one its range can't rule out
    pub async fn search_footers(&self, device: &impl DeviceReads<Backend::File>, volume: &Volume<Backend>, read: &KeyRead<'_>) -> Result<Option<SealedRow>, StoreError> {
        let Some(directory) = &self.directories[read.column.0 as usize] else {
            return Ok(None);
        };

        let mut reader = self.footer_reader_for(device);
        self.walk_candidates(device, volume, directory, read, &mut reader, WalkAsk::EVERY).await
    }

    /// Check a newer row of a key than a place sits in a sealed segment other than some, walked or not
    pub fn has_newer_sealed(
        &self,
        volume: &Volume<Backend>,
        column: ColumnId,
        key: &[u8],
        place: WritePlace,
        skipped: &[SegmentNumber],
    ) -> Result<bool, StoreError> {
        let Some(directory) = &self.directories[column.0 as usize] else {
            return Ok(false);
        };
        let read = self.key_read(column, key, WritePlace(u64::MAX), false)?;
        let mut reader = self.job_footer_readers.lease();
        let sealed = in_place(self.walk_candidates(&InPlace, volume, directory, &read, &mut reader, WalkAsk { skipped, above: Some(place), ..WalkAsk::EVERY }))?;
        Ok(sealed.is_some_and(|found| found.row.place > place))
    }

    /// Check an older row of a key could still be read: in a sealed segment other than one, or among the open rows
    pub fn has_older_row(
        &self,
        volume: &Volume<Backend>,
        column: ColumnId,
        key: &[u8],
        place: WritePlace,
        skipped: &[SegmentNumber],
    ) -> Result<bool, StoreError> {
        let Some(directory) = &self.directories[column.0 as usize] else {
            return Ok(false);
        };
        let read = self.key_read(column, key, WritePlace(place.0.saturating_sub(1)), false)?;
        let found = self.index.lookup(column, key, read.read_point, volume.view());
        let mut reader = self.job_footer_readers.lease();
        let sealed = in_place(self.walk_candidates(&InPlace, volume, directory, &read, &mut reader, WalkAsk { skipped, ..WalkAsk::EVERY }))?;
        Ok(newest_of(found.row, sealed).place().is_some())
    }

    /// Find a key's newest row among the segments whose walks have finished, leaving out some segments and range rows. With a
    /// place given, only a row above it is looked for
    pub fn newest_walked(
        &self,
        volume: &Volume<Backend>,
        column: ColumnId,
        key: &[u8],
        skipped: &[SegmentNumber],
        above: Option<WritePlace>,
    ) -> Result<Option<SealedRow>, StoreError> {
        let read = self.key_read(column, key, WritePlace(u64::MAX), false)?;
        match self.complete_table(column) {
            Some(table) => self.newest_walked_complete(volume, &read, table, skipped, above),
            None => self.newest_walked_footers(volume, &read, skipped, above),
        }
    }

    /// Find a key's newest row among finished segments through the footers
    pub fn newest_walked_footers(
        &self,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
        skipped: &[SegmentNumber],
        above: Option<WritePlace>,
    ) -> Result<Option<SealedRow>, StoreError> {
        let Some(directory) = &self.directories[read.column.0 as usize] else {
            return Ok(None);
        };
        let mut reader = self.job_footer_readers.lease();
        in_place(self.walk_candidates(&InPlace, volume, directory, read, &mut reader, WalkAsk { skipped, is_finished_only: true, above, ..WalkAsk::EVERY }))
    }

    /// Find a key's newest row among finished segments, as `newest_walked` does, through a cursor that holds
    /// each segment it meets until the caller lets go. Keys come in order within a column
    pub fn newest_walked_held(
        &self,
        volume: &Volume<Backend>,
        column: ColumnId,
        key: &[u8],
        skipped: &[SegmentNumber],
        above: Option<WritePlace>,
        cursor: &mut KeyCursor<Backend::File>,
    ) -> Result<Option<SealedRow>, StoreError> {
        if self.complete_table(column).is_some() || volume.is_cursor_held_off() {
            return self.newest_walked(volume, column, key, skipped, above);
        }
        let read = self.key_read(column, key, WritePlace(u64::MAX), false)?;
        let Some(directory) = &self.directories[column.0 as usize] else {
            return Ok(None);
        };
        let mut reader = self.job_footer_readers.lease();
        reader.asked = 0;
        let mut best: Option<SealedRow> = None;
        let mut skip = 0;
        let mut generation = None;
        loop {
            let page = directory.candidates(read.key, skip, &mut reader.candidates);
            // a list that changed between pages could hide a segment, and asking twice is harmless
            if generation.is_some_and(|seen| seen != page.generation) {
                skip = 0;
                generation = None;
                continue;
            }
            generation = Some(page.generation);
            reader.candidates.sort_unstable_by_key(|candidate| Reverse(candidate.newest_place));
            for index in 0..reader.candidates.len() {
                let candidate = reader.candidates[index];
                if best.is_some_and(|row| row.row.place >= candidate.newest_place) || above.is_some_and(|above| candidate.newest_place <= above) {
                    break;
                }
                if skipped.contains(&candidate.segment) {
                    continue;
                }
                reader.asked += 1;
                if self.is_stopping.load(Ordering::Acquire) {
                    return Err(StoreError::Io {
                        action: "walking",
                        source: Error::from(ErrorKind::Interrupted),
                    });
                }
                self.ask_held(volume, &read, candidate.segment, cursor, &mut reader, &mut best)?;
            }
            skip += reader.candidates.len();
            // a segment that left under this walk took rows with it, and the list that took it out has their new home
            if !page.is_cut && directory.generation() == page.generation {
                return Ok(best);
            }
            if !page.is_cut {
                skip = 0;
                generation = None;
            }
        }
    }

    /// Ask one walked segment through the cursor, or through the table when the cursor can't place the key
    pub fn ask_held(
        &self,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
        segment: SegmentNumber,
        cursor: &mut KeyCursor<Backend::File>,
        reader: &mut FooterReader,
        best: &mut Option<SealedRow>,
    ) -> Result<(), StoreError> {
        let (file, place_base, window) = match cursor.window(&volume.table, segment, read.column, read.key) {
            CursorAnswer::Skip => return Ok(()),
            CursorAnswer::Table => return in_place(self.ask_walked(&InPlace, volume, read, segment, reader, best)),
            CursorAnswer::Window { file, place_base, window } => (file, place_base, window),
        };
        let Some(window) = window else {
            return Ok(());
        };
        let mut point = *read;
        let mut first = Some(window);
        while let Some(found) = in_place(self.search_file(&InPlace, volume, &point, segment, (file, place_base), reader, first.take()))? {
            if found.kind != RowKind::RangeDelete {
                if best.is_none_or(|current| current.row.place < found.place) {
                    *best = Some(SealedRow { segment, row: found, block_offset: reader.found_block, at: reader.found_at });
                }
                return Ok(());
            }
            let Some(below) = found.place.0.checked_sub(1) else {
                return Ok(());
            };
            point.read_point = WritePlace(below);
        }
        Ok(())
    }

    /// Ask a finished segment for a key's newest row that isn't a range delete, and keep it when it's the newest so far.
    /// A stop ends the walk here, so it waits for one read and never for a key's whole set of probes
    pub async fn ask_walked(
        &self,
        device: &impl DeviceReads<Backend::File>,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
        segment: SegmentNumber,
        reader: &mut FooterReader,
        best: &mut Option<SealedRow>,
    ) -> Result<(), StoreError> {
        if self.is_stopping.load(Ordering::Acquire) {
            return Err(StoreError::Io {
                action: "walking",
                source: Error::from(ErrorKind::Interrupted),
            });
        }
        let Some((pin, window)) = volume.table.pin_window(segment, read.column, read.key) else {
            return Ok(());
        };
        if !pin.is_walked {
            return Ok(());
        }
        let Some(window) = window else {
            return Ok(());
        };
        self.ask_rows(ReadOn::new(device, volume), read, segment, &pin, reader, best, Some(window)).await
    }

    /// Ask one pinned segment for a key's newest row that isn't a range delete, whether or not its walk has finished
    #[allow(clippy::too_many_arguments, reason = "a pinned segment, the read, its window and the best row so far")]
    pub async fn ask_rows(
        &self,
        on: ReadOn<'_, impl DeviceReads<Backend::File>, Volume<Backend>>,
        read: &KeyRead<'_>,
        segment: SegmentNumber,
        pin: &SegmentPin<'_, Backend::File>,
        reader: &mut FooterReader,
        best: &mut Option<SealedRow>,
        mut first: Option<BlockWindow>,
    ) -> Result<(), StoreError> {
        let ReadOn { device, target: volume } = on;
        let mut point = *read;
        while let Some(found) = self.search_segment(device, volume, &point, segment, pin, reader, first.take()).await? {
            if found.kind != RowKind::RangeDelete {
                if best.is_none_or(|current| current.row.place < found.place) {
                    *best = Some(SealedRow { segment, row: found, block_offset: reader.found_block, at: reader.found_at });
                }
                return Ok(());
            }
            let Some(below) = found.place.0.checked_sub(1) else {
                return Ok(());
            };
            point.read_point = WritePlace(below);
        }
        Ok(())
    }

    /// Walk a directory's pages, starting over when the list changes between them
    pub async fn walk_candidates(
        &self,
        device: &impl DeviceReads<Backend::File>,
        volume: &Volume<Backend>,
        directory: &ColumnDirectory,
        read: &KeyRead<'_>,
        reader: &mut FooterReader,
        ask: WalkAsk<'_>,
    ) -> Result<Option<SealedRow>, StoreError> {
        reader.asked = 0;
        let mut best: Option<SealedRow> = None;
        let mut skip = 0;
        let mut generation = None;
        let is_behind = volume.may_hide_under_sealed(read.read_point);
        loop {
            let page = directory.candidates(read.key, skip, &mut reader.candidates);
            // a try's place holds only while the list stands as the try saw it
            let resume = device.resume_mark().and_then(|mark| mark.take(page.generation));
            let first = resume.map_or(0, |resume| resume.next);
            best = resume.map_or(best, |resume| resume.best);

            // a list that changed between pages could hide a segment, and asking twice is harmless
            if generation.is_some_and(|seen| seen != page.generation) {
                skip = 0;
                generation = None;
                continue;
            }
            generation = Some(page.generation);
            // newest first, so a key with a row stops at its previous version and the older segments cost nothing
            reader.candidates.sort_unstable_by_key(|candidate| Reverse(candidate.newest_place));

            for index in first..reader.candidates.len() {
                let candidate = reader.candidates[index];
                // newest first, so past a segment with nothing above the floor no later one has anything either
                if best.is_some_and(|row| row.row.place >= candidate.newest_place) || ask.above.is_some_and(|above| candidate.newest_place <= above) {
                    break;
                }
                // a read behind the newest seal passes a segment whose every row is newer than its point, with no block read
                if is_behind
                    && candidate.newest_place > read.read_point
                    && volume.table.lowest_place(candidate.segment).is_some_and(|lowest| lowest > read.read_point)
                {
                    continue;
                }
                if let Some(mark) = device.try_mark().filter(|_mark| skip == 0) {
                    mark.note(page.generation, index);
                }
                let before = best.map(|row| row.row.place);
                self.ask_candidate(ReadOn::new(device, volume), read, candidate.segment, reader, &mut best, ask).await?;
                if let (Some(mark), Some(row)) = (device.try_mark(), best.filter(|row| Some(row.row.place) != before)) {
                    mark.note_best(&row);
                }
            }
            if let Some(mark) = device.try_mark() {
                match skip {
                    0 => mark.note(page.generation, reader.candidates.len()),
                    _later => mark.clear(),
                }
            }
            skip += reader.candidates.len();

            // a segment that left under this walk took rows with it, and the list that took it out has their new home
            if !page.is_cut && directory.generation() == page.generation {
                return Ok(best);
            }
            if !page.is_cut {
                skip = 0;
                generation = None;
            }
        }
    }

    /// Ask one listed segment for a key, if a walk's rule takes it
    pub async fn ask_candidate(
        &self,
        on: ReadOn<'_, impl DeviceReads<Backend::File>, Volume<Backend>>,
        read: &KeyRead<'_>,
        segment: SegmentNumber,
        reader: &mut FooterReader,
        best: &mut Option<SealedRow>,
        ask: WalkAsk<'_>,
    ) -> Result<(), StoreError> {
        let ReadOn { device, target: volume } = on;
        if segment < ask.first || ask.skipped.contains(&segment) {
            return Ok(());
        }
        reader.asked += 1;
        if ask.is_finished_only {
            return self.ask_walked(device, volume, read, segment, reader, best).await;
        }
        self.ask_segment(device, volume, read, segment, reader, best).await
    }

    /// Ask one segment for the key, and keep its row when it's the newest so far
    pub async fn ask_segment(
        &self,
        device: &impl DeviceReads<Backend::File>,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
        segment: SegmentNumber,
        reader: &mut FooterReader,
        best: &mut Option<SealedRow>,
    ) -> Result<(), StoreError> {
        let Some((pin, window)) = volume.table.pin_window(segment, read.column, read.key) else {
            return Ok(());
        };
        let Some(window) = window else {
            return Ok(());
        };
        let row = self.search_segment(device, volume, read, segment, &pin, reader, Some(window)).await?;
        if let Some(found) = row
            && best.is_none_or(|current| current.row.place < found.place)
        {
            *best = Some(SealedRow { segment, row: found, block_offset: reader.found_block, at: reader.found_at });
        }
        Ok(())
    }

    /// Search a pinned segment window by window
    #[allow(clippy::too_many_arguments, reason = "a pinned segment, the read, its window and the best row so far")]
    pub async fn search_segment(
        &self,
        device: &impl DeviceReads<Backend::File>,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
        segment: SegmentNumber,
        pin: &SegmentPin<'_, Backend::File>,
        reader: &mut FooterReader,
        first: Option<BlockWindow>,
    ) -> Result<Option<FooterRow>, StoreError> {
        self.search_file(device, volume, read, segment, (&pin.file, pin.head.place_base), reader, first).await
    }

    /// Search a segment's file window by window, while the caller holds it
    #[allow(clippy::too_many_arguments, reason = "a segment's file, the read, its window and the best row so far")]
    pub async fn search_file(
        &self,
        device: &impl DeviceReads<Backend::File>,
        volume: &Volume<Backend>,
        read: &KeyRead<'_>,
        segment: SegmentNumber,
        (file, place_base): (&Backend::File, WritePlace),
        reader: &mut FooterReader,
        mut first: Option<BlockWindow>,
    ) -> Result<Option<FooterRow>, StoreError> {
        let caches = FooterCaches {
            resident: &self.filter_arena,
            filters: &self.filter_cache,
            rows: &self.row_cache,
        };
        let query = FooterQuery {
            hash: read.hash,
            key: read.key,
            read_point: read.read_point,
        };

        let mut skip = 0;
        loop {
            let Some(window) = first.take().or_else(|| volume.table.block_window(segment, read.column, read.key, skip)) else {
                return Ok(None);
            };
            let window_read = WindowRead {
                segment,
                window: &window,
                place_base,
            };
            let looked_up = reader.lookup_window(device, file, &window_read, &caches, &query).await;
            let answer = match looked_up {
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
                FooterAnswer::Found(row) => return Ok(Some(row)),
                FooterAnswer::Damaged => return Err(corruption(read)),
                FooterAnswer::Absent => {},
            }
            if !window.has_more {
                return Ok(None);
            }
            skip += WINDOW_BLOCKS;
        }
    }

    /// Remember a sealed value's location, unless a seal's walk began since the read did
    pub fn fill_spot(&self, volume: &Volume<Backend>, read: &KeyRead<'_>, sealed: &SealedRow, handovers: u64) {
        if read.is_cue {
            return;
        }
        let location = SpotLocation {
            segment: sealed.segment,
            offset: FileOffset(sealed.row.offset.0),
            length: ByteCount(sealed.row.length.0),
            place: sealed.row.place,
        };
        self.spot
            .insert_from_read(read.hash, &location, || volume.handover_count() == handovers);
    }

}

/// Pick the newer of the index's row and the footers' row
pub fn newest_of(open: Option<WriteRow>, sealed: Option<SealedRow>) -> Located {
    match (open, sealed) {
        (None, None) => Located::Absent,
        (Some(row), None) => Located::Open(row),
        (None, Some(row)) => Located::Sealed(row),
        (Some(open_row), Some(sealed_row)) => {
            if open_row.place >= sealed_row.row.place {
                Located::Open(open_row)
            } else {
                Located::Sealed(sealed_row)
            }
        },
    }
}

/// Take the newer of a write-index row and the row an index entry gave, open or sealed
pub fn newest_located(open: Option<WriteRow>, other: Located) -> Located {
    match (open, other.place()) {
        (Some(row), Some(place)) if row.place < place => other,
        (Some(row), _) => Located::Open(row),
        (None, _) => other,
    }
}

/// Build the error for a key's damaged record
pub fn corruption(read: &KeyRead<'_>) -> StoreError {
    StoreError::Corruption {
        column: read.column,
    }
}

/// Report a read that kept losing its segments to seals and reclaims
pub fn moving_segments() -> StoreError {
    StoreError::Io {
        action: "reading a key whose segments keep moving",
        source: Error::from(ErrorKind::Interrupted),
    }
}

/// Check a sealed record's value is short enough for a leaf to hold: a slice's takes no leaf lookup and no hold
pub fn is_holdable(sealed: &SealedRow) -> bool {
    sealed.row.length.0 as usize <= MOST_HELD_VALUE + SMALL_HEAD_BYTES
}
