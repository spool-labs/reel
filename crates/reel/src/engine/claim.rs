//! A writer's claim on bytes and places, which ends cleanly however the writer does

use std::sync::atomic::Ordering;

use reel_core::units::{ByteCount, FileOffset, RowCount, WritePlace};

use crate::engine::engine_state::EngineState;
use crate::engine::open_segment::SegmentPhase;
use crate::engine::volume::Volume;
use crate::guard::hold;
use crate::index::open_slots::OpenSlot;
use crate::io::Io;
use crate::segment::segment_tail::SegmentNumber;
use crate::write_order::Ticket;

/// A byte range and a run of places, claimed together
pub struct Claim<'state, Backend: Io> {
    pub state: &'state EngineState<Backend>,
    pub volume: &'state Volume<Backend>,
    pub slot: OpenSlot,
    pub segment: SegmentNumber,
    pub data: Backend::File,
    pub offset: FileOffset,
    /// The claim's places. A large record takes them only once its body is written, so it holds the mark for its head alone
    pub ticket: Option<Ticket>,
    /// The rows, covers and bytes the claim added to its segment. A claim that ends without landing gives the rows and covers
    /// back, and its bytes go back too when nothing claimed past them, or stay behind as a gap the gauge counts
    pub rows: RowCount,
    pub covers: usize,
    pub bytes: ByteCount,
    pub is_landed: bool,
    pub is_alone: bool,
}

impl<Backend: Io> Claim<'_, Backend> {
    /// Read the claim's first place, or place 0 before a late claim takes its ticket, when nothing written may depend on it
    pub fn first_place(&self) -> WritePlace {
        self.ticket.map_or(WritePlace(0), |ticket| ticket.first)
    }

    /// End the claim with its rows in the index, and wait until a later read sees them
    pub fn land(self) {
        let volume = self.volume;
        let ticket = self.ticket;
        self.finish();
        if let Some(ticket) = ticket {
            volume.order.wait_visible(&ticket);
        }
    }

    /// End the claim with its rows in the index, leaving the wait for the mark to the caller
    pub fn finish(mut self) {
        #[cfg(feature = "test-hooks")]
        assert!(self.ticket.is_some(), "a claim lands with no places");
        if let Some(ticket) = &self.ticket {
            self.volume.order.finish(ticket);
        }
        self.is_landed = true;
        self.release();
    }

    /// Let the segment seal once its last claim is done
    pub fn release(&self) {
        let mut claims = hold(&self.volume.claims);
        for segment in &mut claims.open {
            if segment.slot == self.slot {
                segment.in_flight -= 1;
                if !self.is_landed {
                    // a claim of no bytes, as a window's, can leave no gap
                    if self.bytes.0 > 0 {
                        self.volume.claims_unlanded.fetch_add(1, Ordering::Relaxed);
                    }
                    segment.row_count = RowCount(segment.row_count.0 - self.rows.0);
                    segment.cover_rows -= self.covers;
                    let _counted = self.volume.rows_in_index.fetch_sub(self.rows.0, Ordering::Relaxed);
                    #[cfg(feature = "test-hooks")]
                    assert!(_counted >= self.rows.0, "a claim gives back {} rows to a volume counting {_counted}", self.rows.0);
                    // no row points into bytes a claim never landed, so the last claim's bytes go back for the next one while the
                    // segment still takes writes. A range a later claim stands past, or a seal already took its end from, stays a gap
                    let is_taking = matches!(segment.phase, SegmentPhase::Taking | SegmentPhase::Alone);
                    if is_taking && segment.write_end.0 == self.offset.0 + self.bytes.0 {
                        segment.write_end = self.offset;
                    } else {
                        self.volume.unlanded_bytes.fetch_add(self.bytes.0, Ordering::Relaxed);
                    }
                    // the bytes, rows and covers back can give a writer waiting for a segment room on this one, whether or not
                    // the bytes stay a gap
                    self.state.slot_line.wake();
                }
                self.volume.progress.wake();
                if self.is_alone && segment.phase == SegmentPhase::Alone {
                    segment.phase = SegmentPhase::Taking;
                    // a writer that found no segment beside the long batch can take this one now
                    self.state.slot_line.wake();
                }
                break;
            }
        }
        if self.is_alone {
            self.state.mark_full_segments(&mut claims, self.volume);
        }
        self.state.slot_files[self.slot.0 as usize].pins.fetch_sub(1, Ordering::AcqRel);
    }
}

impl<Backend: Io> Drop for Claim<'_, Backend> {
    fn drop(&mut self) {
        if !self.is_landed {
            // a failed writer must not hold the mark, or every later write would wait for it
            if let Some(ticket) = &self.ticket {
                self.volume.order.finish(ticket);
            }
            self.release();
        }
    }
}
