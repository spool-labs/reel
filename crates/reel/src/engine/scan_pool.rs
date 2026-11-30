//! The store's scans, a slot each on its own cache line, so a thread that takes and gives back its own slot writes no line
//! another thread uses

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

use crate::engine::caller_activity::thread_slot;
use crate::engine::scan_state::ScanState;
use crate::guard::hold;
use crate::pool::{IdleMoves, MOST_ASKS, ShortWait, ShortWake, touched_room};

/// One scan's buffers, or none while a caller holds them
#[repr(align(128))]
#[derive(Debug)]
pub struct ScanSlot(Mutex<Option<ScanState>>);

/// Every scan the store runs at once
#[derive(Debug)]
pub struct ScanPool {
    slots: Vec<ScanSlot>,
    /// Scans whose pages went back for a quiet spell, which no take sees until the job brings them back
    away: Mutex<Vec<ScanState>>,
    away_count: AtomicUsize,
    /// Scans callers hold now, and the most they held since the job last looked
    in_use: AtomicUsize,
    peak: AtomicUsize,
    /// The most the window before this one held, so a burst every other window keeps its scans
    last_peak: AtomicUsize,
    /// Scans takes waiting on the job ask for
    asking: AtomicUsize,
    on_short: OnceLock<ShortWake>,
    /// What a scan given back calls while a take waits on the job, so it ends that wait
    on_put: OnceLock<ShortWake>,
    /// Scans takes brought back themselves after the job left their asks unanswered
    self_brought: std::sync::atomic::AtomicU64,
    self_brought_bytes: std::sync::atomic::AtomicU64,
}

impl ScanPool {
    /// Put each scan in a slot of its own
    pub fn new(scans: Vec<ScanState>) -> Self {
        let count = scans.len();
        let pool = Self {
            slots: scans.into_iter().map(|scan| ScanSlot(Mutex::new(Some(scan)))).collect(),
            away: Mutex::new(touched_room(count)),
            away_count: AtomicUsize::new(0),
            in_use: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            last_peak: AtomicUsize::new(0),
            asking: AtomicUsize::new(0),
            on_short: OnceLock::new(),
            on_put: OnceLock::new(),
            self_brought: std::sync::atomic::AtomicU64::new(0),
            self_brought_bytes: std::sync::atomic::AtomicU64::new(0),
        };
        drop(hold(&pool.away));
        pool
    }

    /// Set what a take calls when every ready scan is out and some are away
    pub fn set_on_short(&self, wake: ShortWait, on_put: ShortWait) {
        let _set = self.on_short.set(ShortWake(wake));
        let _set = self.on_put.set(ShortWake(on_put));
    }

    /// Count the scans away for a quiet spell
    pub fn away_count(&self) -> usize {
        self.away_count.load(Ordering::Acquire)
    }

    /// Count the scans the store runs at once
    pub fn len(&self) -> usize {
        self.slots.len()
    }

    /// Check the store runs no scans
    pub fn is_empty(&self) -> bool {
        self.slots.is_empty()
    }

    /// Take a scan from the calling thread's own slot, or from any other on a miss. With every ready scan out and some away, the
    /// take waits for the job to bring one back
    pub fn take(&self) -> Option<ScanState> {
        if let Some(scan) = self.take_ready() {
            return Some(scan);
        }
        let wake = self.on_short.get()?;
        if self.away_count.load(Ordering::Acquire) == 0 {
            return None;
        }
        self.asking.fetch_add(1, Ordering::AcqRel);
        let mut taken = None;
        let is_served = || {
            let away = self.away_count.load(Ordering::Acquire);
            away == 0 || self.slots.len() > away + self.in_use.load(Ordering::Acquire)
        };
        for _ask in 0..MOST_ASKS {
            taken = self.take_ready();
            if taken.is_some() || self.away_count.load(Ordering::Acquire) == 0 {
                break;
            }
            (wake.0)(&is_served);
        }
        self.asking.fetch_sub(1, Ordering::AcqRel);
        if taken.is_some() {
            return taken;
        }
        // a job that never answered leaves the take to bring one back itself, so a scan never fails for one away
        if let Some(mut scan) = hold(&self.away).pop() {
            let brought = scan.move_pages(false);
            self.self_brought.fetch_add(1, Ordering::Relaxed);
            self.self_brought_bytes.fetch_add(brought as u64, Ordering::AcqRel);
            self.away_count.fetch_sub(1, Ordering::AcqRel);
            self.put(scan);
        }
        self.take_ready()
    }

    /// Count the scans takes brought back themselves since open
    pub fn self_brought(&self) -> u64 {
        self.self_brought.load(Ordering::Relaxed)
    }

    /// Take a ready scan, counting it in use
    fn take_ready(&self) -> Option<ScanState> {
        let scan = self.take_slot()?;
        let in_use = self.in_use.fetch_add(1, Ordering::AcqRel) + 1;
        if in_use > self.peak.load(Ordering::Relaxed) {
            self.peak.fetch_max(in_use, Ordering::Relaxed);
        }
        Some(scan)
    }

    /// Take a scan out of a slot
    fn take_slot(&self) -> Option<ScanState> {
        let count = self.slots.len();
        let first = thread_slot() % count.max(1);
        for offset in 0..count {
            let index = (first + offset) % count;
            if let Some(mut scan) = hold(&self.slots[index].0).take() {
                // the scan goes back to the taker's own slot, so a caller whose scan a sweep took walks the slots one time, and
                // its later takes find the scan at home
                scan.pool_slot = first;
                return Some(scan);
            }
        }
        None
    }

    /// Give a scan back to the slot it came from, or to the first empty one
    pub fn give_back(&self, scan: ScanState) {
        // the scan is in its slot before it stops counting in use, so a waiting take that sees it ready finds it
        self.put(scan);
        let _was = self.in_use.fetch_sub(1, Ordering::AcqRel);
        // a take waiting on the job for a scan ends its wait on this one
        if self.asking.load(Ordering::Acquire) > 0
            && let Some(wake) = self.on_put.get()
        {
            (wake.0)(&|| true);
        }
    }

    /// Bring scans back for takes that wait, and keep one ready while any are away, each one's pages written in on this thread. At
    /// a window's end, send the ready scans past the most the window had in use and one spare away with their pages given back
    pub fn step_idle(&self, is_window_end: bool) -> IdleMoves {
        let mut moves = IdleMoves { brought: self.self_brought_bytes.swap(0, Ordering::AcqRel), ..IdleMoves::default() };
        let mut away = hold(&self.away);
        let ready = self.slots.len() - away.len();
        let in_use = self.in_use.load(Ordering::Acquire);
        let wanted = self.asking.load(Ordering::Acquire) + usize::from(in_use >= ready);
        let mut brought = 0;
        while brought < wanted
            && let Some(mut scan) = away.pop()
        {
            moves.brought += scan.move_pages(false) as u64;
            self.put(scan);
            brought += 1;
        }
        if is_window_end {
            let ready = self.slots.len() - away.len();
            let peak = self.peak.load(Ordering::Acquire);
            let keep = (peak.max(self.last_peak.swap(peak, Ordering::AcqRel)) + 1).min(ready);
            for _scan in keep..ready {
                let Some(mut scan) = self.take_slot() else {
                    break;
                };
                moves.given += scan.move_pages(true) as u64;
                away.push(scan);
            }
            self.peak.store(self.in_use.load(Ordering::Acquire), Ordering::Release);
        }
        self.away_count.store(away.len(), Ordering::Release);
        moves
    }

    /// Put a scan in the slot it came from, or in the first empty one
    fn put(&self, scan: ScanState) {
        let home = scan.pool_slot.min(self.slots.len().saturating_sub(1));
        let mut slot = hold(&self.slots[home].0);
        if slot.is_none() {
            *slot = Some(scan);
            return;
        }
        drop(slot);
        for other in &self.slots {
            let mut slot = hold(&other.0);
            if slot.is_none() {
                *slot = Some(scan);
                return;
            }
        }
        // every scan came from a slot, so one is always empty here
    }
}
