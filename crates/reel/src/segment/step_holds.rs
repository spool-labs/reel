//! Holds a scan step that keeps losing its list to seals takes on a column's directory for one try
//!
//! A step looks at a column's segments twice, and a seal that publishes between the looks sends it round again. Under a fast enough
//! sealer a step can lose every try. One that has lost many takes a hold for its next try, and a publish waits for the holds out
//! before it swaps its list in. A publish that comes waiting goes first: no new hold starts while it waits, so it waits out the
//! tries already running and no more, and the step that wanted a hold takes one after it. The wait sleeps until the last hold lets
//! go, and comes before the volume's spare list is taken, so other columns' publishes don't queue behind it

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Condvar, Mutex};
use std::time::{Duration, Instant};

use crate::guard::hold;

/// The longest a publish waits for held tries, past which it swaps in anyway and the held steps try again. A try takes far less,
/// so this only bounds a try held up past any read
pub const MOST_PUBLISH_WAIT: Duration = Duration::from_millis(50);

/// The holds on one column's directory and the publishes waiting on them
#[derive(Debug, Default)]
pub struct StepHolds {
    holders: AtomicU32,
    /// Publishes waiting or swapping in now, which keep new holds out
    publishing: AtomicU32,
    /// Taken around a check of the holders and around the last hold's wake, so a wake never falls between a publish's check and sleep
    line: Mutex<()>,
    freed: Condvar,
}

impl StepHolds {
    /// Take a hold for one try, unless a publish is waiting: then the try runs unheld and the publish goes first. Say whether held
    pub fn hold(&self) -> bool {
        if self.publishing.load(Ordering::SeqCst) > 0 {
            return false;
        }
        self.holders.fetch_add(1, Ordering::SeqCst);
        // a publish that came between the look and the count goes first too
        if self.publishing.load(Ordering::SeqCst) > 0 {
            self.let_go();
            return false;
        }
        true
    }

    /// Let a held try's hold go, and wake a publish waiting on the last one
    pub fn let_go(&self) {
        if self.holders.fetch_sub(1, Ordering::SeqCst) == 1 && self.publishing.load(Ordering::SeqCst) > 0 {
            let _line = hold(&self.line);
            self.freed.notify_all();
        }
    }

    /// Wait for the tries held now to end, keeping new holds out until the turn drops, and return the turn and how long it waited.
    /// The caller swaps its list in while it holds the turn
    pub fn wait_to_publish(&self) -> (PublishTurn<'_>, Duration) {
        self.publishing.fetch_add(1, Ordering::SeqCst);
        let turn = PublishTurn(self);
        let started = Instant::now();
        let mut line = hold(&self.line);
        while self.holders.load(Ordering::SeqCst) > 0 {
            let Some(left) = MOST_PUBLISH_WAIT.checked_sub(started.elapsed()) else {
                break;
            };
            line = self.freed.wait_timeout(line, left).map_or_else(|poisoned| poisoned.into_inner().0, |(line, _timeout)| line);
        }
        drop(line);
        (turn, started.elapsed())
    }

    /// Take a hold for one try as `hold` does, let go when the guard drops
    pub fn hold_try(&self) -> Option<HeldTry<'_>> {
        // the guard exists only for a hold taken, since its drop lets one go
        if self.hold() { Some(HeldTry(self)) } else { None }
    }

    /// Count the tries holding now
    pub fn holders(&self) -> u32 {
        self.holders.load(Ordering::SeqCst)
    }
}

/// A held try, which lets its hold go when it drops, whatever way the try ends
#[derive(Debug)]
pub struct HeldTry<'holds>(&'holds StepHolds);

impl Drop for HeldTry<'_> {
    fn drop(&mut self) {
        self.0.let_go();
    }
}

/// A publish's turn, which keeps new holds out until it drops, once the list is swapped in or the publish gave up
#[derive(Debug)]
pub struct PublishTurn<'holds>(&'holds StepHolds);

impl Drop for PublishTurn<'_> {
    fn drop(&mut self) {
        self.0.publishing.fetch_sub(1, Ordering::SeqCst);
    }
}
