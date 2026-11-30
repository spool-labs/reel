//! Holds a starved scan step takes on a directory: a held try sees one list, and a waiting publish goes first

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use reel::segment::step_holds::{MOST_PUBLISH_WAIT, StepHolds};

const STEPPERS: usize = 4;
const TRIES: usize = 300;
const TRY_TIME: Duration = Duration::from_millis(1);
const PUBLISH_EVERY: Duration = Duration::from_micros(100);

// under a publisher far faster than a try, every held try sees one generation from its first look to its second, while steppers
// keep taking holds back to back the publisher waits out no more than the tries running when it came, and it keeps publishing
#[test]
fn held_tries_see_one_list_and_a_waiting_publish_goes_first() {
    let holds = StepHolds::default();
    let generation = AtomicU64::new(0);
    let is_done = AtomicBool::new(false);
    let (moved, unheld, longest_wait, publishes) = (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));
    let longest_try = AtomicU64::new(0);
    // when the last held try let go, from the test's start, so a publish counts only the time holds kept it out and leaves out
    // its own time off the CPU after the last one went
    let base = Instant::now();
    let last_release = AtomicU64::new(0);
    // a publish that waited out the cap swaps in under a held try by design, so the try it moved is counted against it
    let capped = AtomicU64::new(0);
    thread::scope(|scope| {
        scope.spawn(|| {
            while !is_done.load(Ordering::Acquire) {
                let asked = base.elapsed().as_nanos() as u64;
                let (turn, waited) = holds.wait_to_publish();
                // no hold starts while the turn is held, so every release counted here is of a try that held while it waited
                let held_out = last_release.load(Ordering::Acquire).saturating_sub(asked).min(waited.as_nanos() as u64);
                generation.fetch_add(1, Ordering::AcqRel);
                drop(turn);
                longest_wait.fetch_max(held_out, Ordering::Relaxed);
                if waited >= MOST_PUBLISH_WAIT {
                    capped.fetch_add(1, Ordering::Relaxed);
                }
                publishes.fetch_add(1, Ordering::Relaxed);
                thread::sleep(PUBLISH_EVERY);
            }
        });
        let steppers: Vec<_> = (0..STEPPERS).map(|_stepper| scope.spawn(|| {
            let mut held = 0;
            while held < TRIES {
                // the hold's time runs from before it is taken to after it goes, so a stepper off the CPU at either end counts
                let holding = Instant::now();
                let Some(guard) = holds.hold_try() else {
                    // a refused hold counts itself and lets go, and a stepper off the CPU between the two keeps the publish waiting
                    longest_try.fetch_max(holding.elapsed().as_nanos() as u64, Ordering::Relaxed);
                    unheld.fetch_add(1, Ordering::Relaxed);
                    thread::yield_now();
                    continue;
                };
                let first = generation.load(Ordering::Acquire);
                let started = Instant::now();
                while started.elapsed() < TRY_TIME {
                    std::hint::spin_loop();
                }
                if generation.load(Ordering::Acquire) != first {
                    moved.fetch_add(1, Ordering::Relaxed);
                }
                // the time goes in before the hold lets go, so the publish the release lets through reads it
                last_release.fetch_max(base.elapsed().as_nanos() as u64, Ordering::AcqRel);
                drop(guard);
                longest_try.fetch_max(holding.elapsed().as_nanos() as u64, Ordering::Relaxed);
                held += 1;
            }
        })).collect();
        for stepper in steppers {
            stepper.join().expect("stepper");
        }
        is_done.store(true, Ordering::Release);
    });
    let longest = Duration::from_nanos(longest_wait.load(Ordering::Relaxed));
    let longest_held = Duration::from_nanos(longest_try.load(Ordering::Relaxed));
    let published = publishes.load(Ordering::Relaxed);
    println!("held tries moved {}, tries a waiting publish ran unheld {}, publishes {published}, longest time holds kept a publish out {longest:?}, longest held try {longest_held:?}", moved.load(Ordering::Relaxed), unheld.load(Ordering::Relaxed));
    // each capped publish may move the tries held while it waited, one per stepper at most
    let (moved, capped) = (moved.load(Ordering::Relaxed), capped.load(Ordering::Relaxed));
    assert!(moved <= capped * STEPPERS as u64, "{moved} held tries saw a publish between their looks, with {capped} publishes at the cap");
    // a publish waits out the steppers inside a hold when it came. One that holds kept out past half the cap and past twice the
    // longest stay inside a hold had new holds start after it came
    assert!(
        longest < MOST_PUBLISH_WAIT / 2 || longest <= longest_held * 2 + TRY_TIME,
        "holds kept a publish out {longest:?}, past half the cap and past the longest stay in a hold {longest_held:?}, so holds kept starting after it came"
    );
    assert!(longest < MOST_PUBLISH_WAIT || longest_held >= MOST_PUBLISH_WAIT, "holds kept a publish out the whole cap with no held try that long, so new holds kept it out");
    // each publish waits out at most the tries running when it came, so the publisher keeps pace with the steppers' tries
    assert!(published as usize >= TRIES / 2, "the publisher made {published} publishes beside {TRIES} held tries a stepper");
}
