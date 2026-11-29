use std::panic::{self, AssertUnwindSafe};
use std::thread;
use std::time::Duration;

use reel::pool::*;
use reel_sim::wait::wait_until;

// an item goes back after use, also when the work panics
#[test]
fn item_returns() {
    let pool = Pool::new(vec![1_u32]);

    assert_eq!(pool.with(|item| *item + 1), 2);
    let outcome = panic::catch_unwind(AssertUnwindSafe(|| pool.with(|_item| panic!("failed work"))));

    assert!(outcome.is_err());
    assert_eq!(pool.with(|item| *item), 1);
}

// a caller in the queue wakes for an item handed back, and a running caller may take one ahead of it while it sleeps
#[test]
fn queued_caller_gets_through() {
    let pool = Pool::new(vec![0_u32]);
    let item = pool.take();

    thread::scope(|scope| {
        let waiter = scope.spawn(|| pool.with(|item| *item));
        wait_until(|| pool.waiting() > 0, "no taker waited");

        pool.give_back(item);
        assert_eq!(waiter.join().expect("join"), 0);
    });
    assert_eq!(pool.waiting(), 0);
    assert_eq!(pool.free_count(), 1);
}

// several callers in line each get an item, also when more than one comes free at once
#[test]
fn queue_drains() {
    let pool = Pool::new(vec![0_u32, 1]);
    let first = pool.take();
    let second = pool.take();

    thread::scope(|scope| {
        let waiters: Vec<_> = (0..4).map(|_thread| scope.spawn(|| pool.with(|item| *item))).collect();
        wait_until(|| pool.waiting() >= 4, "four takers never waited");

        pool.give_back(first);
        pool.give_back(second);

        for waiter in waiters {
            assert!(waiter.join().expect("join") < 2);
        }
    });
    assert_eq!(pool.waiting(), 0);
}

// a caller who needs several waits in line without holding any, and gets them all at once
#[test]
fn many_at_once() {
    let pool = Pool::new(vec![0_u32, 1, 2]);
    let first = pool.take();
    let second = pool.take();

    thread::scope(|scope| {
        let waiter = scope.spawn(|| {
            let mut items = Vec::with_capacity(3);
            pool.take_many(3, &mut items);
            let count = items.len();
            pool.give_back_all(&mut items);
            count
        });
        wait_until(|| pool.waiting() > 0, "no taker waited");

        pool.give_back(first);
        pool.give_back(second);

        assert_eq!(waiter.join().expect("join"), 3);
    });
    assert_eq!(pool.waiting(), 0);
}

// real threads taking one and many items through a pool too small for them lose no wake and no item
#[test]
fn threads_lose_nothing() {
    const ITEMS: usize = 3;
    const THREADS: usize = 8;
    const ROUNDS: usize = 2_000;
    let pool = Pool::new((0..ITEMS).collect::<Vec<_>>());
    thread::scope(|scope| {
        for thread_index in 0..THREADS {
            let pool = &pool;
            scope.spawn(move || {
                let mut items = Vec::with_capacity(2);
                for round in 0..ROUNDS {
                    if (thread_index + round) % 5 == 0 {
                        pool.take_many(2, &mut items);
                        assert_eq!(items.len(), 2);
                        pool.give_back_all(&mut items);
                    } else {
                        let item = pool.take();
                        pool.give_back(item);
                    }
                }
            });
        }
    });
    let mut left = Vec::new();
    pool.take_many(ITEMS, &mut left);
    left.sort_unstable();
    assert_eq!(left, (0..ITEMS).collect::<Vec<_>>());
}

// many more threads than items, each holding its item a moment so a line forms, all get through and lose no item
#[test]
fn crowd_wakes_its_own() {
    const ITEMS: usize = 8;
    const THREADS: usize = 64;
    const ROUNDS: usize = 200;
    const HOLD_MICROS: u64 = 20;
    let pool = Pool::new((0..ITEMS).collect::<Vec<_>>());
    thread::scope(|scope| {
        for _thread in 0..THREADS {
            let pool = &pool;
            scope.spawn(move || {
                for _round in 0..ROUNDS {
                    let item = pool.take();
                    thread::sleep(Duration::from_micros(HOLD_MICROS));
                    pool.give_back(item);
                }
            });
        }
    });
    let (waits, wakes) = (pool.waits(), pool.wakes());
    println!("{waits} waits, {wakes} wakes");
    assert_eq!(pool.free_count(), ITEMS);
}

// a caller who needs four waits behind single takers and gets all four
#[test]
fn many_behind_singles() {
    const ITEMS: usize = 4;
    let pool = Pool::new((0..ITEMS).collect::<Vec<_>>());
    let held: Vec<_> = (0..ITEMS).map(|_item| pool.take()).collect();
    thread::scope(|scope| {
        let singles: Vec<_> = (0..3).map(|_thread| scope.spawn(|| pool.with(|item| *item))).collect();
        wait_until(|| pool.waiting() >= 3, "the single takers never waited");
        let many = scope.spawn(|| {
            let mut items = Vec::with_capacity(ITEMS);
            pool.take_many(ITEMS, &mut items);
            let count = items.len();
            pool.give_back_all(&mut items);
            count
        });
        wait_until(|| pool.waiting() >= 4, "the many taker never waited");
        for item in held {
            pool.give_back(item);
        }
        for single in singles {
            assert!(single.join().expect("join") < ITEMS);
        }
        assert_eq!(many.join().expect("join"), ITEMS);
    });
    assert_eq!(pool.waiting(), 0);
}

// more waiters than wake lines share lines and still all get through
#[test]
fn waiters_past_the_lines() {
    let pool = Pool::new(vec![0_u32]);
    let item = pool.take();
    let waiters = WAKE_LINES + 8;
    thread::scope(|scope| {
        let threads: Vec<_> = (0..waiters).map(|_thread| scope.spawn(|| pool.with(|item| *item))).collect();
        wait_until(|| pool.waiting() >= waiters as u64, "the waiters never all queued");
        pool.give_back(item);
        for thread in threads {
            assert_eq!(thread.join().expect("join"), 0);
        }
    });
    assert_eq!(pool.waiting(), 0);
}

// a caller asleep in line gets an item soon, while another caller takes and gives one back with no pause
#[test]
fn sleeper_is_not_passed_over() {
    const RUN: Duration = Duration::from_secs(1);
    const MOST_WAIT: Duration = Duration::from_millis(50);
    const HOLD: Duration = Duration::from_micros(50);
    let pool = Pool::new(vec![0_u32]);
    let is_done = std::sync::atomic::AtomicBool::new(false);
    thread::scope(|scope| {
        scope.spawn(|| {
            let start = std::time::Instant::now();
            while start.elapsed() < RUN && !is_done.load(std::sync::atomic::Ordering::Relaxed) {
                let item = pool.take();
                // a busy reader holds its item a while, so the item is free only between its give and its next take
                let held = std::time::Instant::now();
                while held.elapsed() < HOLD {
                    std::hint::spin_loop();
                }
                pool.give_back(item);
            }
        });
        thread::sleep(Duration::from_millis(10));
        let start = std::time::Instant::now();
        let item = pool.take();
        let waited = start.elapsed();
        pool.give_back(item);
        is_done.store(true, std::sync::atomic::Ordering::Relaxed);
        assert!(waited < MOST_WAIT, "the sleeper waited {waited:?} behind a busy caller");
        assert!(pool.passes() <= 1, "the sleeper was passed over {} times", pool.passes());
    });
}

// a pool keeps the larger of its last two windows' peaks and one spare, so a burst every other window finds its items ready, and two
// quiet windows in a row send the rest away
#[test]
fn quiet_windows_send_items_away_past_two_peaks() {
    let pool = Pool::new((0..4).map(|_item| vec![0_u8; 64 * 1024]).collect::<Vec<_>>());
    let mut items = Vec::new();
    pool.take_many(3, &mut items);
    pool.give_back_all(&mut items);
    assert_eq!(pool.step_idle(true).given, 0, "the window that used three gave items back");
    assert_eq!(pool.away_count(), 0);
    assert_eq!(pool.step_idle(true).given, 0, "a quiet window right after a busy one gave items back");
    assert_eq!(pool.away_count(), 0);
    assert!(pool.step_idle(true).given > 0, "two quiet windows kept every item");
    assert_eq!(pool.away_count(), 3, "two quiet windows kept more than one spare");
    let brought = pool.step_idle(false);
    assert_eq!(brought.brought, 0, "nothing asked, and items came back");
}

// the one ready item is out and the rest are away. A take asks as the store's takes do: it reads the buffers line, checks, wakes the
// job and waits on the line for at most SLOT_WAIT. Once the take sleeps, another caller hands its item back and no job runs, and the
// take comes back well inside the wait
#[test]
fn a_sleeping_take_wakes_on_an_item_handed_back() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use reel::engine::reports::SLOT_WAIT;
    use reel::io::wake_line::WakeLine;

    let mut slow = 0;
    for _round in 0..SLEEPING_TAKES {
        let pool = Pool::new((0..2).map(|_item| vec![0_u8; 64 * 1024]).collect::<Vec<_>>());
        for _window in 0..3 {
            let _moves = pool.step_idle(true);
        }
        assert_eq!(pool.away_count(), 1, "the quiet windows left no item away");
        let line = Arc::new(WakeLine::new());
        let sleeps = Arc::new(AtomicU64::new(0));
        let wake: ShortWait = {
            let (line, sleeps) = (Arc::clone(&line), Arc::clone(&sleeps));
            Arc::new(move |is_served: &dyn Fn() -> bool| {
                let seen = line.seen();
                if is_served() {
                    return;
                }
                sleeps.fetch_add(1, Ordering::AcqRel);
                line.wait(seen, SLOT_WAIT);
            })
        };
        let on_put: ShortWait = {
            let line = Arc::clone(&line);
            Arc::new(move |_is_served: &dyn Fn() -> bool| line.wake())
        };
        pool.set_on_short(wake, on_put);
        let held = pool.take();
        thread::scope(|scope| {
            let taker = scope.spawn(|| {
                let item = pool.take();
                let done = std::time::Instant::now();
                pool.give_back(item);
                done
            });
            wait_until(|| sleeps.load(Ordering::Acquire) > 0, "the take never slept");
            // the take is on its way into the line's wait, and a millisecond is far more than it needs to get there
            thread::sleep(Duration::from_millis(1));
            let put_at = std::time::Instant::now();
            pool.give_back(held);
            let done = taker.join().expect("taker");
            if done.saturating_duration_since(put_at) > SLOT_WAIT / 4 {
                slow += 1;
            }
        });
    }
    // a loaded host can hold a woken thread off the CPU past the bar now and then, and with no wake on a put every round is slow
    assert!(slow <= SLEEPING_TAKES / 5, "{slow} of {SLEEPING_TAKES} takes slept on past an item handed back");
}

// rounds of a take asleep on the job when an item comes back
const SLEEPING_TAKES: u32 = 50;

// a buffer whose ends share pages with live neighbours goes back to the kernel and comes back, and the neighbours' bytes stay as
// they were: the take-back brings the buffer's pages in without writing a byte outside it, on every OS
#[test]
fn a_buffer_taken_back_leaves_its_neighbours_bytes() {
    let page = reel::region::page_bytes();
    let mut memory = vec![0xAB_u8; page * 5];
    let base = memory.as_mut_ptr();
    // a page boundary inside the vec, with neighbour bytes on both sides of the buffer in the pages its ends share
    let boundary = (base as usize).next_multiple_of(page) - base as usize;
    let (start, length) = (boundary + 100, 2 * page);
    // SAFETY: start and start + length lie inside the vec, which this test alone holds
    let buffer = unsafe { base.add(start) };
    let _given = reel::pool_room::give_back_buffer(buffer, length);
    reel::pool_room::take_back_buffer(buffer, length);
    memory[start..start + length].fill(1);
    let before = &memory[boundary..start];
    let after = &memory[start + length..(start + length).next_multiple_of(page).min(memory.len())];
    assert!(before.iter().chain(after).all(|byte| *byte == 0xAB), "a take-back wrote into the bytes its buffer's pages share with neighbours");
}

// probe: the scan in a caller's own slot is gone, as the reserve job's sweep leaves it when it passes that slot, so the caller takes
// one from another slot. Given back, that scan must sit in the caller's own slot, so the next take finds it at the first look. Left
// where it was found, every later take walks the slots between, a lock each
#[test]
fn probe_a_scan_taken_from_another_slot_comes_home() {
    use reel::engine::caller_activity::thread_slot;
    use reel::engine::scan_pool::ScanPool;
    use reel::engine::scan_state::ScanState;

    let pool = ScanPool::new((0..8).map(|_scan| ScanState::new(8, 2)).collect());
    let home = thread_slot() % pool.len();
    let own = pool.take().expect("the caller's own scan");
    assert_eq!(own.pool_slot, home, "the first take came from another slot");
    // with its own scan away the caller takes the next one, uses it and gives it back
    let other = pool.take().expect("a scan from another slot");
    pool.give_back(other);
    let again = pool.take().expect("the scan given back");
    let walked = (again.pool_slot + pool.len() - home) % pool.len();
    assert_eq!(walked, 0, "the scan given back sits {walked} slots past the caller's own, so every take walks that far");
    pool.give_back(again);
    pool.give_back(own);
}
