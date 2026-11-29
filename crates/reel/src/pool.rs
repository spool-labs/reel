//! Fixed buffers shared by every thread: a caller takes one or waits

use std::cell::Cell;
use std::collections::VecDeque;
use std::hint::black_box;
use std::mem::{self, MaybeUninit};
use std::ops::{Deref, DerefMut};
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering, fence};
use std::sync::{Condvar, Mutex, MutexGuard, OnceLock};

use reel_core::units::ByteCount;

use crate::guard::hold;

/// The byte a pool is first written with, which is not zero so the writes happen
pub const TOUCH_BYTE: u8 = 0xA5;

/// Wake lines a pool keeps: a waiter sleeps on its ticket's line and a wake reaches the line of the ticket being served, so a
/// returned item wakes the caller it is for and, up to this many waiters, no other
pub const WAKE_LINES: usize = 64;

/// Waits a take makes for the job to bring items back, each as long as the store's short wait, before it waits in line
pub const MOST_ASKS: usize = 100;

/// Threads take their first look at slots in the order they first came to any pool
static NEXT_THREAD: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static THREAD_NUMBER: Cell<Option<usize>> = const { Cell::new(None) };
}

/// Read this thread's number, which spreads threads over a pool's slots
pub fn thread_number() -> usize {
    THREAD_NUMBER.with(|cell| {
        cell.get().unwrap_or_else(|| {
            let number = NEXT_THREAD.fetch_add(1, Ordering::Relaxed);
            cell.set(Some(number));
            number
        })
    })
}

/// A fixed set of items, each owned by its user while in use so no lock spans a read. A thread looks first at its own slot, so
/// readers don't share a lock or a cache line. Once every item is out callers wait in line, and a running caller takes a free item
/// ahead of them unless a caller who needs several is waiting. A caller who finds an item free never sleeps or wakes anyone
#[derive(Debug)]
pub struct Pool<Item> {
    slots: Vec<PoolSlot<Item>>,
    line: Mutex<PoolLine>,
    queued: AtomicU64,
    freed: Vec<Condvar>,
    free: AtomicUsize,
    many_waiting: AtomicU64,
    /// Heads of the line that woke and found every item taken ahead of them, which shut the fast path until they are served
    passed_heads: AtomicU64,
    passes: AtomicU64,
    wakes: AtomicU64,
    waits: AtomicU64,
    /// Items whose pages went back for a quiet spell, which no take sees until the job brings them back
    away: Mutex<Vec<Item>>,
    away_count: AtomicUsize,
    /// Items takes waiting on the job ask for, beyond the ones free, which the job brings back with the callers in line
    asking: AtomicUsize,
    /// The fewest items free since the job last looked, which tells the most a spell had in use
    low_free: AtomicUsize,
    /// The most the window before this one had in use, so a burst every other window keeps its items
    last_peak: AtomicUsize,
    /// What a take that finds too few ready items and some away calls: it asks the job to bring them back and waits once
    on_short: OnceLock<ShortWake>,
    /// What a put calls while a take waits on the job, so an item a caller gives back ends that wait
    on_put: OnceLock<ShortWake>,
    /// How an item away comes back, set at the job's first idle step, for a take whose asks the job never answered
    take_back: OnceLock<fn(&mut Item) -> usize>,
    /// Items takes brought back themselves after the job left their asks unanswered, which a running store never sees
    self_brought: AtomicU64,
    /// Bytes those takes brought back, which the job's next idle step counts as brought
    self_brought_bytes: AtomicU64,
}

/// What a short take calls with its own check: the call reads its wait's count, returns at once when the check passes, and else
/// wakes the job and waits until it or a put moves the count, or a short time passes. The check comes after the count, so an item
/// put back between the take's look and its wait ends the wait
pub type ShortWait = std::sync::Arc<dyn Fn(&dyn Fn() -> bool) + Send + Sync>;

/// The call a pool makes when a take finds too few ready items and some away: it wakes the job and waits until it brings some back,
/// a caller puts one back, or a short time passes, through the store's own wait, so a simulation runs the job meanwhile
pub struct ShortWake(pub ShortWait);

impl std::fmt::Debug for ShortWake {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ShortWake")
    }
}

/// An item whose buffers go back to the kernel while its pool holds it away, and come back on the job's thread. Pooled items
/// are scratch each use writes before it reads, so only what an item keeps between uses has to be forgotten
pub trait IdleItem {
    /// Forget what the item keeps between uses and give its buffers' pages back, and return the bytes given
    fn give_back_pages(&mut self) -> usize;
    /// Bring the pages back into memory on this thread, before a take hands the item out, and return the bytes brought. A
    /// populate the kernel refuses leaves the pages to fault in at their first use
    fn take_back_pages(&mut self) -> usize;
}

/// What a pool's idle step moved: bytes given back and bytes brought back
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct IdleMoves {
    pub given: u64,
    pub brought: u64,
}

/// One item's place, on cache lines of its own
#[derive(Debug)]
#[repr(align(128))]
pub struct PoolSlot<Item> {
    item: Mutex<Option<Item>>,
}

/// The queue of callers waiting for items
#[derive(Debug)]
pub struct PoolLine {
    next_ticket: u64,
    serving: u64,
}

/// An item with no buffers, which a lease leaves in its place as it hands the real one back
pub trait HollowItem {
    /// Build an item that holds nothing
    fn hollow() -> Self;
}

/// An item out of a pool, which goes back however its holder ends, a dropped read included
#[derive(Debug)]
pub struct PoolLease<'pool, Item: HollowItem> {
    pool: &'pool Pool<Item>,
    item: Item,
}

impl<Item: HollowItem> Deref for PoolLease<'_, Item> {
    type Target = Item;

    fn deref(&self) -> &Item {
        &self.item
    }
}

impl<Item: HollowItem> DerefMut for PoolLease<'_, Item> {
    fn deref_mut(&mut self) -> &mut Item {
        &mut self.item
    }
}

impl<Item: HollowItem> Drop for PoolLease<'_, Item> {
    fn drop(&mut self) {
        self.pool.give_back(mem::replace(&mut self.item, Item::hollow()));
    }
}

impl<Item: HollowItem> Pool<Item> {
    /// Take a free item for as long as the lease lives, waiting in line when all are out
    pub fn lease(&self) -> PoolLease<'_, Item> {
        PoolLease { pool: self, item: self.take() }
    }
}

impl<Item> Pool<Item> {
    /// Build a pool from its items
    pub fn new(items: Vec<Item>) -> Self {
        let count = items.len();
        let pool = Self {
            slots: items.into_iter().map(|item| PoolSlot { item: Mutex::new(Some(item)) }).collect(),
            line: Mutex::new(PoolLine { next_ticket: 0, serving: 0 }),
            queued: AtomicU64::new(0),
            freed: (0..WAKE_LINES).map(|_line| Condvar::new()).collect(),
            free: AtomicUsize::new(count),
            many_waiting: AtomicU64::new(0),
            passed_heads: AtomicU64::new(0),
            passes: AtomicU64::new(0),
            wakes: AtomicU64::new(0),
            waits: AtomicU64::new(0),
            away: Mutex::new(touched_room(count)),
            away_count: AtomicUsize::new(0),
            asking: AtomicUsize::new(0),
            low_free: AtomicUsize::new(count),
            last_peak: AtomicUsize::new(0),
            on_short: OnceLock::new(),
            take_back: OnceLock::new(),
            self_brought: AtomicU64::new(0),
            self_brought_bytes: AtomicU64::new(0),
            on_put: OnceLock::new(),
        };
        // some platforms set a lock up at its first use, and that's a job for open
        for slot in &pool.slots {
            drop(hold(&slot.item));
        }
        drop(hold(&pool.line));
        drop(hold(&pool.away));
        for line in &pool.freed {
            line.notify_all();
        }
        pool
    }

    /// Add up what the free items hold
    pub fn heap_bytes(&self, measure: fn(&Item) -> ByteCount) -> ByteCount {
        let mut total = 0;
        for slot in &self.slots {
            if let Some(item) = hold(&slot.item).as_ref() {
                total += measure(item).0;
            }
        }
        ByteCount(total)
    }

    /// Count the items the pool holds, free or out
    pub fn item_count(&self) -> usize {
        self.slots.len()
    }

    /// Run a function over every free item, each under its slot's lock, for a job that changes what they hold in place
    pub fn visit_free(&self, mut visit: impl FnMut(&mut Item)) {
        for slot in &self.slots {
            if let Some(item) = hold(&slot.item).as_mut() {
                visit(item);
            }
        }
    }

    /// Count the takes that found every item out or a line ahead, and queued
    pub fn waits(&self) -> u64 {
        self.waits.load(Ordering::Relaxed)
    }

    /// Count the wake-ups so far, each a system call
    pub fn wakes(&self) -> u64 {
        self.wakes.load(Ordering::Relaxed)
    }

    /// Count the times a head of the line woke and found every item taken ahead of it
    pub fn passes(&self) -> u64 {
        self.passes.load(Ordering::Relaxed)
    }

    /// Wake the caller the line is serving. Passing through the line's lock means a caller past its last look is asleep before
    /// the wake comes
    pub fn wake(&self) {
        let serving = hold(&self.line).serving;
        self.wakes.fetch_add(1, Ordering::Relaxed);
        self.freed[serving as usize % WAKE_LINES].notify_all();
    }

    /// Count the callers in the queue
    pub fn waiting(&self) -> u64 {
        self.queued.load(Ordering::Acquire)
    }

    /// Hand every item in a list back
    pub fn give_back_all(&self, items: &mut Vec<Item>) {
        if items.is_empty() {
            return;
        }
        for item in items.drain(..) {
            self.put(item);
        }
        self.wake_if_waited_for();
    }

    /// Run some work with an item, waiting for one when all are out
    pub fn with<Answer>(&self, work: impl FnOnce(&mut Item) -> Answer) -> Answer {
        let mut item = self.take();

        // a panic in the work must still hand the item back, or the pool would shrink for good and, once every item went, every
        // caller would wait forever. Pooled items are scratch each use writes before it reads, so a half-changed one is safe
        let outcome = panic::catch_unwind(AssertUnwindSafe(|| work(&mut item)));
        self.give_back(item);

        match outcome {
            Ok(answer) => answer,
            Err(payload) => panic::resume_unwind(payload),
        }
    }

    /// Take an item from the first free slot, starting at this thread's own
    pub fn grab(&self) -> Option<Item> {
        let start = thread_number();
        for offset in 0..self.slots.len() {
            let slot = &self.slots[(start + offset) % self.slots.len()];
            if let Ok(mut held) = slot.item.try_lock()
                && let Some(item) = held.take()
            {
                let left = self.free.fetch_sub(1, Ordering::AcqRel).saturating_sub(1);
                // a plain read keeps the shared line clean while the count stays over the low mark
                if left < self.low_free.load(Ordering::Relaxed) {
                    self.low_free.fetch_min(left, Ordering::Relaxed);
                }
                return Some(item);
            }
        }
        None
    }

    /// Set what a take calls when too few items are ready and some are away, and what a put calls while one waits
    pub fn set_on_short(&self, wake: ShortWait, on_put: ShortWait) {
        let _set = self.on_short.set(ShortWake(wake));
        let _set = self.on_put.set(ShortWake(on_put));
    }

    /// Wait for the job to bring items back while fewer than a take needs are free and some are away. The wait is bounded, and a
    /// take past it waits in line as it would for items out
    fn ask_back(&self, count: usize) {
        let Some(wake) = self.on_short.get() else {
            return;
        };
        if self.away_count.load(Ordering::Acquire) == 0 {
            return;
        }
        self.asking.fetch_add(count, Ordering::AcqRel);
        let is_served = || self.away_count.load(Ordering::Acquire) == 0 || self.free_count() >= count;
        for _ask in 0..MOST_ASKS {
            if is_served() {
                break;
            }
            (wake.0)(&is_served);
        }
        self.asking.fetch_sub(count, Ordering::AcqRel);
        // a job that can't run, a stopping store's or a simulation's that runs no job inside a wait, never answers, and the take
        // brings what it lacks back itself so it never waits in line for items no one returns
        let Some(take_back) = self.take_back.get() else {
            return;
        };
        let mut away = hold(&self.away);
        while self.free_count() < count
            && let Some(mut item) = away.pop()
        {
            let brought = take_back(&mut item);
            self.self_brought.fetch_add(1, Ordering::Relaxed);
            self.self_brought_bytes.fetch_add(brought as u64, Ordering::AcqRel);
            self.put(item);
        }
        self.away_count.store(away.len(), Ordering::Release);
    }

    /// Count the items takes brought back themselves since open
    pub fn self_brought(&self) -> u64 {
        self.self_brought.load(Ordering::Relaxed)
    }

    /// Count the items away for a quiet spell
    pub fn away_count(&self) -> usize {
        self.away_count.load(Ordering::Acquire)
    }

    /// Put an item in the first empty slot, which exists since every item has one
    pub fn put(&self, item: Item) {
        let start = thread_number();
        let mut item = Some(item);
        loop {
            for offset in 0..self.slots.len() {
                let slot = &self.slots[(start + offset) % self.slots.len()];
                if let Ok(mut held) = slot.item.try_lock()
                    && held.is_none()
                {
                    *held = item.take();
                    self.free.fetch_add(1, Ordering::AcqRel);
                    drop(held);
                    // a take waiting on the job for an item ends its wait on this one
                    if self.asking.load(Ordering::Acquire) > 0
                        && let Some(wake) = self.on_put.get()
                    {
                        (wake.0)(&|| true);
                    }
                    return;
                }
            }
            // a slot frees once another put or take lets go of its lock, which takes nanoseconds
            std::hint::spin_loop();
        }
    }

    /// Count the items free right now
    pub fn free_count(&self) -> usize {
        self.free.load(Ordering::Acquire)
    }

    /// Take a free item, waiting in line when all are out. A running caller takes a free item ahead of the sleepers, so a line
    /// that stands costs no sleep a take, and it waits its turn only while a caller who needs several is in line, who would
    /// otherwise never see enough free at once. A head that wakes to find its item taken ahead shuts that way until it is
    /// served, so a sleeper is passed over once and never for as long as others keep taking
    pub fn take(&self) -> Item {
        if self.many_waiting.load(Ordering::Acquire) == 0
            && self.passed_heads.load(Ordering::Acquire) == 0
            && let Some(item) = self.grab()
        {
            return item;
        }
        self.ask_back(1);
        let mut was_passed = false;
        let mut line = self.wait_for(1, &mut was_passed);
        let ticket = line.serving;
        // the head keeps its place until it has an item, so callers who take ahead never push it back
        let item = loop {
            if let Some(item) = self.grab() {
                break item;
            }
            self.mark_passed(&mut was_passed);
            line = self.sleep(line, ticket);
        };
        self.clear_passed(was_passed);
        self.leave_line(line);
        item
    }

    /// Take this many items at once, so nobody holds a part of what they need while they wait for the rest
    pub fn take_many(&self, count: usize, items: &mut Vec<Item>) {
        if count == 0 {
            return;
        }
        self.many_waiting.fetch_add(1, Ordering::AcqRel);
        self.ask_back(count);
        let mut was_passed = false;
        let mut line = self.wait_for(count, &mut was_passed);
        let ticket = line.serving;
        let wanted = items.len() + count;
        while items.len() < wanted {
            match self.grab() {
                Some(item) => items.push(item),
                None => line = self.sleep(line, ticket),
            }
        }
        self.clear_passed(was_passed);
        self.leave_line(line);
        self.many_waiting.fetch_sub(1, Ordering::AcqRel);
    }

    /// Wait until these items are free and nobody who came first is still waiting. A head that wakes to find too few free
    /// was passed over by callers who took ahead, and it marks that once, so they queue behind it until it is served
    pub fn wait_for(&self, count: usize, was_passed: &mut bool) -> MutexGuard<'_, PoolLine> {
        let mut line = hold(&self.line);
        let ticket = line.next_ticket;
        line.next_ticket += 1;
        self.queued.fetch_add(1, Ordering::AcqRel);
        self.waits.fetch_add(1, Ordering::Relaxed);
        // pairs with the fence in `wake_if_waited_for`: this look or that one sees the other's write
        fence(Ordering::SeqCst);
        while line.serving != ticket || self.free_count() < count {
            line = self.sleep(line, ticket);
            if line.serving == ticket && self.free_count() < count {
                self.mark_passed(was_passed);
            }
        }
        line
    }

    /// Shut the way past the line once for a head that found its items taken ahead of it
    pub fn mark_passed(&self, was_passed: &mut bool) {
        if !*was_passed {
            *was_passed = true;
            self.passes.fetch_add(1, Ordering::Relaxed);
            self.passed_heads.fetch_add(1, Ordering::AcqRel);
        }
    }

    /// Open the way past the line again once a passed head has what it waited for
    pub fn clear_passed(&self, was_passed: bool) {
        if was_passed {
            self.passed_heads.fetch_sub(1, Ordering::AcqRel);
        }
    }


    /// Sleep on the ticket's wake line until the next wake
    pub fn sleep<'pool>(&'pool self, line: MutexGuard<'pool, PoolLine>, ticket: u64) -> MutexGuard<'pool, PoolLine> {
        match self.freed[ticket as usize % WAKE_LINES].wait(line) {
            Ok(guard) => guard,
            Err(poisoned) => crate::guard::recover(poisoned),
        }
    }

    /// Pass the line on, waking it only when someone is in it and an item is left for them
    pub fn leave_line(&self, mut line: MutexGuard<'_, PoolLine>) {
        line.serving += 1;
        let left = self.queued.fetch_sub(1, Ordering::AcqRel) - 1;
        drop(line);
        if left > 0 && self.free_count() > 0 {
            self.wake();
        }
    }

    /// Hand an item back, waking the queue only when there is one
    pub fn give_back(&self, item: Item) {
        self.put(item);
        self.wake_if_waited_for();
    }

    /// Wake the queue when someone is in it
    pub fn wake_if_waited_for(&self) {
        fence(Ordering::SeqCst);
        if self.queued.load(Ordering::Acquire) > 0 {
            self.wake();
        }
    }
}

impl IdleItem for crate::record::record_reader::RecordReader {
    fn give_back_pages(&mut self) -> usize {
        Self::give_back_pages(self)
    }

    fn take_back_pages(&mut self) -> usize {
        Self::take_back_pages(self)
    }
}

impl IdleItem for crate::segment::footer_reader::FooterReader {
    fn give_back_pages(&mut self) -> usize {
        Self::give_back_pages(self)
    }

    fn take_back_pages(&mut self) -> usize {
        Self::take_back_pages(self)
    }
}

impl IdleItem for crate::rows::row_group::RowGroupBuffer {
    fn give_back_pages(&mut self) -> usize {
        Self::give_back_pages(self)
    }

    fn take_back_pages(&mut self) -> usize {
        Self::take_back_pages(self)
    }
}

impl<Plain: Copy> IdleItem for Vec<Plain> {
    fn give_back_pages(&mut self) -> usize {
        crate::pool_room::give_back_list(self.as_mut_ptr(), 0, self.capacity())
    }

    fn take_back_pages(&mut self) -> usize {
        crate::pool_room::take_back_whole(self.as_mut_ptr(), self.capacity())
    }
}

impl<Item: IdleItem> Pool<Item> {
    /// Bring items back for callers in line and keep one free while any are away, each one's pages written in on this thread. At a
    /// window's end, send the free items past the most the window had in use and one spare away with their pages given back, and
    /// start the next window
    pub fn step_idle(&self, is_window_end: bool) -> IdleMoves {
        let _set = self.take_back.set(<Item as IdleItem>::take_back_pages);
        let mut moves = IdleMoves { brought: self.self_brought_bytes.swap(0, Ordering::AcqRel), ..IdleMoves::default() };
        let mut away = hold(&self.away);
        let asked = self.queued.load(Ordering::Acquire) as usize + self.asking.load(Ordering::Acquire);
        let wanted = asked.saturating_sub(self.free_count()) + usize::from(self.free_count() == 0);
        let mut brought = 0;
        while brought < wanted
            && let Some(mut item) = away.pop()
        {
            moves.brought += item.take_back_pages() as u64;
            self.put(item);
            brought += 1;
        }
        if brought > 0 {
            self.away_count.store(away.len(), Ordering::Release);
            self.wake_if_waited_for();
        }
        if is_window_end {
            let ready = self.slots.len() - away.len();
            let peak = ready.saturating_sub(self.low_free.load(Ordering::Acquire));
            let keep = (peak.max(self.last_peak.swap(peak, Ordering::AcqRel)) + 1).min(ready);
            for _item in keep..ready {
                let Some(mut item) = self.grab_spare() else {
                    break;
                };
                moves.given += item.give_back_pages() as u64;
                away.push(item);
            }
            self.away_count.store(away.len(), Ordering::Release);
            self.low_free.store(self.free_count(), Ordering::Release);
        }
        moves
    }

    /// Take a free item for the job, leaving the low mark as it is
    fn grab_spare(&self) -> Option<Item> {
        for slot in &self.slots {
            if let Ok(mut held) = slot.item.try_lock()
                && let Some(item) = held.take()
            {
                self.free.fetch_sub(1, Ordering::AcqRel);
                return Some(item);
            }
        }
        None
    }
}

/// Allocate zeroed bytes with every page written
pub fn touched_zeroes(length: usize) -> Vec<u8> {
    touched_filled(length, 0)
}

/// Allocate an empty queue with room for its items and every page of that room written
pub fn touched_queue<Item: Clone>(capacity: usize, filler: Item) -> VecDeque<Item> {
    let mut items = VecDeque::with_capacity(capacity);
    items.resize(capacity, filler);
    black_box(&mut items);
    items.clear();
    items
}

/// Build a buffer of items no clone can make, each from a closure, with every page written so open faults them in
pub fn touched_from<Item>(length: usize, mut make: impl FnMut() -> Item) -> Vec<Item> {
    let mut items: Vec<Item> = Vec::with_capacity(length);
    ask_huge_pages(items.as_mut_ptr(), length);
    // the room has to count as seen, or a compiler can turn the writes into a zeroed allocation
    black_box(items.as_mut_ptr());
    for _item in 0..length {
        items.push(make());
    }
    black_box(items.as_mut_slice());
    items
}

/// Allocate an empty list with room for its items and every page of that room written
pub fn touched_capacity<Item: Clone>(capacity: usize, filler: Item) -> Vec<Item> {
    let mut items: Vec<Item> = Vec::with_capacity(capacity);
    ask_huge_pages(items.as_mut_ptr(), capacity);
    // the room has to count as seen, or a compiler can turn the writes into a zeroed allocation
    black_box(items.as_mut_ptr());
    items.resize(capacity, filler);
    black_box(items.as_mut_slice());
    items.clear();
    items
}

/// Allocate an empty list of items that have no plain value yet, with every page of its room written
pub fn touched_room<Item>(capacity: usize) -> Vec<Item> {
    let mut items: Vec<Item> = Vec::with_capacity(capacity);
    ask_huge_pages(items.as_mut_ptr(), capacity);
    // the pointer counts as seen before the writes, or a compiler can turn them into a zeroed allocation
    black_box(items.as_mut_ptr());
    for slot in items.spare_capacity_mut() {
        *slot = MaybeUninit::zeroed();
    }
    black_box(items.as_mut_ptr());
    items
}

/// Allocate a list of one value with every page written
pub fn touched_filled<Item: Clone>(length: usize, value: Item) -> Vec<Item> {
    let mut items: Vec<Item> = Vec::with_capacity(length);
    ask_huge_pages(items.as_mut_ptr(), length);
    // the pointer counts as seen before the writes, so a compiler can't turn a fill of zeros into a zeroed allocation
    black_box(items.as_mut_ptr());
    items.resize(length, value);
    black_box(items.as_mut_slice());
    items
}

/// Allocate zeroed 64-bit words with every page written. Zeros collected straight into a list can come back as a zeroed
/// allocation the kernel hasn't touched, and its first write faults on a job's thread
pub fn touched_atomics(length: usize) -> Vec<AtomicU64> {
    let mut words: Vec<AtomicU64> = Vec::with_capacity(length);
    black_box(words.as_mut_ptr());
    words.resize_with(length, || AtomicU64::new(u64::MAX));
    for word in &words {
        word.store(0, Ordering::Relaxed);
    }
    black_box(words.as_ptr());
    words
}

/// Bytes of one huge page, and the least room worth asking huge pages for
pub const HUGE_PAGE_BYTES: usize = 2 * 1024 * 1024;

/// Ask the kernel to back a buffer's room with huge pages before anything touches it, so a cache's random reads miss the TLB
/// less. Only whole huge pages inside the room can be huge, and on a system set to never the ask does nothing. A hint: it
/// never fails a buffer
pub fn ask_huge_pages<Item>(room: *mut Item, items: usize) {
    let bytes = items.saturating_mul(size_of::<Item>());
    if bytes < 2 * HUGE_PAGE_BYTES {
        return;
    }
    #[cfg(target_os = "linux")]
    {
        let start = (room as usize).next_multiple_of(HUGE_PAGE_BYTES);
        let end = (room as usize + bytes) / HUGE_PAGE_BYTES * HUGE_PAGE_BYTES;
        if end > start {
            // SAFETY: the range lies inside the room the caller owns, and the advice changes how pages back it, never its bytes
            let _answer = unsafe { libc::madvise(start as *mut libc::c_void, end - start, libc::MADV_HUGEPAGE) };
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _hint = room;
}

/// Read the anonymous memory of this process the kernel backs with huge pages, or nothing where the system doesn't say
pub fn huge_page_bytes() -> Option<ByteCount> {
    let rollup = std::fs::read_to_string("/proc/self/smaps_rollup").ok()?;
    let line = rollup.lines().find(|line| line.starts_with("AnonHugePages:"))?;
    let kib: u64 = line.split_whitespace().nth(1)?.parse().ok()?;
    Some(ByteCount(kib * 1024))
}

/// Grow a list of bytes to a length inside the room it was made with, with no fill, for a read that lands over the new
/// bytes. A list made by `touched_capacity` had every byte of its room written at open, so the bytes it grows into are
/// plain bytes. Past that room it fills with zeros, as a resize does
#[allow(clippy::uninit_vec, reason = "the room was written at open, and a read writes over what it grows into")]
pub fn grow_into_room(bytes: &mut Vec<u8>, length: usize) {
    if length <= bytes.len() {
        bytes.truncate(length);
        return;
    }
    if length > bytes.capacity() {
        bytes.resize(length, 0);
        return;
    }
    // SAFETY: the bytes up to the capacity were written when the room was touched, and a u8 has no invalid value
    unsafe { bytes.set_len(length) };
}
