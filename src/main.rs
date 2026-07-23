//custom_async_runtime

use std::cell::RefCell;
use std::future::Future;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};
use std::thread;
use std::time::{Duration, Instant};

// ---------------------------------------------------------------------------
// Waker data shared between the executor and spawned wake-up threads.
//
// The Waker needs to be 'static and Send + Sync. We keep the unpark target
// thread inside an Arc so the Waker can outlive block_on as long as clones
// exist, and so every `wake()` is a safe memory operation.
// ---------------------------------------------------------------------------

struct WakeData {
    woken: AtomicBool,
    thread: thread::Thread,
}

impl WakeData {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            woken: AtomicBool::new(false),
            thread: thread::current(),
        })
    }

    fn wake(&self) {
        self.woken.store(true, Ordering::Release);
        self.thread.unpark();
    }
}

unsafe fn clone_raw(data: *const ()) -> RawWaker {
    let arc = ManuallyDrop::new(unsafe { Arc::from_raw(data as *const WakeData) });
    let cloned = Arc::into_raw(Arc::clone(&arc)) as *const ();
    RawWaker::new(cloned, &VTABLE)
}

unsafe fn wake_raw(data: *const ()) {
    let arc = unsafe { Arc::from_raw(data as *const WakeData) };
    arc.wake();
    // arc is dropped here, decrementing the reference count.
}

unsafe fn wake_by_ref_raw(data: *const ()) {
    let arc = ManuallyDrop::new(unsafe { Arc::from_raw(data as *const WakeData) });
    arc.wake();
    // arc is *not* dropped because wake_by_ref is a borrow.
}

unsafe fn drop_raw(data: *const ()) {
    let _ = unsafe { Arc::from_raw(data as *const WakeData) };
    // reconstructed Arc is dropped, freeing the allocation when count reaches 0.
}

static VTABLE: RawWakerVTable =
    RawWakerVTable::new(clone_raw, wake_raw, wake_by_ref_raw, drop_raw);


fn waker_from_arc(data: Arc<WakeData>) -> Waker {
    let raw = RawWaker::new(Arc::into_raw(data) as *const (), &VTABLE);
    // SAFETY: the vtable correctly handles the Arc<WakeData> pointer.
    unsafe { Waker::from_raw(raw) }
}

// ---------------------------------------------------------------------------
// Delay: a custom Future that completes after a fixed duration.
//
// On the first Pending poll it spawns a thread that sleeps until the deadline
// then calls Waker::wake(). That wake unparks block_on, which polls again.
// ---------------------------------------------------------------------------

pub struct Delay {
    when: Instant,
    thread: RefCell<Option<thread::JoinHandle<()>>>,
}

impl Delay {
    pub fn new(duration: Duration) -> Self {
        Self {
            when: Instant::now() + duration,
            thread: RefCell::new(None),
        }
    }
}

impl Future for Delay {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if Instant::now() >= self.when {
            return Poll::Ready(());
        }

        let this = self.get_mut();
        let mut thread = this.thread.borrow_mut();
        if thread.is_none() {
            let when = this.when;
            let waker = cx.waker().clone();
            *thread = Some(thread::spawn(move || {
                let now = Instant::now();
                if when > now {
                    thread::sleep(when - now);
                }
                waker.wake();
            }));
        }

        Poll::Pending
    }
}

// ---------------------------------------------------------------------------
// block_on: run a single Future to completion on the current thread.
//
// We create a Waker that owns an Arc<WakeData>. When a future (or a thread
// it spawned) calls waker.wake(), it sets a flag and unparks this thread.
// ---------------------------------------------------------------------------

pub fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = Box::pin(future);
    let data = WakeData::new();
    let waker = waker_from_arc(Arc::clone(&data));
    let mut cx = Context::from_waker(&waker);

    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(value) => return value,
            Poll::Pending => {
                // Only park if no wake happened since the last poll. This prevents
                // losing a wake that arrived before we reached thread::park.
                if !data.woken.swap(false, Ordering::Acquire) {
                    thread::park();
                }
            }
        }
    }
}

fn main() {
    println!("before delay");
    block_on(Delay::new(Duration::from_secs(2)));
    println!("after delay");
}
