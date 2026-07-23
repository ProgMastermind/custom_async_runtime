//! custom-async-runtime
//!
//! A minimal async runtime built from first principles.

use std::cell::RefCell;
use std::future::Future;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};
use std::thread;
use std::time::{Duration, Instant};

// Part 1: a single-future executor driven by thread parking.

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
}

unsafe fn wake_by_ref_raw(data: *const ()) {
    let arc = ManuallyDrop::new(unsafe { Arc::from_raw(data as *const WakeData) });
    arc.wake();
}

unsafe fn drop_raw(data: *const ()) {
    let _ = unsafe { Arc::from_raw(data as *const WakeData) };
}

static VTABLE: RawWakerVTable =
    RawWakerVTable::new(clone_raw, wake_raw, wake_by_ref_raw, drop_raw);

fn waker_from_arc(data: Arc<WakeData>) -> Waker {
    let raw = RawWaker::new(Arc::into_raw(data) as *const (), &VTABLE);
    // SAFETY: the vtable correctly handles the Arc<WakeData> pointer.
    unsafe { Waker::from_raw(raw) }
}

// Delay: a custom Future that completes after a fixed duration.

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

pub fn block_on<F: Future>(future: F) -> F::Output {
    let mut future = Box::pin(future);
    let data = WakeData::new();
    let waker = waker_from_arc(Arc::clone(&data));
    let mut cx = Context::from_waker(&waker);

    loop {
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(value) => return value,
            Poll::Pending => {
                if !data.woken.swap(false, Ordering::Acquire) {
                    thread::park();
                }
            }
        }
    }
}

// Part 2: a multi-task executor with a ready queue.
//
// Spawning creates a Task and pushes it onto a channel. Each Task owns a
// Waker whose `wake()` re-sends the Task into the channel. The executor loop
// receives ready tasks and polls them until they all complete.

type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

struct Task {
    future: Mutex<BoxFuture>,
    sender: mpsc::Sender<Arc<Task>>,
    tasks_pending: Arc<AtomicUsize>,
    completed: AtomicBool,
}

impl Task {
    fn waker(self: &Arc<Self>) -> Waker {
        let raw = RawWaker::new(Arc::into_raw(Arc::clone(self)) as *const (), &TASK_VTABLE);
        // SAFETY: the task vtable correctly handles the Arc<Task> pointer.
        unsafe { Waker::from_raw(raw) }
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        self.tasks_pending.fetch_sub(1, Ordering::Release);
    }
}

unsafe fn task_clone_raw(data: *const ()) -> RawWaker {
    let arc = ManuallyDrop::new(unsafe { Arc::from_raw(data as *const Task) });
    let cloned = Arc::into_raw(Arc::clone(&arc)) as *const ();
    RawWaker::new(cloned, &TASK_VTABLE)
}

unsafe fn task_wake_raw(data: *const ()) {
    let arc = unsafe { Arc::from_raw(data as *const Task) };
    let _ = arc.sender.send(Arc::clone(&arc));
}

unsafe fn task_wake_by_ref_raw(data: *const ()) {
    let arc = ManuallyDrop::new(unsafe { Arc::from_raw(data as *const Task) });
    let _ = arc.sender.send(Arc::clone(&arc));
}

unsafe fn task_drop_raw(data: *const ()) {
    let _ = unsafe { Arc::from_raw(data as *const Task) };
}

static TASK_VTABLE: RawWakerVTable =
    RawWakerVTable::new(task_clone_raw, task_wake_raw, task_wake_by_ref_raw, task_drop_raw);

pub struct Executor {
    sender: mpsc::Sender<Arc<Task>>,
    receiver: mpsc::Receiver<Arc<Task>>,
    tasks_pending: Arc<AtomicUsize>,
}

impl Executor {
    pub fn new() -> Self {
        let (sender, receiver) = mpsc::channel();
        Self {
            sender,
            receiver,
            tasks_pending: Arc::new(AtomicUsize::new(0)),
        }
    }

    pub fn spawn<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.tasks_pending.fetch_add(1, Ordering::Relaxed);

        let task = Arc::new(Task {
            future: Mutex::new(Box::pin(future)),
            sender: self.sender.clone(),
            tasks_pending: Arc::clone(&self.tasks_pending),
            completed: AtomicBool::new(false),
        });

        self.sender.send(task).unwrap();
    }

    pub fn run(&self) {
        while self.tasks_pending.load(Ordering::Acquire) > 0 {
            match self.receiver.recv_timeout(Duration::from_millis(10)) {
                Ok(task) => {
                    // A stale wake for a task that has already completed.
                    if task.completed.swap(true, Ordering::Acquire) {
                        continue;
                    }

                    let waker = task.waker();
                    let mut cx = Context::from_waker(&waker);
                    let mut future = task.future.lock().unwrap();

                    match future.as_mut().poll(&mut cx) {
                        Poll::Ready(()) => {
                            // Task is done. completed stays true and Drop
                            // will decrement the pending counter.
                        }
                        Poll::Pending => {
                            // Not done yet. Allow future polls.
                            task.completed.store(false, Ordering::Release);
                        }
                    }
                }
                Err(mpsc::RecvTimeoutError::Timeout) => continue,
                Err(mpsc::RecvTimeoutError::Disconnected) => break,
            }
        }
    }
}

fn main() {
    let ex = Executor::new();

    ex.spawn(async {
        Delay::new(Duration::from_secs(1)).await;
        println!("task 1 done");
    });

    ex.spawn(async {
        Delay::new(Duration::from_secs(2)).await;
        println!("task 2 done");
    });

    ex.spawn(async {
        Delay::new(Duration::from_millis(500)).await;
        println!("task 3 done");
    });

    ex.run();
    println!("all tasks done");
}
