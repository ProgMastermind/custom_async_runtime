//! custom-async-runtime
//!
//! A minimal async runtime built from first principles.
//! It demonstrates a `Delay` future, per-task `Waker`s built
//! from `RawWakerVTable`, a single-threaded `Executor` with `spawn` and
//! `JoinHandle`, and a `block_on` that returns the root future's output
//! while also driving spawned tasks.

use std::cell::RefCell;
use std::future::Future;
use std::mem::ManuallyDrop;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};
use std::thread;
use std::time::{Duration, Instant};

// ============= Delay future =============

/// A future that completes after a fixed duration.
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

// ============= Waker utilities =============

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

// ============= Oneshot channel for JoinHandle =============

struct OneshotShared<T> {
    value: Option<Box<T>>,
    waker: Option<Waker>,
    sender_alive: bool,
}

impl<T> OneshotShared<T> {
    fn new() -> Self {
        Self {
            value: None,
            waker: None,
            sender_alive: true,
        }
    }
}

struct OneshotSender<T> {
    shared: Arc<Mutex<OneshotShared<T>>>,
}

impl<T> OneshotSender<T> {
    fn send(self, value: T) {
        let mut guard = self.shared.lock().unwrap();
        guard.value = Some(Box::new(value));
        if let Some(waker) = guard.waker.take() {
            waker.wake();
        }
    }
}

impl<T> Drop for OneshotSender<T> {
    fn drop(&mut self) {
        let mut guard = self.shared.lock().unwrap();
        guard.sender_alive = false;
        if let Some(waker) = guard.waker.take() {
            waker.wake();
        }
    }
}

struct OneshotReceiver<T> {
    shared: Arc<Mutex<OneshotShared<T>>>,
}

impl<T> Future for OneshotReceiver<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let mut guard = this.shared.lock().unwrap();
        if let Some(value) = guard.value.take() {
            return Poll::Ready(*value);
        }
        if !guard.sender_alive {
            panic!("oneshot sender dropped without sending");
        }
        guard.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

/// A handle that awaits the result of a spawned task.
pub struct JoinHandle<T> {
    receiver: OneshotReceiver<T>,
}

impl<T> Future for JoinHandle<T> {
    type Output = T;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        Pin::new(&mut this.receiver).poll(cx)
    }
}

fn oneshot<T>() -> (OneshotSender<T>, OneshotReceiver<T>) {
    let shared = Arc::new(Mutex::new(OneshotShared::new()));
    let tx = OneshotSender {
        shared: Arc::clone(&shared),
    };
    let rx = OneshotReceiver { shared };
    (tx, rx)
}

// ============= Executor =============

type BoxFuture = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

struct Task {
    future: Mutex<BoxFuture>,
    sender: mpsc::Sender<Arc<Task>>,
    tasks_pending: Arc<AtomicUsize>,
    completed: AtomicBool,
    executor_thread: thread::Thread,
}

impl Task {
    fn waker(self: &Arc<Self>) -> Waker {
        let raw = RawWaker::new(Arc::into_raw(Arc::clone(self)) as *const (), &TASK_VTABLE);
        // SAFETY: the task vtable correctly handles the Arc<Task> pointer.
        unsafe { Waker::from_raw(raw) }
    }

    fn wake(self: &Arc<Self>) {
        // Re-queue the task and wake the executor thread. If the executor has
        // shut down, the send will fail and the task will be dropped.
        let _ = self.sender.send(Arc::clone(self));
        self.executor_thread.unpark();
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
    arc.wake();
}

unsafe fn task_wake_by_ref_raw(data: *const ()) {
    let arc = ManuallyDrop::new(unsafe { Arc::from_raw(data as *const Task) });
    arc.wake();
}

unsafe fn task_drop_raw(data: *const ()) {
    let _ = unsafe { Arc::from_raw(data as *const Task) };
}

static TASK_VTABLE: RawWakerVTable =
    RawWakerVTable::new(task_clone_raw, task_wake_raw, task_wake_by_ref_raw, task_drop_raw);

/// A single-threaded executor that polls a ready queue of tasks.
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

    /// Spawn a new task onto the executor, returning a [`JoinHandle`] for its
    /// output.
    pub fn spawn<F>(&self, future: F) -> JoinHandle<F::Output>
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        self.tasks_pending.fetch_add(1, Ordering::Relaxed);

        let (tx, rx) = oneshot();
        let wrapped = async move {
            let output = future.await;
            tx.send(output);
        };

        let task = Arc::new(Task {
            future: Mutex::new(Box::pin(wrapped)),
            sender: self.sender.clone(),
            tasks_pending: Arc::clone(&self.tasks_pending),
            completed: AtomicBool::new(false),
            executor_thread: thread::current(),
        });

        self.sender.send(task).unwrap();
        // Wake the executor in case it is already running and parked.
        thread::current().unpark();

        JoinHandle { receiver: rx }
    }

    /// Block the current thread on `future`, returning its output, while also
    /// driving any spawned tasks to completion.
    pub fn block_on<F>(&self, future: F) -> F::Output
    where
        F: Future + 'static,
    {
        let mut root = Box::pin(future);
        let wake_data = WakeData::new();
        let root_waker = waker_from_arc(Arc::clone(&wake_data));
        let mut root_cx = Context::from_waker(&root_waker);
        let mut root_output: Option<F::Output> = None;

        loop {
            // Drain all tasks that have become ready.
            while let Ok(task) = self.receiver.try_recv() {
                self.poll_task(&task);
            }

            // Poll the root future if it isn't done.
            if root_output.is_none() {
                match root.as_mut().poll(&mut root_cx) {
                    Poll::Ready(value) => root_output = Some(value),
                    Poll::Pending => {}
                }
            }

            // Once the root future is done and every spawned task is fully
            // dropped, we can return.
            if root_output.is_some() && self.tasks_pending.load(Ordering::Acquire) == 0 {
                return root_output.unwrap();
            }

            // If the root future is still pending and it has been woken since
            // the last poll, loop immediately; otherwise park the thread until
            // a task or the root waker wakes us.
            if root_output.is_none() {
                if wake_data.woken.swap(false, Ordering::Acquire) {
                    continue;
                }
            }

            thread::park();
        }
    }

    /// Run until all spawned tasks have completed.
    pub fn run(&self) {
        while self.tasks_pending.load(Ordering::Acquire) > 0 {
            while let Ok(task) = self.receiver.try_recv() {
                self.poll_task(&task);
            }
            if self.tasks_pending.load(Ordering::Acquire) == 0 {
                break;
            }
            thread::park();
        }
    }

    fn poll_task(&self, task: &Arc<Task>) {
        // Stale wake: the task has already completed.
        if task.completed.swap(true, Ordering::Acquire) {
            return;
        }

        let waker = task.waker();
        let mut cx = Context::from_waker(&waker);
        let mut future = task.future.lock().unwrap();

        match future.as_mut().poll(&mut cx) {
            Poll::Ready(()) => {}
            Poll::Pending => {
                task.completed.store(false, Ordering::Release);
            }
        }
    }
}
