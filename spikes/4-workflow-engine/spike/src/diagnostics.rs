use std::{
    fmt,
    fs::File,
    io::{self, Write as _},
    os::fd::{AsFd, BorrowedFd},
    sync::{OnceLock, mpsc},
    thread,
    time::{Duration, Instant},
};

const CAPACITY: usize = 256;
const GRACE: Duration = Duration::from_millis(100);
type Queue = mpsc::SyncSender<Option<String>>;
static STREAMS: OnceLock<[Queue; 2]> = OnceLock::new();

pub(crate) fn install() -> impl FnOnce() {
    let (out, out_done) = writer(io::stdout().as_fd());
    let (err, err_done) = writer(io::stderr().as_fd());
    let streams = STREAMS.get_or_init(|| [out, err]);
    std::panic::set_hook(Box::new(|info| stderr(format_args!("{info}"))));
    move || {
        let deadline = Instant::now() + GRACE;
        for queue in streams {
            let _ = queue.try_send(None);
        }
        for done in [out_done, err_done] {
            let _ = done.recv_timeout(deadline.saturating_duration_since(Instant::now()));
        }
    }
}

fn writer(fd: BorrowedFd<'_>) -> (Queue, mpsc::Receiver<()>) {
    let (send, receive) = mpsc::sync_channel::<Option<String>>(CAPACITY);
    let (finished, done) = mpsc::channel();
    // Do not hold Rust's global stdio locks: runtime cleanup also flushes stdout.
    let fd = fd.try_clone_to_owned();
    let _ = thread::Builder::new().spawn(move || {
        if let Ok(fd) = fd {
            let mut stream = File::from(fd);
            while let Ok(Some(line)) = receive.recv() {
                let _ = stream.write_all(line.as_bytes());
                let _ = stream.flush();
            }
        }
        drop(finished);
    });
    (send, done)
}

pub(crate) fn stdout(message: fmt::Arguments<'_>) {
    enqueue(0, message);
}

pub(crate) fn stderr(message: fmt::Arguments<'_>) {
    enqueue(1, message);
}

fn enqueue(stream: usize, message: fmt::Arguments<'_>) {
    if let Some(queues) = STREAMS.get() {
        let _ = queues[stream].try_send(Some(format!("{message}\n")));
    }
}
