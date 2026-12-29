use std::{
    process::{Child, Command, ExitStatus, Output, Stdio},
    sync::{Mutex, PoisonError},
    thread,
    time::{Duration, Instant},
};

/// Waits for a child, but kills and reaps it once the deadline has passed.
pub fn wait(child: &mut Child, limit: Duration) -> ExitStatus {
    let deadline = Instant::now() + limit;
    loop {
        if let Some(status) = child.try_wait().unwrap() {
            return status;
        }
        if Instant::now() >= deadline {
            child.kill().unwrap();
            child.wait().unwrap();
            panic!("child process did not exit within {limit:?}");
        }
        thread::sleep(Duration::from_millis(5));
    }
}

// Keep test children from inheriting pipes or listeners before close-on-exec is set.
pub fn with_spawn_lock<T>(action: impl FnOnce() -> T) -> T {
    static SPAWN: Mutex<()> = Mutex::new(());
    let _guard = SPAWN.lock().unwrap_or_else(PoisonError::into_inner);
    action()
}

pub fn spawn(command: &mut Command) -> Child {
    with_spawn_lock(|| command.spawn().unwrap())
}

pub fn output(command: &mut Command) -> Output {
    let mut child = spawn(
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped()),
    );
    wait(&mut child, Duration::from_secs(15));
    child.wait_with_output().unwrap()
}
