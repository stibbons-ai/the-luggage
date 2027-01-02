use std::{
    panic::RefUnwindSafe,
    sync::{Condvar, Mutex, PoisonError},
    time::Duration,
};

/// Give waiting interactive work a head start, without reserving capacity.
pub struct Turns {
    interactive: Mutex<usize>,
    idle: Condvar,
    limit: Duration,
    wait_observer: Option<Box<dyn Fn() + Send + Sync + RefUnwindSafe>>,
}

impl Turns {
    pub fn new(limit: Duration) -> Self {
        Self {
            interactive: Mutex::new(0),
            idle: Condvar::new(),
            limit,
            wait_observer: None,
        }
    }

    /// Test seam. The observer runs with the gate locked and must not block.
    #[doc(hidden)]
    pub fn with_wait_observer(
        mut self,
        observer: impl Fn() + Send + Sync + RefUnwindSafe + 'static,
    ) -> Self {
        self.wait_observer = Some(Box::new(observer));
        self
    }

    pub fn interactive(&self) -> impl Drop + '_ {
        *self
            .interactive
            .lock()
            .unwrap_or_else(PoisonError::into_inner) += 1;
        Interactive(self)
    }

    pub fn background(&self) {
        let pending = self
            .interactive
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        drop(
            self.idle
                .wait_timeout_while(pending, self.limit, |pending| {
                    if *pending == 0 {
                        return false;
                    }
                    if let Some(observer) = &self.wait_observer {
                        observer();
                    }
                    true
                }),
        );
    }
}

struct Interactive<'a>(&'a Turns);

impl Drop for Interactive<'_> {
    fn drop(&mut self) {
        let mut pending = self
            .0
            .interactive
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *pending -= 1;
        if *pending == 0 {
            self.0.idle.notify_all();
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        panic::catch_unwind,
        sync::mpsc,
        thread,
        time::{Duration, Instant},
    };

    use super::Turns;

    #[test]
    fn background_waits_for_interactive_guards_to_drop() {
        let turns = Turns::new(Duration::from_secs(5));
        let first = turns.interactive();
        let second = turns.interactive();
        thread::scope(|scope| {
            let (entered, entering) = mpsc::channel();
            let (send, receive) = mpsc::channel();
            let turns = &turns;
            scope.spawn(move || {
                entered.send(()).unwrap();
                turns.background();
                let _ = send.send(());
            });
            let unwound = catch_unwind(move || {
                let _guard = first;
                panic!("interactive caller panicked");
            });
            assert!(unwound.is_err());
            entering.recv().unwrap();
            let blocked = receive.recv_timeout(Duration::from_millis(100));
            drop(second);
            assert_eq!(blocked, Err(mpsc::RecvTimeoutError::Timeout));
            receive.recv_timeout(Duration::from_secs(3)).unwrap();
        });
    }

    #[test]
    fn repeated_wakeups_do_not_extend_the_background_yield_limit() {
        for _ in 0..3 {
            let (entering, entered) = mpsc::channel();
            let turns = Turns::new(Duration::from_millis(500)).with_wait_observer(move || {
                let _ = entering.send(());
            });
            let interactive = turns.interactive();
            let woke_before_expiry = thread::scope(|scope| {
                let (done, completed) = mpsc::channel();
                let turns = &turns;
                scope.spawn(move || {
                    turns.background();
                    done.send(()).unwrap();
                });
                // Synchronize with the first wait so the first notification is not lost.
                let started = entered.recv_timeout(Duration::from_secs(5)).is_ok();
                let deadline = Instant::now() + Duration::from_secs(5);
                let finished = started
                    && loop {
                        {
                            let _pending = turns.interactive.lock().unwrap();
                            turns.idle.notify_all();
                        }
                        if completed.recv_timeout(Duration::from_millis(5)).is_ok() {
                            break true;
                        }
                        if Instant::now() >= deadline {
                            break false;
                        }
                    };
                drop(interactive);
                assert!(finished, "repeated wake-ups kept background work waiting");
                // The first call precedes waiting; a second alone may be the timeout.
                entered.try_iter().take(2).count() == 2
            });
            if woke_before_expiry {
                return;
            }
            // Scheduling can consume the whole wait window before a notification arrives.
        }
        panic!("observer did not see a wake-up before expiry");
    }

    #[test]
    fn background_can_dispatch_while_interactive_work_remains() {
        let turns = Turns::new(Duration::from_millis(1));
        let interactive = turns.interactive();
        thread::scope(|scope| {
            let (send, receive) = mpsc::channel();
            let turns = &turns;
            scope.spawn(move || {
                turns.background();
                send.send(()).unwrap();
            });
            let completed = receive.recv_timeout(Duration::from_secs(3));
            drop(interactive);
            completed.unwrap();
        });
    }
}
