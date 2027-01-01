use std::{
    env,
    ffi::{OsStr, OsString},
    fs::{self, FileType},
    io::{self, ErrorKind},
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
    process::{Output, Stdio},
    time::Duration,
};

use luggage_domain::{DomainError, EffectStatus, ErrorCode, Retryability};
use tokio::{process::Command, task::spawn_blocking, time::timeout};

use super::invalid;
use crate::server_path;

#[derive(Default)]
pub(super) struct Selection {
    pub files: Vec<PathBuf>,
    pub excluded: usize,
}

pub(super) async fn select(target: &Path, directory: bool) -> Result<Selection, DomainError> {
    let mut result = Selection::default();
    let base = if directory {
        target
    } else {
        target.parent().unwrap_or(target)
    };
    for root in base.ancestors() {
        if checkout(root)? {
            result.git(root, target, directory).await?;
            result.files.sort_unstable();
            return Ok(result);
        }
    }
    if directory {
        let mut pending = vec![target.to_owned()];
        while let Some(dir) = pending.pop() {
            if checkout(&dir)? {
                result.git(&dir, &dir, true).await?;
                continue;
            }
            let Some(entries) = present(fs::read_dir(dir))? else {
                continue;
            };
            for entry in entries {
                let Some(entry) = present(entry)? else {
                    continue;
                };
                if entry.file_name() == ".git" {
                    continue;
                }
                if let Some(kind) = present(entry.file_type())? {
                    if kind.is_dir() {
                        pending.push(entry.path());
                    } else {
                        result.file(entry.path(), kind);
                    }
                }
            }
        }
    } else if target.file_name() != Some(OsStr::new(".git"))
        && let Some(meta) = present(target.symlink_metadata())?
    {
        result.file(target.to_owned(), meta.file_type());
    }
    result.files.sort_unstable();
    Ok(result)
}

impl Selection {
    fn file(&mut self, path: PathBuf, kind: FileType) {
        if kind.is_file() && server_path::kind(&path).is_some() {
            self.files.push(path);
        } else {
            self.excluded += 1;
        }
    }

    async fn git(
        &mut self,
        root: &Path,
        target: &Path,
        directory: bool,
    ) -> Result<(), DomainError> {
        check_index_rules(root).await?;
        let scope = target.strip_prefix(root).expect("target within checkout");
        let selected = git_entries(selection_command(root, scope, false)).await?;
        if !directory && selected.is_empty() {
            self.excluded += 1;
        }
        for entry in entries(&selected) {
            let path = root.join(OsStr::from_bytes(entry.strip_suffix(b"/").unwrap_or(entry)));
            let Some(meta) = present(path.symlink_metadata())? else {
                continue;
            };
            if entry.ends_with(b"/") && meta.is_dir() {
                Box::pin(self.git(&path, &path, true)).await?;
            } else {
                self.file(path, meta.file_type());
            }
        }
        if directory {
            let ignored = git_entries(selection_command(root, scope, true)).await?;
            let mut list = entries(&ignored).peekable();
            while let Some(entry) = list.next() {
                // Git also prints a directory heading before individually ignored children.
                if !entry.ends_with(b"/")
                    || !list.peek().is_some_and(|next| next.starts_with(entry))
                {
                    self.excluded += 1;
                }
            }
        }
        Ok(())
    }
}

fn entries(bytes: &[u8]) -> impl Iterator<Item = &[u8]> {
    bytes
        .split(|byte| *byte == 0)
        .filter(|entry| !entry.is_empty())
}

fn checkout(path: &Path) -> Result<bool, DomainError> {
    Ok(present(path.join(".git").symlink_metadata())?.is_some())
}

fn present<T>(result: io::Result<T>) -> Result<Option<T>, DomainError> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(_) => Err(invalid("walk_unreadable")),
    }
}

const GIT_DEADLINE: Duration = Duration::from_secs(60);

async fn check_index_rules(root: &Path) -> Result<(), DomainError> {
    let mut command = git_command(root);
    command.args([
        "-c",
        "advice.sparseIndexExpanded=false",
        "ls-files",
        "-v",
        "-z",
    ]);
    let index = git_entries(command).await?;
    // The empty selection index cannot supply rules from missing skip-worktree files.
    for entry in entries(&index) {
        let [b'S' | b's', b' ', name @ ..] = entry else {
            continue;
        };
        let path = Path::new(OsStr::from_bytes(name));
        if path.file_name() != Some(OsStr::new(".gitignore")) {
            continue;
        }
        let path = root.join(path);
        if present(path.symlink_metadata())?.is_none()
            && let Some(parent) = path.parent()
            && present(parent.symlink_metadata())?.is_some_and(|meta| meta.is_dir())
        {
            return Err(invalid("git_selection_failed"));
        }
    }
    Ok(())
}

async fn git_entries(command: Command) -> Result<Vec<u8>, DomainError> {
    let output = git_output(command, GIT_DEADLINE).await?;
    if !output.status.success() || !output.stderr.is_empty() {
        return Err(invalid("git_selection_failed"));
    }
    Ok(output.stdout)
}

fn git_command(root: &Path) -> Command {
    let mut git_dir = OsString::from("--git-dir=");
    git_dir.push(root.join(".git"));
    let mut work_tree = OsString::from("--work-tree=");
    work_tree.push(root);
    let mut command = Command::new("git");
    for (name, _) in env::vars_os() {
        let bytes = name.as_encoded_bytes();
        if bytes.starts_with(b"GIT_") && !bytes.starts_with(b"GIT_CONFIG") {
            command.env_remove(name);
        }
    }
    command
        .env("GIT_LITERAL_PATHSPECS", "1")
        .env("GIT_NO_LAZY_FETCH", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .args([git_dir, work_tree])
        .arg("-C")
        .arg(root)
        .args(["-c", "core.fsmonitor=false"]);
    command
}

fn selection_command(root: &Path, scope: &Path, ignored: bool) -> Command {
    let mut command = git_command(root);
    command.env("GIT_INDEX_FILE", "/var/empty/index").args([
        "ls-files",
        "-z",
        "--others",
        "--exclude-standard",
    ]);
    if ignored {
        command.args(["--ignored", "--directory"]);
    }
    if !scope.as_os_str().is_empty() {
        command.arg("--").arg(scope);
    }
    command
}

async fn git_output(mut command: Command, limit: Duration) -> Result<Output, DomainError> {
    timeout(limit, async move {
        // kill_on_drop covers a launched child, not a launch still pending at CLI exit.
        let child = spawn_blocking(move || command.spawn())
            .await
            .map_err(|_| invalid("git_unavailable"))?
            .map_err(|_| invalid("git_unavailable"))?;
        child
            .wait_with_output()
            .await
            .map_err(|_| invalid("git_unavailable"))
    })
    .await
    .map_err(|_| {
        DomainError::new(
            ErrorCode::DeadlineExceeded,
            "ingest",
            "git_deadline",
            Retryability::Retryable,
            EffectStatus::NotApplied,
        )
    })?
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        ffi::CString,
        net::Shutdown,
        os::{fd::AsRawFd, unix::net::UnixStream},
        process::Command as StdCommand,
        time::Instant,
    };
    use tokio::{sync::Mutex, time::sleep};

    // Concurrent forks can inherit each other's exec-error pipes before exec.
    static FORK_FIXTURES: Mutex<()> = Mutex::const_new(());

    #[tokio::test]
    async fn git_deadline_expires_during_launch_and_kills_the_late_child() {
        let _fixture = FORK_FIXTURES.lock().await;
        let (release, gate) = UnixStream::pair().unwrap();
        let mut command = sleeping_command();
        let marker = mark_launch(&mut command, move || {
            let mut fd = libc::pollfd {
                fd: gate.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            };
            // Only async-signal-safe calls before exec. The watchdog also releases a
            // synchronous spawn so this test fails rather than hanging on regression.
            unsafe { libc::poll(&mut fd, 1, 1500) };
        });
        let result = timeout(
            Duration::from_secs(3),
            git_output(command, Duration::from_millis(400)),
        )
        .await;
        let launched_before_deadline = marker.as_file().metadata().unwrap().len() != 0;
        let release_result = release.shutdown(Shutdown::Write);
        assert_child_killed(&marker).await;

        assert_eq!(result.unwrap().unwrap_err().cause, "git_deadline");
        assert!(
            !launched_before_deadline,
            "Git deadline was set after launch"
        );
        release_result.unwrap();
    }

    #[tokio::test]
    async fn git_launch_and_output_share_one_deadline() {
        let _fixture = FORK_FIXTURES.lock().await;
        let mut command = sleeping_command();
        let marker = mark_launch(&mut command, || {
            // Poll with no descriptors to spend part of the call budget before exec.
            unsafe { libc::poll(std::ptr::null_mut(), 0, 500) };
        });
        let started = Instant::now();
        let result = timeout(
            Duration::from_secs(3),
            git_output(command, Duration::from_millis(900)),
        )
        .await;
        let elapsed = started.elapsed();
        let launched_before_deadline = marker.as_file().metadata().unwrap().len() != 0;
        assert_child_killed(&marker).await;

        assert_eq!(result.unwrap().unwrap_err().cause, "git_deadline");
        assert!(
            launched_before_deadline,
            "Git did not start before the deadline"
        );
        assert!(
            elapsed < Duration::from_millis(1200),
            "Git took {elapsed:?}"
        );
    }

    fn sleeping_command() -> Command {
        let mut command = Command::new("/bin/sleep");
        command.arg("30").stdout(Stdio::piped()).kill_on_drop(true);
        command
    }

    fn mark_launch(
        command: &mut Command,
        before_exec: impl Fn() + Send + Sync + 'static,
    ) -> tempfile::NamedTempFile {
        let marker = tempfile::NamedTempFile::new().unwrap();
        let file = marker.reopen().unwrap();
        // Fixtures use only async-signal-safe calls in the forked child.
        unsafe {
            command.pre_exec(move || {
                before_exec();
                let pid = libc::getpid().to_ne_bytes();
                if libc::write(file.as_raw_fd(), pid.as_ptr().cast(), pid.len()) < 0 {
                    return Err(io::Error::last_os_error());
                }
                Ok(())
            });
        }
        marker
    }

    #[tokio::test]
    async fn git_deadline_kills_a_checkout_blocked_on_a_fifo_ignore_file() {
        let _fixture = FORK_FIXTURES.lock().await;
        let home = tempfile::tempdir().unwrap();
        let root = home.path().join("checkout");
        let blocked = root.join("blocked");
        fs::create_dir_all(&blocked).unwrap();
        let init = StdCommand::new("git")
            .args(["init", "-q"])
            .arg(&root)
            .env("HOME", home.path())
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env_remove("XDG_CONFIG_HOME")
            .status()
            .unwrap();
        assert!(init.success());
        fs::write(blocked.join("note.md"), "synthetic").unwrap();
        let ignore = CString::new(blocked.join(".gitignore").as_os_str().as_bytes()).unwrap();
        // The temporary checkout owns this NUL-terminated path.
        assert_eq!(unsafe { libc::mkfifo(ignore.as_ptr(), 0o600) }, 0);

        let mut command = selection_command(&root, Path::new(""), false);
        command
            .env("HOME", home.path())
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("GIT_CONFIG_GLOBAL")
            .env_remove("GIT_CONFIG_SYSTEM");
        let marker = mark_launch(&mut command, || {});
        let result = timeout(
            Duration::from_secs(3),
            git_output(command, Duration::from_millis(400)),
        )
        .await;
        let launched_before_deadline = marker.as_file().metadata().unwrap().len() != 0;
        assert_child_killed(&marker).await;

        let error = result
            .expect("Git outlived its selection deadline")
            .unwrap_err();
        assert!(
            launched_before_deadline,
            "Git did not start before the deadline"
        );
        assert_eq!(error.cause, "git_deadline");
        assert_eq!(error.code, ErrorCode::DeadlineExceeded);
        assert_eq!(error.retryability, Retryability::Retryable);
        assert_eq!(error.effect, EffectStatus::NotApplied);
    }

    async fn assert_child_killed(marker: &tempfile::NamedTempFile) {
        let pid = timeout(Duration::from_secs(2), async {
            loop {
                let bytes = fs::read(marker.path()).unwrap();
                if let Ok(bytes) = bytes.as_slice().try_into() {
                    break libc::pid_t::from_ne_bytes(bytes);
                }
                sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("Git never reported its PID");
        let status = timeout(Duration::from_secs(2), async {
            loop {
                let mut status = 0;
                // Reap only the Git child started above, if Tokio has not reaped it yet.
                match unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) } {
                    0 => sleep(Duration::from_millis(10)).await,
                    -1 => {
                        assert_eq!(
                            io::Error::last_os_error().raw_os_error(),
                            Some(libc::ECHILD)
                        );
                        break;
                    }
                    _ => {
                        assert!(libc::WIFSIGNALED(status));
                        assert_eq!(libc::WTERMSIG(status), libc::SIGKILL);
                        break;
                    }
                }
            }
        })
        .await;
        if status.is_err() {
            // Clean up this fixture even if a future regression leaves Git alive.
            let _ = unsafe { libc::kill(pid, libc::SIGKILL) };
            panic!("Git still running after selection returned");
        }
    }
}
