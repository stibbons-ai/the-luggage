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
use tokio::{
    process::{Child, Command},
    time::timeout,
};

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
        let scope = target.strip_prefix(root).expect("target within checkout");
        let selected = git_entries(root, scope, false).await?;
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
            let ignored = git_entries(root, scope, true).await?;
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

async fn git_entries(root: &Path, scope: &Path, ignored: bool) -> Result<Vec<u8>, DomainError> {
    let child = git_command(root, scope, ignored)
        .spawn()
        .map_err(|_| invalid("git_unavailable"))?;
    let output = git_output(child, GIT_DEADLINE).await?;
    if !output.status.success() || !output.stderr.is_empty() {
        return Err(invalid("git_selection_failed"));
    }
    Ok(output.stdout)
}

fn git_command(root: &Path, scope: &Path, ignored: bool) -> Command {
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
        .env("GIT_INDEX_FILE", "/var/empty/index")
        .env("GIT_LITERAL_PATHSPECS", "1")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .args([git_dir, work_tree])
        .arg("-C")
        .arg(root)
        .args([
            "-c",
            "core.fsmonitor=false",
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

async fn git_output(child: Child, limit: Duration) -> Result<Output, DomainError> {
    timeout(limit, child.wait_with_output())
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
        .map_err(|_| invalid("git_unavailable"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{ffi::CString, process::Command as StdCommand};
    use tokio::time::sleep;

    #[tokio::test]
    async fn git_deadline_kills_a_checkout_blocked_on_a_fifo_ignore_file() {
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

        let child = git_command(&root, Path::new(""), false)
            .env("HOME", home.path())
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env_remove("XDG_CONFIG_HOME")
            .env_remove("GIT_CONFIG_GLOBAL")
            .env_remove("GIT_CONFIG_SYSTEM")
            .spawn()
            .unwrap();
        let pid = child.id().unwrap().try_into().unwrap();
        let error = timeout(
            Duration::from_secs(2),
            git_output(child, Duration::from_millis(250)),
        )
        .await
        .expect("Git outlived its selection deadline")
        .unwrap_err();
        assert_eq!(error.cause, "git_deadline");
        assert_eq!(error.code, ErrorCode::DeadlineExceeded);
        assert_eq!(error.retryability, Retryability::Retryable);
        assert_eq!(error.effect, EffectStatus::NotApplied);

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
