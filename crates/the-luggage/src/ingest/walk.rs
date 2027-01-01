use std::{
    env,
    ffi::{OsStr, OsString},
    fs::{self, FileType},
    io::{self, ErrorKind},
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
    process::{Command, Stdio},
};

use luggage_domain::DomainError;

use super::invalid;
use crate::server_path;

#[derive(Default)]
pub(super) struct Selection {
    pub files: Vec<PathBuf>,
    pub excluded: usize,
}

pub(super) fn select(target: &Path, directory: bool) -> Result<Selection, DomainError> {
    let mut result = Selection::default();
    let base = if directory {
        target
    } else {
        target.parent().unwrap_or(target)
    };
    for root in base.ancestors() {
        if checkout(root)? {
            result.git(root, target, directory)?;
            result.files.sort_unstable();
            return Ok(result);
        }
    }
    if directory {
        let mut pending = vec![target.to_owned()];
        while let Some(dir) = pending.pop() {
            if checkout(&dir)? {
                result.git(&dir, &dir, true)?;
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

    fn git(&mut self, root: &Path, target: &Path, directory: bool) -> Result<(), DomainError> {
        let scope = target.strip_prefix(root).expect("target within checkout");
        let selected = git_entries(root, scope, false)?;
        if !directory && selected.is_empty() {
            self.excluded += 1;
        }
        for entry in entries(&selected) {
            let path = root.join(OsStr::from_bytes(entry.strip_suffix(b"/").unwrap_or(entry)));
            let Some(meta) = present(path.symlink_metadata())? else {
                continue;
            };
            if entry.ends_with(b"/") && meta.is_dir() {
                self.git(&path, &path, true)?;
            } else {
                self.file(path, meta.file_type());
            }
        }
        if directory {
            let ignored = git_entries(root, scope, true)?;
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

fn git_entries(root: &Path, scope: &Path, ignored: bool) -> Result<Vec<u8>, DomainError> {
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
    let output = command.output().map_err(|_| invalid("git_unavailable"))?;
    if !output.status.success() || !output.stderr.is_empty() {
        return Err(invalid("git_selection_failed"));
    }
    Ok(output.stdout)
}
