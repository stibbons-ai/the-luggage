use std::{
    ffi::OsStr,
    fs::{self, Metadata},
    io::ErrorKind,
    os::unix::ffi::OsStrExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use ignore::{
    DirEntry, Match, WalkBuilder,
    gitignore::{Gitignore, GitignoreBuilder, gitconfig_excludes_path},
};
use luggage_domain::DomainError;

use super::invalid;
use crate::server_path;

pub(super) struct Selection {
    pub files: Vec<PathBuf>,
    pub excluded: usize,
}

pub(super) fn select(target: &Path, directory: bool) -> Result<Selection, DomainError> {
    let base = if directory {
        target
    } else {
        target.parent().unwrap_or(target)
    };
    let mut root = base;
    for ancestor in base.ancestors() {
        if metadata(&ancestor.join(".git"), "walk_unreadable")?.is_some() {
            root = ancestor;
            break;
        }
    }

    let state = Arc::new(Mutex::new(Filter {
        stack: vec![rules(root, false)?],
        ignored: 0,
        error: None,
    }));
    let mut builder = WalkBuilder::new(root);
    // The crate's default rule loader suppresses I/O errors, treats .jj as Git,
    // and resolves relative gitdir pointers against the process directory.
    let scope = target.to_owned();
    let filter = state.clone();
    builder
        .standard_filters(false)
        .hidden(false)
        .parents(false)
        .follow_links(false)
        .require_git(true)
        .sort_by_file_name(Ord::cmp)
        .filter_entry(move |entry| {
            let path = entry.path();
            if entry.file_name() == ".git" || !(path.starts_with(&scope) || scope.starts_with(path))
            {
                return false;
            }
            filter
                .lock()
                .expect("walk is single threaded")
                .include(entry)
        });
    let mut result = Selection {
        files: Vec::new(),
        excluded: 0,
    };
    for entry in builder.build() {
        if let Some(error) = state.lock().expect("walk is single threaded").error.take() {
            return Err(error);
        }
        let entry = match entry {
            Ok(entry) => entry,
            Err(error)
                if !error.is_partial()
                    && error
                        .io_error()
                        .is_some_and(|io| io.kind() == ErrorKind::NotFound) =>
            {
                continue;
            }
            Err(_) => return Err(invalid("walk_unreadable")),
        };
        if entry.error().is_some() {
            return Err(invalid("invalid_ignore_file"));
        }
        let Some(kind) = entry.file_type() else {
            return Err(invalid("walk_unreadable"));
        };
        if kind.is_dir() {
            continue;
        }
        if kind.is_file() && server_path::kind(entry.path()).is_some() {
            result.files.push(entry.into_path());
        } else {
            result.excluded += 1;
        }
    }
    let mut filter = state.lock().expect("walk is single threaded");
    if let Some(error) = filter.error.take() {
        return Err(error);
    }
    // filter_entry sees both yielded and ignored entries before pruning.
    result.excluded += filter.ignored;
    Ok(result)
}

struct Rules {
    path: PathBuf,
    ignore: Option<Gitignore>,
    // Presence identifies the nearest repository even if it has no exclusions.
    repository: Option<[Option<Gitignore>; 2]>,
}

struct Filter {
    stack: Vec<Rules>,
    ignored: usize,
    error: Option<DomainError>,
}

impl Filter {
    fn include(&mut self, entry: &DirEntry) -> bool {
        if self.error.is_some() {
            return false;
        }
        let path = entry.path();
        let dir = entry.file_type().is_some_and(|kind| kind.is_dir());
        while self
            .stack
            .last()
            .is_some_and(|rules| !path.starts_with(&rules.path))
        {
            self.stack.pop();
        }
        let mut matched = Match::None;
        let mut in_git = false;
        for rules in self.stack.iter().rev() {
            if matched.is_none()
                && let Some(ignore) = &rules.ignore
            {
                matched = ignore.matched(path, dir);
            }
            if let Some(excludes) = &rules.repository {
                in_git = true;
                for ignore in excludes.iter().flatten() {
                    if matched.is_none() {
                        matched = ignore.matched(path, dir);
                    }
                }
                break;
            }
        }
        if matched.is_ignore() {
            self.ignored += 1;
            return false;
        }
        if dir {
            match rules(path, in_git) {
                Ok(rules) => self.stack.push(rules),
                Err(error) => {
                    self.error = Some(error);
                    return false;
                }
            }
        }
        true
    }
}

fn rules(path: &Path, in_git: bool) -> Result<Rules, DomainError> {
    let git = path.join(".git");
    let repository = metadata(&git, "walk_unreadable")?
        .map(|kind| -> Result<_, DomainError> {
            let error = || invalid("invalid_git_metadata");
            let git = if kind.is_dir() {
                git
            } else if kind.is_file() {
                let content = fs::read(&git).map_err(|_| error())?;
                let dir = content
                    .trim_ascii_end()
                    .strip_prefix(b"gitdir: ")
                    .filter(|dir| !dir.is_empty())
                    .ok_or_else(error)?;
                path.join(OsStr::from_bytes(dir))
            } else {
                return Err(error());
            };
            let common = git.join("commondir");
            let info = if let Some(kind) = metadata(&common, "invalid_git_metadata")? {
                if !kind.is_file() {
                    return Err(error());
                }
                let content = fs::read(common).map_err(|_| error())?;
                let dir = content.trim_ascii_end();
                if dir.is_empty() {
                    return Err(error());
                }
                git.join(OsStr::from_bytes(dir))
            } else {
                git
            };
            let exclude = ignore_file(path, &info.join("info/exclude"), false)?;
            let global = gitconfig_excludes_path()
                .map(|global| ignore_file(path, &global, false))
                .transpose()?
                .flatten();
            Ok([exclude, global])
        })
        .transpose()?;
    let ignore = if in_git || repository.is_some() {
        ignore_file(path, &path.join(".gitignore"), true)?
    } else {
        None
    };
    Ok(Rules {
        path: path.to_owned(),
        ignore,
        repository,
    })
}

fn metadata(path: &Path, cause: &'static str) -> Result<Option<Metadata>, DomainError> {
    present(path.metadata(), cause)
}

fn present(
    result: std::io::Result<Metadata>,
    cause: &'static str,
) -> Result<Option<Metadata>, DomainError> {
    match result {
        Ok(data) => Ok(Some(data)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(_) => Err(invalid(cause)),
    }
}

fn ignore_file(root: &Path, path: &Path, worktree: bool) -> Result<Option<Gitignore>, DomainError> {
    // Git does not follow a symlink in place of a working-tree .gitignore.
    let metadata = if worktree {
        path.symlink_metadata()
    } else {
        path.metadata()
    };
    let Some(kind) = present(metadata, "invalid_ignore_file")? else {
        return Ok(None);
    };
    if worktree && kind.is_symlink() {
        return Ok(None);
    }
    let error = || invalid("invalid_ignore_file");
    if !kind.is_file() {
        return Err(error());
    }
    let mut builder = GitignoreBuilder::new(root);
    builder.allow_unclosed_class(false);
    if let Some(error) = builder.add(path) {
        if !error.is_partial()
            && error
                .io_error()
                .is_some_and(|io| io.kind() == ErrorKind::NotFound)
        {
            return Ok(None);
        }
        return Err(invalid("invalid_ignore_file"));
    }
    builder.build().map(Some).map_err(|_| error())
}
