use std::{
    fs::{File, OpenOptions},
    io::{self, Read},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::Arc,
};

use luggage_application::SourceInput;
use luggage_domain::{DomainError, EffectStatus, ErrorCode, Retryability, SourceKey};

use crate::wire;

#[derive(Clone)]
pub struct ApprovedRoots(pub Arc<[PathBuf]>);

pub fn kind(path: &Path) -> Option<luggage_domain::SourceType> {
    use luggage_domain::SourceType::{Markdown, Session};
    let ext = path.extension()?.as_encoded_bytes();
    if ext.eq_ignore_ascii_case(b"md") || ext.eq_ignore_ascii_case(b"markdown") {
        Some(Markdown)
    } else if ext.eq_ignore_ascii_case(b"jsonl") {
        Some(Session)
    } else {
        None
    }
}

fn invalid(cause: &'static str) -> DomainError {
    wire::failure(ErrorCode::InvalidRequest, "ingest", cause)
}

fn approve(path: &Path, roots: &[PathBuf]) -> Result<PathBuf, DomainError> {
    if !path.is_absolute() {
        return Err(invalid("path_not_absolute"));
    }
    let path = path.canonicalize().map_err(|error| {
        if error.kind() == io::ErrorKind::PermissionDenied {
            unreadable(error)
        } else {
            invalid("path_unresolvable")
        }
    })?;
    if !roots
        .iter()
        .any(|root| root.canonicalize().is_ok_and(|root| path.starts_with(root)))
    {
        return Err(invalid("path_outside_approved_roots"));
    }
    Ok(path)
}

fn unreadable(error: io::Error) -> DomainError {
    let retryability = if matches!(
        error.kind(),
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
    ) {
        Retryability::Retryable
    } else {
        Retryability::Permanent
    };
    DomainError::new(
        ErrorCode::InvalidRequest,
        "ingest",
        "path_unreadable",
        retryability,
        EffectStatus::NotApplied,
    )
}

fn open(path: &Path) -> Result<File, DomainError> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW_ANY | libc::O_NONBLOCK)
        .open(path)
        .map_err(unreadable)
}

#[cfg(test)]
pub(crate) static STALL_READ: std::sync::atomic::AtomicBool =
    std::sync::atomic::AtomicBool::new(false);

pub fn read(
    input: &Path,
    roots: &ApprovedRoots,
    dry_run: bool,
) -> Result<Option<SourceInput>, DomainError> {
    let path = approve(input, &roots.0)?;
    let mut file = open(&path)?;
    #[cfg(test)]
    if STALL_READ.swap(false, std::sync::atomic::Ordering::Relaxed) {
        tracing::info!("test_path_read_entered");
        std::io::stdin().read_exact(&mut [0]).unwrap();
    }
    let metadata = file.metadata().map_err(unreadable)?;
    if dry_run && metadata.is_dir() {
        return Ok(None);
    }
    if !metadata.is_file() {
        return Err(invalid("path_not_regular_file"));
    }
    let too_large = || wire::failure(ErrorCode::PayloadTooLarge, "ingest", "path_too_large");
    let limit = crate::server::MAX_BODY as u64;
    if metadata.len() > limit {
        return Err(too_large());
    }
    let kind = kind(&path).ok_or_else(|| invalid("unsupported_path_extension"))?;
    let key = if kind == luggage_domain::SourceType::Markdown {
        Some(
            path.to_str()
                .and_then(|path| SourceKey::new(format!("file:{path}")))
                .ok_or_else(|| invalid("invalid_source_key"))?,
        )
    } else {
        None
    };
    let mut bytes = Vec::with_capacity(metadata.len() as usize);
    (&mut file)
        .take(limit)
        .read_to_end(&mut bytes)
        .map_err(unreadable)?;
    if bytes.len() as u64 == limit {
        match file.read_exact(&mut [0]) {
            Ok(()) => return Err(too_large()),
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => (),
            Err(error) => return Err(unreadable(error)),
        }
    }
    let text = String::from_utf8(bytes).map_err(|_| invalid("path_content_not_utf8"))?;
    Ok(Some(match key {
        Some(key) => SourceInput::Markdown(key, text),
        None => SourceInput::Session(text),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink};

    #[test]
    fn refuses_symlink_component_swapped_after_approval() {
        let scratch = tempfile::tempdir().unwrap();
        let root = scratch.path().join("approved");
        let child = root.join("child");
        let outside = scratch.path().join("outside");
        fs::create_dir_all(&child).unwrap();
        fs::create_dir(&outside).unwrap();
        fs::write(child.join("note.md"), "approved").unwrap();
        fs::write(outside.join("note.md"), "private").unwrap();
        let canonical = approve(&child.join("note.md"), &[root]).unwrap();
        fs::rename(&child, scratch.path().join("displaced")).unwrap();
        symlink(outside, child).unwrap();
        let error = open(&canonical).unwrap_err();
        assert_eq!(error.cause, "path_unreadable");
    }
}
