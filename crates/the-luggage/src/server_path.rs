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
    let path = path.canonicalize().map_err(unresolvable)?;
    if !roots
        .iter()
        .any(|root| root.canonicalize().is_ok_and(|root| path.starts_with(root)))
    {
        return Err(invalid("path_outside_approved_roots"));
    }
    Ok(path)
}

fn unresolvable(error: io::Error) -> DomainError {
    let cause = if error.kind() == io::ErrorKind::PermissionDenied {
        "path_unreadable"
    } else {
        "path_unresolvable"
    };
    path_io(error, cause)
}

fn unreadable(error: io::Error) -> DomainError {
    path_io(error, "path_unreadable")
}

fn path_io(error: io::Error, cause: &'static str) -> DomainError {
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
        cause,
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
    let file = open(&path)?;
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
    if metadata.len() > crate::server::MAX_BODY as u64 {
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
    let bytes = read_bytes(file, metadata.len())?;
    let text = String::from_utf8(bytes).map_err(|_| invalid("path_content_not_utf8"))?;
    Ok(Some(match key {
        Some(key) => SourceInput::Markdown(key, text),
        None => SourceInput::Session(text),
    }))
}

fn too_large() -> DomainError {
    wire::failure(ErrorCode::PayloadTooLarge, "ingest", "path_too_large")
}

fn read_bytes(mut file: impl Read, observed_len: u64) -> Result<Vec<u8>, DomainError> {
    let limit = crate::server::MAX_BODY as u64;
    let mut bytes = Vec::with_capacity(observed_len as usize);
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
    Ok(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{fs, os::unix::fs::symlink};

    #[test]
    fn filesystem_errors_keep_distinct_causes_and_retryability() {
        use io::ErrorKind::{NotFound, PermissionDenied, TimedOut, WouldBlock};

        for (kind, retryability) in [
            (TimedOut, Retryability::Retryable),
            (WouldBlock, Retryability::Retryable),
            (NotFound, Retryability::Permanent),
            (PermissionDenied, Retryability::Permanent),
        ] {
            let resolve_cause = if kind == PermissionDenied {
                "path_unreadable"
            } else {
                "path_unresolvable"
            };
            for (error, cause) in [
                (unresolvable(kind.into()), resolve_cause),
                (unreadable(kind.into()), "path_unreadable"),
            ] {
                assert_eq!(
                    (error.code, error.cause, error.retryability, error.effect),
                    (
                        ErrorCode::InvalidRequest,
                        cause,
                        retryability,
                        EffectStatus::NotApplied
                    ),
                    "{kind:?}"
                );
                let decoded = crate::client::tests::decode_ingest_failure(&error);
                assert_eq!(decoded["cause"], cause);
                assert_eq!(decoded["retryability"], retryability.as_str());
                assert_eq!(decoded["effect"], "not_applied");
            }
        }
    }

    #[test]
    fn bounded_read_checks_eof_and_growth_after_metadata() {
        let limit = crate::server::MAX_BODY as u64;
        let exact = read_bytes(io::repeat(b'x').take(limit), limit).unwrap();
        assert_eq!(exact.len() as u64, limit);
        assert!(exact.iter().all(|&byte| byte == b'x'));
        drop(exact);
        let error = read_bytes(io::repeat(b'x').take(limit + 1), limit - 1).unwrap_err();
        assert_eq!(
            (error.code, error.cause, error.effect),
            (
                ErrorCode::PayloadTooLarge,
                "path_too_large",
                EffectStatus::NotApplied
            )
        );
    }

    #[test]
    fn bounded_read_maps_read_and_extra_byte_probe_errors() {
        struct Broken;
        impl Read for Broken {
            fn read(&mut self, _: &mut [u8]) -> io::Result<usize> {
                Err(io::ErrorKind::WouldBlock.into())
            }
        }
        let limit = crate::server::MAX_BODY as u64;
        for len in [0, limit] {
            let error = read_bytes(io::repeat(b'x').take(len).chain(Broken), len).unwrap_err();
            assert_eq!(
                (error.code, error.cause, error.retryability, error.effect),
                (
                    ErrorCode::InvalidRequest,
                    "path_unreadable",
                    Retryability::Retryable,
                    EffectStatus::NotApplied
                ),
            );
        }
    }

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
