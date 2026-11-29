//! Persistence for `expanse-kv`: the append-only log, its replay and rewrite,
//! and checksummed snapshots (`docs/PRD.md` §7 Phase 4).
//!
//! This crate contains no `unsafe` (`AGENTS.md` §2.7): it parses bytes read
//! back from disk, which are untrusted input.

#![forbid(unsafe_code)]

use std::io;
use std::path::{Path, PathBuf};

pub mod aof;
pub mod crc64;
pub mod snapshot;

/// RAII cleanup guard removing a temporary file on drop unless disarmed after
/// a successful atomic rename.
pub(crate) struct TempFileGuard {
    path: PathBuf,
    armed: bool,
}

impl TempFileGuard {
    pub(crate) fn new(path: PathBuf) -> Self {
        Self { path, armed: true }
    }

    pub(crate) fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for TempFileGuard {
    fn drop(&mut self) {
        if self.armed && self.path.exists() {
            let _remove_err = std::fs::remove_file(&self.path);
        }
    }
}

/// Fsyncs the parent directory of `path` so a preceding atomic rename or file
/// creation is durable across power loss.
///
/// # Errors
/// Returns an [`io::Error`] if opening or syncing the parent directory fails.
pub fn sync_parent_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let dir = match path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => Path::new("."),
        };
        let dir_file = std::fs::File::open(dir)?;
        dir_file.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::sync_parent_dir;

    #[test]
    fn sync_parent_dir_checks_existing_and_missing_parent() {
        let existing = std::env::temp_dir().join("expanse-kv-dir-sync-probe");
        assert!(sync_parent_dir(&existing).is_ok());

        #[cfg(unix)]
        {
            let missing = std::env::temp_dir()
                .join(format!("expanse-kv-nonexistent-dir-{}", std::process::id()))
                .join("file.aof");
            assert!(
                sync_parent_dir(&missing).is_err(),
                "sync_parent_dir must fail when parent directory does not exist"
            );
        }
    }
}
