//! Append-Only File (AOF) writer, crash-safe streaming replayer, and atomic
//! rewrite (`docs/PRD.md` §7 Phase 4).
//!
//! Commands are framed as standard RESP multibulk arrays using
//! [`encode_aof_command`]. On replay, a partial trailing
//! record (as produced by `SIGKILL` mid-write) is detected cleanly at the last
//! complete command boundary; malformed frames in the interior of the file
//! return [`AofError::Protocol`].

use std::fmt;
use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

static AOF_TMP_SEQ: AtomicU64 = AtomicU64::new(0);

use expanse_kv_core::resp::{
    CommandStatus, ParseLimits, RespError, encode_array_header, encode_bulk_string,
    parse_command_into,
};

/// Returns `true` if `cmd` (ASCII case-insensitive) is one of the 21 mutating
/// commands that `expanse-kv` writes into the AOF. Used both by the command
/// router and by [`replay_aof`] to reject corrupted or non-mutating commands
/// (such as a damaged `EXEC` marker like `EXEB`) inside a `MULTI` block.
#[must_use]
pub fn is_aof_mutating_command(cmd: &[u8]) -> bool {
    if cmd.len() > 24 {
        return false;
    }
    let mut upper = [0u8; 24];
    for (dst, &src) in upper.iter_mut().zip(cmd.iter()) {
        *dst = src.to_ascii_uppercase();
    }
    matches!(
        &upper[..cmd.len()],
        b"SET"
            | b"MSET"
            | b"INCR"
            | b"DECR"
            | b"INCRBY"
            | b"DECRBY"
            | b"DEL"
            | b"UNLINK"
            | b"EXPIRE"
            | b"PEXPIRE"
            | b"EXPIREAT"
            | b"PEXPIREAT"
            | b"PERSIST"
            | b"HSET"
            | b"HDEL"
            | b"ZADD"
            | b"ZREM"
            | b"ZREMRANGEBYSCORE"
            | b"SETBIT"
            | b"FLUSHDB"
            | b"FLUSHALL"
    )
}

/// Encodes a RESP multibulk command into `out`.
pub fn encode_aof_command(args: &[&[u8]], out: &mut Vec<u8>) {
    encode_array_header(args.len(), out);
    for arg in args {
        encode_bulk_string(arg, out);
    }
}

/// Fsync durability policy for [`AofWriter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FsyncPolicy {
    /// Call `sync_data()` after every appended command. Guarantees zero loss
    /// of acknowledged writes across process `SIGKILL`.
    Always,
    /// Call `sync_data()` at most once per second.
    #[default]
    EverySec,
    /// Flush to the OS page cache without calling `sync_data()`.
    No,
}

/// Errors returned by AOF write, replay, and rewrite operations.
#[derive(Debug)]
pub enum AofError {
    /// Underlying filesystem I/O error.
    Io(io::Error),
    /// Malformed RESP framing encountered inside the AOF stream.
    Protocol {
        /// Byte offset in the AOF file where the malformed frame started.
        offset: u64,
        /// Parser error detail.
        error: RespError,
    },
    /// Callback rejected a replayed command.
    Apply(String),
}

impl fmt::Display for AofError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "AOF I/O error: {e}"),
            Self::Protocol { offset, error } => {
                write!(f, "AOF protocol error at byte offset {offset}: {error}")
            }
            Self::Apply(msg) => write!(f, "AOF apply error: {msg}"),
        }
    }
}

impl std::error::Error for AofError {}

impl From<io::Error> for AofError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// Statistics returned after replaying an AOF file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AofReplayStats {
    /// Number of complete commands replayed.
    pub commands_replayed: u64,
    /// Total valid bytes consumed up to the last complete command boundary.
    pub bytes_consumed: u64,
    /// Trailing incomplete bytes ignored (and truncated if requested) at EOF.
    pub truncated_tail_bytes: u64,
}

/// Append-only command log writer with configurable [`FsyncPolicy`].
pub struct AofWriter {
    path: PathBuf,
    writer: BufWriter<File>,
    policy: FsyncPolicy,
    last_sync: Instant,
    scratch: Vec<u8>,
    commands_appended: u64,
    bytes_appended: u64,
    flushes_total: u64,
    syncs_total: u64,
    dirty: bool,
}

impl AofWriter {
    /// Opens or creates an AOF file at `path` in append mode.
    ///
    /// # Errors
    /// Returns [`AofError::Io`] if the file cannot be opened or created.
    pub fn open(path: impl AsRef<Path>, policy: FsyncPolicy) -> Result<Self, AofError> {
        let path_buf = path.as_ref().to_path_buf();
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path_buf)?;
        Ok(Self {
            path: path_buf,
            writer: BufWriter::with_capacity(256 * 1024, file),
            policy,
            last_sync: Instant::now(),
            scratch: Vec::with_capacity(256),
            commands_appended: 0,
            bytes_appended: 0,
            flushes_total: 0,
            syncs_total: 0,
            dirty: false,
        })
    }

    /// Appends a single RESP command (e.g. `&[b"SET", b"k", b"v"]`) to the log.
    ///
    /// Under [`FsyncPolicy::Always`], flushes the buffer and calls
    /// [`File::sync_data`] before returning.
    ///
    /// # Errors
    /// Returns [`AofError::Io`] on write, flush, or fsync failure.
    pub fn append(&mut self, args: &[&[u8]]) -> Result<(), AofError> {
        let mut buf = std::mem::take(&mut self.scratch);
        buf.clear();
        encode_aof_command(args, &mut buf);
        let res = self.append_raw(&buf);
        self.scratch = buf;
        res
    }

    /// Appends a pre-encoded RESP multibulk frame directly to the buffered AOF
    /// stream without applying the fsync policy yet. Call
    /// [`AofWriter::apply_fsync_policy`] once after writing one or more frames
    /// to support coalesced group commit.
    ///
    /// # Errors
    /// Returns [`AofError::Io`] on write failure.
    pub fn append_raw_buffered(&mut self, encoded: &[u8]) -> Result<(), AofError> {
        self.writer.write_all(encoded)?;
        self.commands_appended += 1;
        self.bytes_appended += encoded.len() as u64;
        self.dirty = true;
        Ok(())
    }

    /// Applies the configured [`FsyncPolicy`] to buffered writes.
    ///
    /// Under [`FsyncPolicy::Always`], flushes the buffer and calls
    /// [`File::sync_data`] before returning.
    ///
    /// # Errors
    /// Returns [`AofError::Io`] on flush or fsync failure.
    pub fn apply_fsync_policy(&mut self) -> Result<(), AofError> {
        match self.policy {
            FsyncPolicy::Always => {
                self.writer.flush()?;
                self.flushes_total += 1;
                self.writer.get_ref().sync_data()?;
                self.syncs_total += 1;
                self.last_sync = Instant::now();
                self.dirty = false;
            }
            FsyncPolicy::EverySec => {
                if (self.commands_appended & 4095) == 0
                    && self.last_sync.elapsed() >= Duration::from_secs(1)
                {
                    self.writer.flush()?;
                    self.flushes_total += 1;
                    self.writer.get_ref().sync_data()?;
                    self.syncs_total += 1;
                    self.last_sync = Instant::now();
                    self.dirty = false;
                }
            }
            FsyncPolicy::No => {}
        }
        Ok(())
    }

    /// Appends a pre-encoded RESP multibulk frame directly to the buffered AOF
    /// stream and applies the configured [`FsyncPolicy`].
    ///
    /// # Errors
    /// Returns [`AofError::Io`] on write, flush, or fsync failure.
    pub fn append_raw(&mut self, encoded: &[u8]) -> Result<(), AofError> {
        self.append_raw_buffered(encoded)?;
        self.apply_fsync_policy()
    }

    /// Appends a batch of commands in one buffered write, applying the
    /// configured [`FsyncPolicy`] once at the end of the batch.
    ///
    /// # Errors
    /// Returns [`AofError::Io`] on write, flush, or fsync failure.
    pub fn append_batch<S: AsRef<[u8]>>(&mut self, commands: &[&[S]]) -> Result<(), AofError> {
        let mut refs: Vec<&[u8]> = Vec::new();
        for cmd in commands {
            refs.clear();
            for arg in *cmd {
                refs.push(arg.as_ref());
            }
            self.scratch.clear();
            encode_aof_command(&refs, &mut self.scratch);
            self.writer.write_all(&self.scratch)?;
            self.commands_appended += 1;
            self.bytes_appended += self.scratch.len() as u64;
            self.dirty = true;
        }
        match self.policy {
            FsyncPolicy::Always => {
                self.writer.flush()?;
                self.flushes_total += 1;
                self.writer.get_ref().sync_data()?;
                self.syncs_total += 1;
                self.last_sync = Instant::now();
                self.dirty = false;
            }
            FsyncPolicy::EverySec => {
                if self.last_sync.elapsed() >= Duration::from_secs(1) {
                    self.writer.flush()?;
                    self.flushes_total += 1;
                    self.writer.get_ref().sync_data()?;
                    self.syncs_total += 1;
                    self.last_sync = Instant::now();
                    self.dirty = false;
                }
            }
            FsyncPolicy::No => {}
        }
        Ok(())
    }

    /// Flushes and fsyncs buffered bytes if any un-synced writes are pending
    /// (called periodically by the server for [`FsyncPolicy::EverySec`]).
    ///
    /// # Errors
    /// Returns [`AofError::Io`] if flushing or syncing fails.
    pub fn sync_if_dirty(&mut self) -> Result<(), AofError> {
        if self.dirty {
            self.writer.flush()?;
            self.flushes_total += 1;
            self.writer.get_ref().sync_data()?;
            self.syncs_total += 1;
            self.last_sync = Instant::now();
            self.dirty = false;
        }
        Ok(())
    }

    /// Flushes buffered user-space bytes to the OS page cache (`write(2)`)
    /// without calling `sync_data()`, if any un-flushed bytes are present.
    ///
    /// Called periodically by the server under [`FsyncPolicy::No`] so an idle
    /// server does not leave acknowledged writes stranded indefinitely in the
    /// user-space `BufWriter`. Leaves `dirty` unchanged because no `fsync` has
    /// been issued.
    ///
    /// # Errors
    /// Returns [`AofError::Io`] if flushing fails.
    pub fn flush_buffered_to_page_cache(&mut self) -> Result<(), AofError> {
        if !self.writer.buffer().is_empty() {
            self.writer.flush()?;
            self.flushes_total += 1;
        }
        Ok(())
    }

    /// Returns `true` if un-flushed bytes are currently sitting in the
    /// user-space `BufWriter`.
    #[must_use]
    pub fn has_buffered_bytes(&self) -> bool {
        !self.writer.buffer().is_empty()
    }

    /// Returns `true` if any writes have been appended since the last fsync.
    #[must_use]
    pub const fn is_dirty(&self) -> bool {
        self.dirty
    }

    /// Returns the total number of explicit user-space buffer flushes completed
    /// by this writer.
    #[must_use]
    pub const fn flushes_total(&self) -> u64 {
        self.flushes_total
    }

    /// Returns the total number of `sync_data`/`sync_all` calls completed by
    /// this writer.
    #[must_use]
    pub const fn syncs_total(&self) -> u64 {
        self.syncs_total
    }

    /// Flushes all buffered bytes and fsyncs the file to disk (graceful shutdown).
    ///
    /// # Errors
    /// Returns [`AofError::Io`] if flushing or syncing fails.
    pub fn flush_and_sync(&mut self) -> Result<(), AofError> {
        self.writer.flush()?;
        self.flushes_total += 1;
        self.writer.get_ref().sync_all()?;
        self.syncs_total += 1;
        self.last_sync = Instant::now();
        self.dirty = false;
        Ok(())
    }

    /// Returns the filesystem path of this AOF file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Returns the total number of commands appended since this writer opened.
    #[must_use]
    pub const fn commands_appended(&self) -> u64 {
        self.commands_appended
    }

    /// Returns the total number of bytes appended since this writer opened.
    #[must_use]
    pub const fn bytes_appended(&self) -> u64 {
        self.bytes_appended
    }
}

/// Unbuffered append-only AOF file handle for callers that manage their own
/// staging buffer outside the I/O lock (Redesign D, `#139` / `#84`).
///
/// Unlike [`AofWriter`], `AofFile` holds no user-space `BufWriter`: each call
/// to [`AofFile::write_all_to_page_cache`] writes the caller-provided slice
/// directly to the OS page cache (`write(2)`), allowing callers to swap a
/// `Vec<u8>` staging buffer under a short memory lock and execute `write(2)`
/// under a separate I/O lock.
pub struct AofFile {
    path: PathBuf,
    file: File,
    policy: FsyncPolicy,
    last_sync: Instant,
    bytes_written: u64,
    flushes_total: u64,
    syncs_total: u64,
    dirty: bool,
}

impl AofFile {
    /// Opens or creates an AOF file at `path` in append mode without user-space
    /// buffering.
    ///
    /// # Errors
    /// Returns [`AofError::Io`] if the file cannot be opened or created.
    pub fn open(path: impl AsRef<Path>, policy: FsyncPolicy) -> Result<Self, AofError> {
        let path_buf = path.as_ref().to_path_buf();
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path_buf)?;
        Ok(Self::from_parts(path_buf, file, policy))
    }

    fn from_parts(path: PathBuf, file: File, policy: FsyncPolicy) -> Self {
        Self {
            path,
            file,
            policy,
            last_sync: Instant::now(),
            bytes_written: 0,
            flushes_total: 0,
            syncs_total: 0,
            dirty: false,
        }
    }

    /// Writes `bytes` directly to the OS page cache via `write(2)` without
    /// calling `sync_data()`.
    ///
    /// Empty slices are a no-op (leaving `flushes_total` and `dirty` unchanged).
    /// Non-empty writes set `dirty = true` so subsequent `EverySec` ticks or
    /// shutdown syncs know un-fsynced bytes exist in the page cache.
    ///
    /// # Partial-prefix contract
    /// On error (including short writes), a partial prefix of `bytes` may
    /// already have reached disk. Callers MUST latch an AOF fault so no
    /// subsequent frames are appended behind the partial prefix; [`replay_aof`]
    /// with `truncate_incomplete_tail = true` will then discard the torn tail
    /// cleanly at EOF on restart.
    ///
    /// # Errors
    /// Returns [`AofError::Io`] on write failure (including short writes).
    pub fn write_all_to_page_cache(&mut self, bytes: &[u8]) -> Result<(), AofError> {
        if bytes.is_empty() {
            return Ok(());
        }
        self.file.write_all(bytes)?;
        self.bytes_written += bytes.len() as u64;
        self.flushes_total += 1;
        self.dirty = true;
        Ok(())
    }

    /// Calls `File::sync_data()` if any writes have been pushed to the page
    /// cache since the last sync, clearing `dirty`.
    ///
    /// # Errors
    /// Returns [`AofError::Io`] if `sync_data()` fails.
    pub fn sync_data_if_dirty(&mut self) -> Result<(), AofError> {
        if self.dirty {
            self.file.sync_data()?;
            self.syncs_total += 1;
            self.last_sync = Instant::now();
            self.dirty = false;
        }
        Ok(())
    }

    /// Unconditionally calls `File::sync_data()`, clearing `dirty`.
    ///
    /// # Errors
    /// Returns [`AofError::Io`] if `sync_data()` fails.
    pub fn sync_data(&mut self) -> Result<(), AofError> {
        self.file.sync_data()?;
        self.syncs_total += 1;
        self.last_sync = Instant::now();
        self.dirty = false;
        Ok(())
    }

    /// Unconditionally calls `File::sync_all()` (graceful shutdown), clearing
    /// `dirty`.
    ///
    /// # Errors
    /// Returns [`AofError::Io`] if `sync_all()` fails.
    pub fn sync_all(&mut self) -> Result<(), AofError> {
        self.file.sync_all()?;
        self.syncs_total += 1;
        self.last_sync = Instant::now();
        self.dirty = false;
        Ok(())
    }

    /// Returns the filesystem path of this AOF file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Returns the configured [`FsyncPolicy`].
    #[must_use]
    pub const fn policy(&self) -> FsyncPolicy {
        self.policy
    }

    /// Returns `true` if bytes have been written to the page cache since the
    /// last fsync.
    #[must_use]
    pub const fn is_dirty(&self) -> bool {
        self.dirty
    }

    /// Returns the total number of non-empty `write_all_to_page_cache` calls
    /// completed on this handle.
    #[must_use]
    pub const fn flushes_total(&self) -> u64 {
        self.flushes_total
    }

    /// Returns the total number of `sync_data`/`sync_all` calls completed on
    /// this handle.
    #[must_use]
    pub const fn syncs_total(&self) -> u64 {
        self.syncs_total
    }

    /// Returns the total number of bytes written to the OS page cache since
    /// this handle opened.
    #[must_use]
    pub const fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    /// Returns the timestamp of the most recent sync (or open).
    #[must_use]
    pub const fn last_sync(&self) -> Instant {
        self.last_sync
    }
}

/// Replays all complete RESP commands from `path`, invoking `on_command` for
/// each command in order.
///
/// If `truncate_incomplete_tail` is `true` and the file ends with an incomplete
/// trailing record (e.g. from `SIGKILL` mid-write), the file is truncated to
/// the exact byte offset of the last complete command so subsequent appends
/// remain valid.
///
/// # Errors
/// Returns [`AofError::Io`] on filesystem failure, [`AofError::Protocol`] if
/// malformed bytes appear inside the log, or [`AofError::Apply`] if
/// `on_command` returns an error.
pub fn replay_aof<F>(
    path: impl AsRef<Path>,
    truncate_incomplete_tail: bool,
    mut on_command: F,
) -> Result<AofReplayStats, AofError>
where
    F: FnMut(&[&[u8]]) -> Result<(), String>,
{
    let path_ref = path.as_ref();
    let file = File::open(path_ref)?;
    let mut reader = BufReader::with_capacity(256 * 1024, file);
    let limits = ParseLimits::default();

    let mut buf: Vec<u8> = Vec::with_capacity(256 * 1024);
    let mut read_chunk = vec![0u8; 128 * 1024];

    let mut commands_replayed: u64 = 0;
    let mut bytes_consumed: u64 = 0;
    let mut committed_bytes: u64 = 0;
    let mut in_tx = false;
    let mut tx_start_offset: u64 = 0;
    let mut tx_commands: Vec<Vec<Vec<u8>>> = Vec::new();
    let mut eof = false;

    loop {
        if !eof && buf.len() < 64 * 1024 {
            let n = reader.read(&mut read_chunk)?;
            if n == 0 {
                eof = true;
            } else {
                buf.extend_from_slice(&read_chunk[..n]);
            }
        }

        let mut offset = 0usize;
        let mut need_more = false;
        {
            let mut args: Vec<&[u8]> = Vec::with_capacity(16);
            while offset < buf.len() {
                match parse_command_into(&buf[offset..], &mut args, limits) {
                    Ok(CommandStatus::Complete { consumed }) => {
                        let cmd_offset = bytes_consumed;
                        offset += consumed;
                        bytes_consumed += consumed as u64;
                        if args.is_empty() {
                            continue;
                        }
                        if args.len() == 1 && args[0].eq_ignore_ascii_case(b"MULTI") {
                            if in_tx {
                                return Err(AofError::Apply(format!(
                                    "nested MULTI in AOF at byte offset {cmd_offset}"
                                )));
                            }
                            in_tx = true;
                            tx_start_offset = cmd_offset;
                            tx_commands.clear();
                        } else if args.len() == 1 && args[0].eq_ignore_ascii_case(b"EXEC") {
                            if !in_tx {
                                return Err(AofError::Apply(format!(
                                    "stray EXEC without MULTI in AOF at byte offset {cmd_offset}"
                                )));
                            }
                            for qcmd in tx_commands.drain(..) {
                                let refs: Vec<&[u8]> = qcmd.iter().map(Vec::as_slice).collect();
                                on_command(&refs).map_err(AofError::Apply)?;
                                commands_replayed += 1;
                            }
                            in_tx = false;
                            committed_bytes = bytes_consumed;
                        } else if args.len() == 1 && args[0].eq_ignore_ascii_case(b"DISCARD") {
                            return Err(AofError::Apply(format!(
                                "unexpected DISCARD in AOF at byte offset {cmd_offset}"
                            )));
                        } else if in_tx {
                            if !is_aof_mutating_command(args[0]) {
                                let safe: String = args[0]
                                    .iter()
                                    .take(32)
                                    .map(|&b| {
                                        if b.is_ascii_graphic() {
                                            char::from(b)
                                        } else {
                                            '?'
                                        }
                                    })
                                    .collect();
                                return Err(AofError::Apply(format!(
                                    "unexpected command '{safe}' inside MULTI block at byte offset {cmd_offset}"
                                )));
                            }
                            tx_commands.push(args.iter().map(|a| a.to_vec()).collect());
                        } else {
                            on_command(&args).map_err(AofError::Apply)?;
                            commands_replayed += 1;
                            committed_bytes = bytes_consumed;
                        }
                    }
                    Ok(CommandStatus::Incomplete) => {
                        need_more = true;
                        break;
                    }
                    Err(error) => {
                        return Err(AofError::Protocol {
                            offset: bytes_consumed,
                            error,
                        });
                    }
                }
            }
        }

        if offset > 0 {
            buf.drain(..offset);
        }

        if need_more {
            if eof {
                break;
            }
            let n = reader.read(&mut read_chunk)?;
            if n == 0 {
                eof = true;
            } else {
                buf.extend_from_slice(&read_chunk[..n]);
            }
        } else if eof && buf.is_empty() {
            break;
        }
    }

    let trailing_partial_bytes = buf.len() as u64;
    let truncated_tail_bytes = if in_tx {
        (bytes_consumed - tx_start_offset) + trailing_partial_bytes
    } else {
        trailing_partial_bytes
    };
    drop(reader);

    if truncated_tail_bytes > 0 {
        if trailing_partial_bytes > 0 && tail_contains_subsequent_frame(&buf) {
            return Err(AofError::Protocol {
                offset: bytes_consumed,
                error: RespError::InvalidLength,
            });
        }
        if !truncate_incomplete_tail {
            return Err(AofError::Protocol {
                offset: if in_tx {
                    tx_start_offset
                } else {
                    bytes_consumed
                },
                error: RespError::InvalidLength,
            });
        }
        if in_tx && !tx_commands.is_empty() {
            // Preserve any discarded complete commands from an unterminated
            // MULTI block in a synced sidecar file and emit a loud error before
            // truncating so a missing EXEC marker mid-log never destroys data
            // silently. Use `create_new(true)` and step the sequence counter so
            // repeated recoveries (e.g. PID 1 in a container) never overwrite
            // an earlier backup, and preserve the AOF's file permissions.
            let base_name = path_ref
                .file_name()
                .map_or_else(|| "aof".to_string(), |s| s.to_string_lossy().into_owned());
            let mut src = File::open(path_ref)?;
            let src_perms = src.metadata()?.permissions();
            std::io::Seek::seek(&mut src, std::io::SeekFrom::Start(committed_bytes))?;

            let (bak_path, mut bak_file) = loop {
                let seq = AOF_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
                let bak_name = format!("{base_name}.truncated.{}.{seq}.bak", std::process::id());
                let candidate = path_ref.with_file_name(bak_name);
                let mut opts = OpenOptions::new();
                opts.write(true).create_new(true);
                #[cfg(unix)]
                {
                    use std::os::unix::fs::OpenOptionsExt;
                    use std::os::unix::fs::PermissionsExt;
                    opts.mode(src_perms.mode() & 0o777);
                }
                match opts.open(&candidate) {
                    Ok(f) => break (candidate, f),
                    Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
                    Err(e) => return Err(AofError::Io(e)),
                }
            };
            std::fs::set_permissions(&bak_path, src_perms)?;
            std::io::copy(&mut src, &mut bak_file)?;
            bak_file.sync_all()?;
            drop(bak_file);
            drop(src);
            // Persist the sidecar directory entry before truncating the AOF.
            crate::sync_parent_dir(&bak_path)?;

            eprintln!(
                "ERROR: AOF replay discarding unterminated MULTI block ({} complete command(s), {} bytes at offset {}); preserved discarded tail at {}",
                tx_commands.len(),
                truncated_tail_bytes,
                tx_start_offset,
                bak_path.display()
            );
        }
        let f = OpenOptions::new().write(true).open(path_ref)?;
        f.set_len(committed_bytes)?;
        f.sync_all()?;
    }

    Ok(AofReplayStats {
        commands_replayed,
        bytes_consumed: committed_bytes,
        truncated_tail_bytes,
    })
}

/// Detects whether an incomplete AOF tail contains a subsequent RESP multibulk
/// header (`\r\n*<digits>\r\n$`), which indicates mid-file corruption (e.g. an
/// inflated bulk length) rather than a single torn command at EOF.
fn tail_contains_subsequent_frame(buf: &[u8]) -> bool {
    let mut i = 0usize;
    while i + 5 < buf.len() {
        if buf[i] == b'\r' && buf[i + 1] == b'\n' && buf[i + 2] == b'*' {
            let mut j = i + 3;
            let digit_start = j;
            while j < buf.len() && buf[j].is_ascii_digit() {
                j += 1;
            }
            if j > digit_start
                && j + 2 < buf.len()
                && buf[j] == b'\r'
                && buf[j + 1] == b'\n'
                && buf[j + 2] == b'$'
            {
                return true;
            }
        }
        i += 1;
    }
    false
}

/// Atomically rewrites `target_path` by writing all compacted commands yielded
/// by `write_commands` to a sibling temporary file, fsyncing it, renaming it
/// over `target_path`, and fsyncing the parent directory.
///
/// Removes the temporary file on every error path (write, flush, sync, or
/// rename) and returns the original error.
///
/// # Errors
/// Returns [`AofError::Io`] on write, sync, or rename failure.
pub fn rewrite_aof_atomic<F>(
    target_path: impl AsRef<Path>,
    write_commands: F,
) -> Result<u64, AofError>
where
    F: FnMut(&mut AofRewriteSink) -> Result<(), AofError>,
{
    let target = target_path.as_ref();
    let (total, _writer) = rewrite_aof_atomic_inner(target, false, write_commands)?;
    crate::sync_parent_dir(target)?;
    Ok(total)
}

/// Atomically rewrites `target_path` and opens the replacement [`AofWriter`]
/// on the temporary file **before** renaming it over `target_path`.
///
/// Opening the append handle before `rename` ensures a reopen failure (for
/// example under a restrictive `umask` or permission change) leaves the
/// original AOF file and caller's existing writer intact instead of pointing at
/// an unlinked inode. Removes the temporary file on every error path and
/// returns the original error.
///
/// Callers should install the returned [`AofWriter`] immediately and then call
/// [`crate::sync_parent_dir`] on `target_path` so any post-rename directory
/// sync error can latch the caller's fault state without leaving the old
/// unlinked writer installed.
///
/// # Errors
/// Returns [`AofError::Io`] on write, flush, sync, open, or rename failure.
pub fn rewrite_aof_atomic_and_open<F>(
    target_path: impl AsRef<Path>,
    policy: FsyncPolicy,
    write_commands: F,
) -> Result<(u64, AofWriter), AofError>
where
    F: FnMut(&mut AofRewriteSink) -> Result<(), AofError>,
{
    let target = target_path.as_ref();
    let (total, file_opt) = rewrite_aof_atomic_inner(target, true, write_commands)?;
    let append_file = file_opt.ok_or_else(|| {
        AofError::Io(io::Error::other(
            "rewrite_aof_atomic_inner did not return a File",
        ))
    })?;
    let writer = AofWriter {
        path: target.to_path_buf(),
        writer: BufWriter::with_capacity(256 * 1024, append_file),
        policy,
        last_sync: Instant::now(),
        scratch: Vec::with_capacity(256),
        commands_appended: 0,
        bytes_appended: 0,
        flushes_total: 0,
        syncs_total: 0,
        dirty: false,
    };
    Ok((total, writer))
}

/// Atomically rewrites `target_path` and opens the replacement unbuffered
/// [`AofFile`] handle *before* the rename replaces `target_path`.
///
/// Mirrors [`rewrite_aof_atomic_and_open`] for callers using the split
/// buffer-swap [`AofFile`] API. This function does **not** fsync the parent
/// directory: the caller MUST install the returned [`AofFile`] immediately and
/// then call [`crate::sync_parent_dir`] on `target_path` to make the rename
/// durable across power loss.
///
/// # Errors
/// Returns [`AofError::Io`] on write, flush, sync, open, or rename failure.
pub fn rewrite_aof_atomic_and_open_file<F>(
    target_path: impl AsRef<Path>,
    policy: FsyncPolicy,
    write_commands: F,
) -> Result<(u64, AofFile), AofError>
where
    F: FnMut(&mut AofRewriteSink) -> Result<(), AofError>,
{
    let target = target_path.as_ref();
    let (total, file_opt) = rewrite_aof_atomic_inner(target, true, write_commands)?;
    let append_file = file_opt.ok_or_else(|| {
        AofError::Io(io::Error::other(
            "rewrite_aof_atomic_inner did not return a File",
        ))
    })?;
    Ok((
        total,
        AofFile::from_parts(target.to_path_buf(), append_file, policy),
    ))
}

fn rewrite_aof_atomic_inner<F>(
    target: &Path,
    reopen_append: bool,
    mut write_commands: F,
) -> Result<(u64, Option<File>), AofError>
where
    F: FnMut(&mut AofRewriteSink) -> Result<(), AofError>,
{
    let mut tmp_name = target
        .file_name()
        .map_or_else(|| "aof".to_string(), |s| s.to_string_lossy().into_owned());
    let seq = AOF_TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    tmp_name.push_str(&format!(".rewrite.{}.{seq}.tmp", std::process::id()));
    let tmp_path = target.with_file_name(tmp_name);

    let file = OpenOptions::new()
        .create(true)
        .write(true)
        .truncate(true)
        .open(&tmp_path)?;
    // Declared before `sink` and `reopened` so open file handles drop before
    // `TempFileGuard::drop` unlinks `tmp_path` on any error path.
    let mut tmp_guard = crate::TempFileGuard::new(tmp_path.clone());

    let total = {
        let mut sink = AofRewriteSink {
            writer: BufWriter::with_capacity(256 * 1024, file),
            scratch: Vec::with_capacity(256),
            commands_written: 0,
        };
        write_commands(&mut sink)?;
        sink.writer.flush()?;
        sink.writer.get_ref().sync_all()?;
        sink.commands_written
    };

    // Open the replacement append handle on `tmp_path` BEFORE renaming so an
    // open error leaves `target` and the caller's old writer untouched.
    let reopened = if reopen_append {
        Some(OpenOptions::new().append(true).open(&tmp_path)?)
    } else {
        None
    };

    std::fs::rename(&tmp_path, target)?;
    tmp_guard.disarm();
    Ok((total, reopened))
}

/// Sink passed to the closure in [`rewrite_aof_atomic`].
pub struct AofRewriteSink {
    writer: BufWriter<File>,
    scratch: Vec<u8>,
    commands_written: u64,
}

impl AofRewriteSink {
    /// Writes one compacted command into the temporary rewrite file.
    ///
    /// # Errors
    /// Returns [`AofError::Io`] on write failure.
    pub fn write_command(&mut self, args: &[&[u8]]) -> Result<(), AofError> {
        self.scratch.clear();
        encode_aof_command(args, &mut self.scratch);
        self.writer.write_all(&self.scratch)?;
        self.commands_written += 1;
        Ok(())
    }

    /// Copies already-encoded, complete RESP command frames verbatim into the
    /// temporary rewrite file.
    ///
    /// The caller guarantees `frames` is a whole number of valid AOF frames (for
    /// example, a byte range of a live AOF that starts and ends on frame
    /// boundaries). The bytes are not parsed, so they do not advance the
    /// command count returned by the rewrite.
    ///
    /// # Errors
    /// Returns [`AofError::Io`] on write failure.
    pub fn write_raw_frames(&mut self, frames: &[u8]) -> Result<(), AofError> {
        self.writer.write_all(frames)?;
        Ok(())
    }

    /// Flushes buffered bytes and calls `sync_data()` on the temporary rewrite
    /// file, so a later final sync only has to cover bytes written after this
    /// call.
    ///
    /// # Errors
    /// Returns [`AofError::Io`] on flush or sync failure.
    pub fn flush_and_sync_data(&mut self) -> Result<(), AofError> {
        self.writer.flush()?;
        self.writer.get_ref().sync_data()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    fn unique_temp_path(label: &str) -> PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!(
            "expanse-kv-aof-{label}-{}-{id}.aof",
            std::process::id()
        ))
    }

    #[test]
    fn append_and_replay_roundtrip() {
        let path = unique_temp_path("roundtrip");
        {
            let mut w = AofWriter::open(&path, FsyncPolicy::Always).unwrap();
            w.append(&[b"SET", b"alpha", b"1"]).unwrap();
            w.append(&[b"HSET", b"h1", b"f1", b"v1"]).unwrap();
            w.append(&[b"ZADD", b"z1", b"3.5", b"m1"]).unwrap();
            w.flush_and_sync().unwrap();
            assert_eq!(w.commands_appended(), 3);
        }

        let mut seen: Vec<Vec<Vec<u8>>> = Vec::new();
        let stats = replay_aof(&path, false, |args| {
            seen.push(args.iter().map(|s| s.to_vec()).collect());
            Ok(())
        })
        .unwrap();

        assert_eq!(stats.commands_replayed, 3);
        assert_eq!(stats.truncated_tail_bytes, 0);
        assert_eq!(
            seen[0],
            vec![b"SET".to_vec(), b"alpha".to_vec(), b"1".to_vec()]
        );
        assert_eq!(
            seen[1],
            vec![
                b"HSET".to_vec(),
                b"h1".to_vec(),
                b"f1".to_vec(),
                b"v1".to_vec()
            ]
        );
        assert_eq!(
            seen[2],
            vec![
                b"ZADD".to_vec(),
                b"z1".to_vec(),
                b"3.5".to_vec(),
                b"m1".to_vec()
            ]
        );
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn sigkill_truncated_tail_recovers_all_committed_commands() {
        let path = unique_temp_path("sigkill");
        let committed_len;
        {
            let mut w = AofWriter::open(&path, FsyncPolicy::Always).unwrap();
            w.append(&[b"SET", b"k1", b"v1"]).unwrap();
            w.append(&[b"SET", b"k2", b"v2"]).unwrap();
            w.flush_and_sync().unwrap();
            committed_len = w.bytes_appended();
        }

        // Simulate a partial in-flight write interrupted by SIGKILL.
        let mut partial = Vec::new();
        encode_aof_command(
            &[
                b"SET".as_slice(),
                b"k3".as_slice(),
                b"value-not-finished".as_slice(),
            ],
            &mut partial,
        );
        for cut in 1..partial.len() {
            let cut_path = unique_temp_path(&format!("cut-{cut}"));
            let mut full = std::fs::read(&path).unwrap();
            full.extend_from_slice(&partial[..cut]);
            std::fs::write(&cut_path, &full).unwrap();

            let mut replayed = Vec::new();
            let stats = replay_aof(&cut_path, true, |args| {
                replayed.push(args[1].to_vec());
                Ok(())
            })
            .unwrap();

            assert_eq!(stats.commands_replayed, 2, "cut={cut}");
            assert_eq!(stats.bytes_consumed, committed_len, "cut={cut}");
            assert_eq!(stats.truncated_tail_bytes, cut as u64, "cut={cut}");
            assert_eq!(replayed, vec![b"k1".to_vec(), b"k2".to_vec()]);
            assert_eq!(
                std::fs::metadata(&cut_path).unwrap().len(),
                committed_len,
                "file should be truncated cleanly at cut={cut}"
            );
            std::fs::remove_file(&cut_path).unwrap();
        }

        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn atomic_rewrite_replaces_aof() {
        let path = unique_temp_path("rewrite");
        {
            let mut w = AofWriter::open(&path, FsyncPolicy::No).unwrap();
            w.append(&[b"SET", b"k", b"old1"]).unwrap();
            w.append(&[b"SET", b"k", b"old2"]).unwrap();
            w.append(&[b"SET", b"k", b"final"]).unwrap();
            w.flush_and_sync().unwrap();
        }

        let written =
            rewrite_aof_atomic(&path, |sink| sink.write_command(&[b"SET", b"k", b"final"]))
                .unwrap();
        assert_eq!(written, 1);

        let mut seen = Vec::new();
        let stats = replay_aof(&path, false, |args| {
            seen.push(args[2].to_vec());
            Ok(())
        })
        .unwrap();
        assert_eq!(stats.commands_replayed, 1);
        assert_eq!(seen, vec![b"final".to_vec()]);
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn rewrite_aof_atomic_cleans_up_temp_file_on_rename_error() {
        let dir =
            std::env::temp_dir().join(format!("expanse-kv-aof-tmp-cleanup-{}", std::process::id()));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).unwrap();
        }
        // Create `target` as a directory so write + flush + sync + pre-rename
        // open all succeed, and `std::fs::rename(&tmp_path, &target)` fails.
        let target_dir = dir.join("appendonly.aof");
        std::fs::create_dir_all(&target_dir).unwrap();

        let err1 = rewrite_aof_atomic(&target_dir, |sink| {
            sink.write_command(&[b"SET", b"k", b"v"])
        });
        assert!(matches!(err1, Err(AofError::Io(_))));

        let err2 = rewrite_aof_atomic_and_open(&target_dir, FsyncPolicy::Always, |sink| {
            sink.write_command(&[b"SET", b"k", b"v"])
        });
        assert!(matches!(err2, Err(AofError::Io(_))));

        let leftover_tmps: Vec<_> = std::fs::read_dir(&dir)
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|name| name.ends_with(".tmp"))
            .collect();
        std::fs::remove_dir_all(&dir).unwrap();
        assert!(
            leftover_tmps.is_empty(),
            "rewrite_aof_atomic leaked temp file(s) on rename error: {leftover_tmps:?}"
        );
    }

    #[test]
    fn replay_multi_exec_atomic_truncation_and_malformed_rejection() {
        let dir = std::env::temp_dir().join(format!(
            "expanse-kv-multi-exec-replay-{}",
            std::process::id()
        ));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).unwrap();
        }
        std::fs::create_dir_all(&dir).unwrap();

        // 1. Build a valid AOF with a plain command (backwards-compat) followed
        // by a MULTI ... EXEC transaction.
        let path = dir.join("valid.aof");
        let pre_len: u64;
        {
            let mut w = AofWriter::open(&path, FsyncPolicy::Always).unwrap();
            w.append(&[b"SET", b"pre", b"0"]).unwrap();
            pre_len = std::fs::metadata(&path).unwrap().len();
            w.append(&[b"MULTI"]).unwrap();
            w.append(&[b"SET", b"tx1", b"a"]).unwrap();
            w.append(&[b"SET", b"tx2", b"b"]).unwrap();
            w.append(&[b"EXEC"]).unwrap();
            w.flush_and_sync().unwrap();
        }
        let full_bytes = std::fs::read(&path).unwrap();

        // Full replay applies pre + both tx commands atomically.
        let mut seen = Vec::new();
        let stats = replay_aof(&path, false, |args| {
            seen.push((args[1].to_vec(), args[2].to_vec()));
            Ok(())
        })
        .unwrap();
        assert_eq!(stats.commands_replayed, 3);
        assert_eq!(stats.truncated_tail_bytes, 0);
        assert_eq!(
            seen,
            vec![
                (b"pre".to_vec(), b"0".to_vec()),
                (b"tx1".to_vec(), b"a".to_vec()),
                (b"tx2".to_vec(), b"b".to_vec()),
            ]
        );

        // 2. Truncate at every byte inside the MULTI ... EXEC block (after
        // `pre_len` and before `full_bytes.len()`): replay must discard the
        // entire incomplete transaction and truncate back to `pre_len`.
        let cut_path = dir.join("cut.aof");
        for cut in (pre_len as usize + 1)..full_bytes.len() {
            std::fs::write(&cut_path, &full_bytes[..cut]).unwrap();
            let mut cut_seen = Vec::new();
            let cut_stats = replay_aof(&cut_path, true, |args| {
                cut_seen.push(args[1].to_vec());
                Ok(())
            })
            .unwrap();
            assert_eq!(
                cut_seen,
                vec![b"pre".to_vec()],
                "cut at byte {cut}: incomplete MULTI block must not partially apply"
            );
            assert_eq!(cut_stats.bytes_consumed, pre_len);
            assert_eq!(std::fs::metadata(&cut_path).unwrap().len(), pre_len);
        }

        // Unterminated trailing MULTI with truncate_incomplete_tail=false errors.
        let mid_tx_cut = (pre_len as usize) + (full_bytes.len() - pre_len as usize) / 2;
        std::fs::write(&cut_path, &full_bytes[..mid_tx_cut]).unwrap();
        let err_unterm = replay_aof(&cut_path, false, |_| Ok(()));
        assert!(matches!(err_unterm, Err(AofError::Protocol { .. })));

        // 3. Damage case A: corrupted EXEC marker (`EXEC` -> `EXEB`) mid-log
        // followed by 20 durable SETs must fail loud and leave the file intact.
        let damaged_path = dir.join("damaged-exec.aof");
        let mut damaged_raw = Vec::new();
        encode_aof_command(&[b"SET", b"pre", b"0"], &mut damaged_raw);
        encode_aof_command(&[b"MULTI"], &mut damaged_raw);
        encode_aof_command(&[b"SET", b"tx1", b"a"], &mut damaged_raw);
        encode_aof_command(&[b"EXEB"], &mut damaged_raw);
        for i in 0..20u32 {
            let k = format!("post{i}");
            encode_aof_command(&[b"SET", k.as_bytes(), b"v"], &mut damaged_raw);
        }
        std::fs::write(&damaged_path, &damaged_raw).unwrap();
        let damaged_res = replay_aof(&damaged_path, true, |_| Ok(()));
        assert!(
            matches!(damaged_res, Err(AofError::Apply(_))),
            "corrupted EXEB marker inside MULTI must be rejected, got {damaged_res:?}"
        );
        assert_eq!(
            std::fs::metadata(&damaged_path).unwrap().len(),
            damaged_raw.len() as u64,
            "corrupted EXEB file must not be truncated"
        );

        // 4. Damage case B: dropped EXEC marker mid-log followed by 20 SETs
        // must preserve the entire discarded tail in a sidecar `.bak` file
        // before truncating so complete commands are never destroyed silently.
        let bak_dir = dir.join("missing-exec-check");
        std::fs::create_dir_all(&bak_dir).unwrap();
        let missing_exec_path = bak_dir.join("missing-exec.aof");
        let mut missing_raw = Vec::new();
        encode_aof_command(&[b"SET", b"pre", b"0"], &mut missing_raw);
        let pre_only_len = missing_raw.len();
        encode_aof_command(&[b"MULTI"], &mut missing_raw);
        encode_aof_command(&[b"SET", b"tx1", b"a"], &mut missing_raw);
        for i in 0..20u32 {
            let k = format!("post{i}");
            encode_aof_command(&[b"SET", k.as_bytes(), b"v"], &mut missing_raw);
        }
        std::fs::write(&missing_exec_path, &missing_raw).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&missing_exec_path, std::fs::Permissions::from_mode(0o600))
                .unwrap();
        }
        let mut kept = Vec::new();
        let mstats = replay_aof(&missing_exec_path, true, |args| {
            kept.push(args[1].to_vec());
            Ok(())
        })
        .unwrap();
        assert_eq!(kept, vec![b"pre".to_vec()]);
        assert_eq!(mstats.bytes_consumed, pre_only_len as u64);

        // Run a second recovery on the same path (simulating container PID 1
        // restart with a pre-existing backup): must create a second distinct
        // `.bak` file via `create_new` and never overwrite the first.
        std::fs::write(&missing_exec_path, &missing_raw).unwrap();
        let _mstats2 = replay_aof(&missing_exec_path, true, |_| Ok(())).unwrap();

        let bak_files: Vec<_> = std::fs::read_dir(&bak_dir)
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| e.path())
            .filter(|p| p.extension().is_some_and(|ext| ext == "bak"))
            .collect();
        assert_eq!(
            bak_files.len(),
            2,
            "two consecutive recoveries must produce 2 distinct .bak files without overwriting"
        );
        for bak in &bak_files {
            assert_eq!(
                std::fs::read(bak).unwrap(),
                missing_raw[pre_only_len..],
                "sidecar .bak must contain the exact discarded tail bytes"
            );
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                let mode = std::fs::metadata(bak).unwrap().permissions().mode() & 0o777;
                assert_eq!(
                    mode, 0o600,
                    "sidecar .bak must inherit the AOF file permissions (0600), got {mode:o}"
                );
            }
        }

        // 5. Reject nested MULTI, stray EXEC, and unexpected DISCARD.
        let bad_cases: &[(&str, &[&[&[u8]]])] = &[
            (
                "nested_multi",
                &[
                    &[b"MULTI"],
                    &[b"SET", b"a", b"1"],
                    &[b"MULTI"],
                    &[b"SET", b"b", b"2"],
                    &[b"EXEC"],
                ],
            ),
            ("stray_exec", &[&[b"SET", b"a", b"1"], &[b"EXEC"]]),
            (
                "unexpected_discard",
                &[&[b"MULTI"], &[b"SET", b"a", b"1"], &[b"DISCARD"]],
            ),
        ];
        for (name, cmds) in bad_cases {
            let mut raw = Vec::new();
            for cmd in *cmds {
                encode_aof_command(cmd, &mut raw);
            }
            std::fs::write(&cut_path, &raw).unwrap();
            let res = replay_aof(&cut_path, true, |_| Ok(()));
            assert!(
                matches!(res, Err(AofError::Apply(_))),
                "malformed case `{name}` must be rejected, got {res:?}"
            );
        }

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn flush_buffered_to_page_cache_under_no_writes_without_sync_and_preserves_dirty() {
        let path = unique_temp_path("no-tick-flush");
        let mut w = AofWriter::open(&path, FsyncPolicy::No).unwrap();
        assert!(!w.has_buffered_bytes());
        assert!(!w.is_dirty());
        assert_eq!(w.flushes_total(), 0);
        assert_eq!(w.syncs_total(), 0);

        // No-op when buffer is empty.
        w.flush_buffered_to_page_cache().unwrap();
        assert_eq!(w.flushes_total(), 0);
        assert_eq!(w.syncs_total(), 0);

        // Small write sits in BufWriter until flushed.
        w.append(&[b"SET", b"idle_k", b"idle_v"]).unwrap();
        assert!(w.has_buffered_bytes());
        assert!(w.is_dirty());
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);

        // write(2)-only flush writes to OS page cache, never calls sync_data,
        // and leaves `dirty` set because no fsync has happened.
        w.flush_buffered_to_page_cache().unwrap();
        assert!(!w.has_buffered_bytes());
        assert!(w.is_dirty(), "write(2)-only flush must not clear dirty");
        assert_eq!(w.flushes_total(), 1);
        assert_eq!(w.syncs_total(), 0);
        assert!(std::fs::metadata(&path).unwrap().len() > 0);

        // Second call with empty buffer is a no-op.
        w.flush_buffered_to_page_cache().unwrap();
        assert_eq!(w.flushes_total(), 1);
        assert_eq!(w.syncs_total(), 0);

        // Graceful shutdown flush_and_sync still syncs and clears dirty.
        w.flush_and_sync().unwrap();
        assert!(!w.is_dirty());
        assert_eq!(w.syncs_total(), 1);

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn aof_file_split_api_writes_syncs_and_atomic_rewrites() {
        let path = unique_temp_path("aof-file-split");
        let mut f = AofFile::open(&path, FsyncPolicy::EverySec).unwrap();
        assert_eq!(f.path(), path.as_path());
        assert_eq!(f.policy(), FsyncPolicy::EverySec);
        assert!(!f.is_dirty());
        assert_eq!(f.flushes_total(), 0);
        assert_eq!(f.syncs_total(), 0);

        // Empty slice is a no-op.
        f.write_all_to_page_cache(&[]).unwrap();
        assert!(!f.is_dirty());
        assert_eq!(f.flushes_total(), 0);

        // Non-empty slice writes directly to OS page cache without syncing.
        let mut buf = Vec::new();
        encode_aof_command(&[b"SET", b"split_k", b"split_v"], &mut buf);
        f.write_all_to_page_cache(&buf).unwrap();
        assert!(f.is_dirty());
        assert_eq!(f.flushes_total(), 1);
        assert_eq!(f.syncs_total(), 0);
        assert_eq!(f.bytes_written(), buf.len() as u64);
        assert_eq!(std::fs::metadata(&path).unwrap().len(), buf.len() as u64);

        // sync_data_if_dirty syncs once and clears dirty; second call is no-op.
        f.sync_data_if_dirty().unwrap();
        assert!(!f.is_dirty());
        assert_eq!(f.syncs_total(), 1);
        f.sync_data_if_dirty().unwrap();
        assert_eq!(f.syncs_total(), 1);

        // Atomic rewrite + open replacement AofFile preserves live state and accepts new appends.
        let (written, mut f2) = rewrite_aof_atomic_and_open_file(&path, FsyncPolicy::No, |sink| {
            sink.write_command(&[b"SET", b"split_k", b"rewritten"])
        })
        .unwrap();
        assert_eq!(written, 1);
        assert_eq!(f2.policy(), FsyncPolicy::No);
        assert!(!f2.is_dirty());

        buf.clear();
        encode_aof_command(&[b"SET", b"after_rw", b"ok"], &mut buf);
        f2.write_all_to_page_cache(&buf).unwrap();
        assert!(f2.is_dirty());
        f2.sync_all().unwrap();
        assert!(!f2.is_dirty());

        let mut replayed: Vec<Vec<Vec<u8>>> = Vec::new();
        let stats = replay_aof(&path, false, |args| {
            replayed.push(args.iter().map(|a| a.to_vec()).collect());
            Ok(())
        })
        .unwrap();
        assert_eq!(stats.commands_replayed, 2);
        assert_eq!(
            replayed[0],
            vec![b"SET".to_vec(), b"split_k".to_vec(), b"rewritten".to_vec()]
        );
        assert_eq!(
            replayed[1],
            vec![b"SET".to_vec(), b"after_rw".to_vec(), b"ok".to_vec()]
        );

        let _ = std::fs::remove_file(&path);
    }

    #[test]
    fn rewrite_sink_raw_frames_follow_encoded_commands_in_order() {
        let path = unique_temp_path("raw-frames");
        let _ = std::fs::remove_file(&path);
        let mut tail = Vec::new();
        encode_aof_command(&[b"MULTI"], &mut tail);
        encode_aof_command(&[b"INCR", b"n"], &mut tail);
        encode_aof_command(&[b"EXEC"], &mut tail);
        let (written, _file) = rewrite_aof_atomic_and_open_file(&path, FsyncPolicy::No, |sink| {
            sink.write_command(&[b"SET", b"n", b"41"])?;
            sink.flush_and_sync_data()?;
            sink.write_raw_frames(&tail)
        })
        .unwrap();
        // Raw frames are copied verbatim and are not counted as commands.
        assert_eq!(written, 1);

        let mut expected = Vec::new();
        encode_aof_command(&[b"SET", b"n", b"41"], &mut expected);
        expected.extend_from_slice(&tail);
        assert_eq!(std::fs::read(&path).unwrap(), expected);

        let _ = std::fs::remove_file(&path);
    }
}
