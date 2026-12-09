//! Execution strategies for `SAVE`, `BGSAVE` and `BGREWRITEAOF` (issue #145).
//!
//! The router calls only [`ServerState::run_save`],
//! [`ServerState::run_bgsave`] and [`ServerState::run_bgrewriteaof`]. Each
//! claims a slot in [`PersistJobs`] (overlap rejection and `INFO` status) and
//! then dispatches on [`BackgroundMode`], selected once from configuration:
//!
//! - [`BackgroundMode::Sync`] (default): the pre-#145 code paths
//!   (`save_snapshot`, `rewrite_aof_inner`) run on the calling thread,
//!   unchanged.
//! - [`BackgroundMode::BackgroundPit`]: a point-in-time copy of the logical
//!   keyspace is captured while holding `tx_gate.write()`, so no mutation
//!   interleaves with the capture. The gate is then released and the file is
//!   serialized, written, synced and renamed on a background thread in the
//!   existing on-disk format.
//!
//! **Memory trade-off (unmeasured).** The captured copy holds every key,
//! value, field and member of the live keyspace, so a background job
//! transiently needs roughly one extra copy of the live data in memory until
//! the file is written. The capture itself still runs under the exclusive
//! gate, so foreground commands pause for the in-memory copy. A `BGSAVE` does
//! not pause them for the disk write; a `BGREWRITEAOF` pauses them once more
//! at the end (see "Foreground pauses" below).
//!
//! # `BGREWRITEAOF` ordering under `background-pit`
//!
//! The capture and the AOF switch point are taken atomically under
//! `tx_gate.write()`:
//!
//! 1. All issued AOF sequence tickets are drained into the staging buffer and
//!    the staging buffer is written to the live AOF, so the live AOF ends
//!    exactly at the frame boundary that corresponds to the captured state.
//!    Its length is recorded as the switch offset and a read handle to that
//!    file is opened.
//! 2. The keyspace is captured and the gate released. Writes keep appending
//!    to the live AOF with unchanged ordering, fsync policy and fault latch.
//! 3. The background thread writes the compacted base (from the capture) to a
//!    temporary file and syncs it.
//! 4. Without the gate, it flushes the staging buffer to the live AOF and
//!    reads the live AOF length under `io_mutex` (a frame boundary, since
//!    frames are written whole under `io_mutex` and a failed write latches the
//!    fault before `io_mutex` is released), then copies the live AOF bytes
//!    from the switch offset up to that length verbatim into the temporary
//!    file and syncs them. The live AOF is append-only, so those bytes are
//!    final.
//! 5. It then takes `tx_gate.write()`, drains every issued ticket, flushes
//!    the staging buffer again and copies only the bytes appended since step
//!    4. Together, steps 4 and 5 copy every frame logged after the capture, in
//!    log order, framed as logged (including `MULTI`/`EXEC` frames and
//!    eviction `DEL`s).
//! 6. Still under the gate (and holding `io_mutex` then `buf_mutex`) it
//!    checks that the staging buffer is empty and every issued sequence
//!    ticket has been emitted; otherwise it abandons the rewrite without
//!    renaming (fail closed). It then syncs, opens the replacement append
//!    handle, renames over the live AOF and installs the new handle, exactly
//!    as the synchronous rewrite does after its scan.
//!
//! Writes acknowledged while the job runs follow the live AOF's fsync policy
//! as usual (synced before the reply under `always`, at the next flush under
//! `everysec` / `no`); they reach the new file only when its tail is copied in
//! steps 4 and 5, not immediately.
//!
//! Replaying the new file therefore applies the captured state followed by
//! every later frame once, in log order. If the AOF latches a fault at any
//! point before the rename (checked before every base record and at both
//! flushes), the background rewrite is abandoned with an error at once,
//! freeing the job slot; the live AOF and its fault are left untouched and
//! the temporary file is removed. A `BGREWRITEAOF` issued while the AOF is
//! faulted always runs the synchronous recovery path. Only one AOF rewrite
//! can run at a time (the job slot), and every caller of `rewrite_aof_inner`
//! goes through that slot, so the live AOF cannot be replaced between the
//! switch point and step 6.
//!
//! **Foreground pauses (unmeasured, `(target)`).** Commands pause under the
//! exclusive gate twice: for the in-memory capture (grows with the keyspace
//! size) and for step 5 and 6 (grows with the bytes logged while step 4 ran,
//! i.e. the write rate times the duration of the ungated tail copy, plus one
//! sync of those bytes, the rename and a directory sync).

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use expanse_kv_persist::aof::AofRewriteSink;

#[cfg(test)]
use crate::persist_jobs::JobPhase;
use crate::persist_jobs::{JobGuard, JobKind};

use super::{
    AofBufferState, AofError, AofIoState, Arc, AtomicBool, BackgroundMode, KeyType, Mutex,
    MutexGuard, Ordering, PersistJobs, ServerState, SnapshotRecord, TxWriteGuard, Weak,
    format_score, rewrite_aof_atomic_and_open_file, save_snapshot_atomic, sync_parent_dir,
};

/// Live-AOF position that corresponds exactly to a point-in-time capture.
struct AofSwitchPoint {
    /// Path of the live AOF at the switch point.
    path: PathBuf,
    /// Read handle on the live AOF inode at the switch point.
    reader: File,
    /// Length of the live AOF at the switch point (a frame boundary).
    offset: u64,
}

fn overlap_string(err: &[u8]) -> String {
    String::from_utf8_lossy(err).into_owned()
}

fn io_other(msg: impl Into<String>) -> AofError {
    AofError::Io(std::io::Error::other(msg.into()))
}

/// Runs `work` on a named background thread that owns `job` and records the
/// outcome when `work` returns (or `err` if it panics).
fn spawn_job<F>(name: &str, job: JobGuard, work: F) -> Result<(), String>
where
    F: FnOnce(&Arc<PersistJobs>) -> Result<(), String> + Send + 'static,
{
    std::thread::Builder::new()
        .name(name.to_string())
        .spawn(move || {
            let res = work(job.jobs());
            if let Err(msg) = &res {
                eprintln!("expanse-kv: background {:?} failed: {msg}", job.kind());
            }
            job.finish(res.is_ok());
        })
        .map(|_| ())
        .map_err(|e| format!("ERR failed to start background job: {e}"))
}

/// Writes `records` as a snapshot file at `path` in the existing format.
fn write_snapshot_file(
    path: &Path,
    records: &[SnapshotRecord],
    jobs: &PersistJobs,
) -> Result<(), String> {
    #[cfg(test)]
    jobs.run_hook(JobKind::BgSave, JobPhase::BeforeWrite)
        .map_err(|e| format!("ERR snapshot save failed: {e}"))?;
    #[cfg(not(test))]
    let _ = jobs;
    save_snapshot_atomic(path, |writer| {
        #[cfg(test)]
        let mut first = true;
        for record in records {
            writer.write_record(record)?;
            #[cfg(test)]
            if std::mem::take(&mut first) {
                jobs.run_hook(JobKind::BgSave, JobPhase::AfterFirstRecord)?;
            }
        }
        Ok(())
    })
    .map(|_stats| ())
    .map_err(|e| format!("ERR snapshot save failed: {e}"))
}

/// Writes one captured record as the same AOF commands the synchronous
/// rewrite emits for that key (`SET` / `HSET` / `ZADD` / `SETBIT`, then
/// `PEXPIREAT` when the key has a TTL).
fn write_record_as_aof(record: &SnapshotRecord, sink: &mut AofRewriteSink) -> Result<(), AofError> {
    let (key, expiry_ms) = match record {
        SnapshotRecord::String {
            key,
            value,
            expiry_ms,
        } => {
            sink.write_command(&[b"SET", key, value])?;
            (key, expiry_ms)
        }
        SnapshotRecord::Hash {
            key,
            fields,
            expiry_ms,
        } => {
            for (f, v) in fields {
                sink.write_command(&[b"HSET", key, f, v])?;
            }
            (key, expiry_ms)
        }
        SnapshotRecord::ZSet {
            key,
            entries,
            expiry_ms,
        } => {
            for (score, member) in entries {
                let s = format_score(*score);
                sink.write_command(&[b"ZADD", key, s.as_bytes(), member])?;
            }
            (key, expiry_ms)
        }
        SnapshotRecord::Bitmap {
            key,
            bits,
            expiry_ms,
        } => {
            for off in bits {
                let off_s = off.to_string();
                sink.write_command(&[b"SETBIT", key, off_s.as_bytes(), b"1"])?;
            }
            (key, expiry_ms)
        }
    };
    if let Some(exp) = expiry_ms {
        let exp_s = exp.to_string();
        sink.write_command(&[b"PEXPIREAT", key, exp_s.as_bytes()])?;
    }
    Ok(())
}

/// Message for a background rewrite abandoned because the AOF latched a fault.
const FAULTED_DURING_REWRITE: &str =
    "ERR AOF entered an error state during the background rewrite; run BGREWRITEAOF to recover";

/// Copies the live AOF bytes `[sp.offset, end)` into `sink` and advances
/// `sp.offset` to `end`. The caller read `end` under `io_mutex` with no fault
/// latched, so it is a frame boundary; bytes below it are never rewritten
/// (the live AOF is append-only until the rename).
///
/// Checks `faulted` before every chunk so a fault latched mid-copy abandons
/// the rewrite promptly.
fn copy_aof_range(
    sp: &mut AofSwitchPoint,
    end: u64,
    sink: &mut AofRewriteSink,
    faulted: &AtomicBool,
) -> Result<(), AofError> {
    if end < sp.offset {
        return Err(io_other(format!(
            "live AOF shrank below the rewrite switch point ({end} < {})",
            sp.offset
        )));
    }
    sp.reader.seek(SeekFrom::Start(sp.offset))?;
    let mut remaining = end - sp.offset;
    let mut chunk = vec![0u8; 256 * 1024];
    while remaining > 0 {
        if faulted.load(Ordering::Acquire) {
            return Err(io_other(FAULTED_DURING_REWRITE));
        }
        let want = usize::try_from(remaining.min(chunk.len() as u64)).unwrap_or(chunk.len());
        sp.reader.read_exact(&mut chunk[..want])?;
        sink.write_raw_frames(&chunk[..want])?;
        remaining -= want as u64;
    }
    sp.offset = end;
    Ok(())
}

impl ServerState {
    /// Records the `Arc` that shares this state so background jobs that must
    /// re-enter it (a `background-pit` `BGREWRITEAOF` finalizing the AOF swap)
    /// can run on a worker thread. Idempotent.
    pub fn install_shared_handle(self: &Arc<Self>) {
        let _already = self.shared_self.set(Arc::downgrade(self));
    }

    /// Blocks until no background `BGSAVE` or `BGREWRITEAOF` is running.
    pub fn wait_for_persist_jobs(&self) {
        self.persist_jobs.wait_all_idle();
    }

    /// `SAVE`: synchronous snapshot on the calling thread. Excludes, and is
    /// excluded by, a running `BGSAVE` (both write the same file).
    pub(super) fn run_save(&self) -> Result<(), String> {
        self.require_snapshot_path()?;
        let job = self.persist_jobs.try_begin_save().map_err(overlap_string)?;
        let res = self.save_snapshot();
        job.finish(res.is_ok());
        res
    }

    /// `BGSAVE` through the configured [`BackgroundMode`]. `gate_held` is
    /// `true` when the caller (deferred admin in `EXEC`) already holds
    /// `tx_gate.write()`.
    pub(super) fn run_bgsave(&self, gate_held: bool) -> Result<(), String> {
        self.require_snapshot_path()?;
        let job = self
            .persist_jobs
            .try_begin(JobKind::BgSave)
            .map_err(overlap_string)?;
        match self.bgsave_mode {
            BackgroundMode::Sync => {
                let res = self.save_snapshot();
                job.finish(res.is_ok());
                res
            }
            BackgroundMode::BackgroundPit => self.bgsave_background_pit(job, gate_held),
        }
    }

    /// Configuration errors are returned before a job slot is claimed, so
    /// they neither occupy the slot nor change the last-job status.
    fn require_snapshot_path(&self) -> Result<&Path, String> {
        self.snapshot_path
            .as_deref()
            .ok_or_else(|| "ERR snapshot path not configured (--snapshot)".to_string())
    }

    fn require_aof(&self) -> Result<(), String> {
        if self.aof.is_some() && self.aof_io.is_some() {
            Ok(())
        } else {
            Err("ERR AOF not configured (--aof)".to_string())
        }
    }

    fn bgsave_background_pit(&self, job: JobGuard, gate_held: bool) -> Result<(), String> {
        let path = self.require_snapshot_path()?.to_path_buf();
        let captured = {
            let _gate = (!gate_held).then(|| self.tx_gate.write());
            self.capture_keyspace()
        };
        let records = match captured {
            Ok(records) => records,
            Err(msg) => {
                job.finish(false);
                return Err(format!("ERR snapshot save failed: {msg}"));
            }
        };
        spawn_job("expanse-kv-bgsave", job, move |jobs| {
            write_snapshot_file(&path, &records, jobs)
        })
    }

    /// `BGREWRITEAOF` through the configured [`BackgroundMode`].
    pub(super) fn run_bgrewriteaof(&self, gate_held: bool) -> Result<(), String> {
        match self.bgrewriteaof_mode {
            BackgroundMode::Sync => self.run_bgrewriteaof_sync(gate_held),
            BackgroundMode::BackgroundPit => self.bgrewriteaof_background_pit(gate_held),
        }
    }

    /// Synchronous AOF rewrite (pre-#145 path) inside the job slot.
    pub(super) fn run_bgrewriteaof_sync(&self, gate_held: bool) -> Result<(), String> {
        self.require_aof()?;
        let job = self
            .persist_jobs
            .try_begin(JobKind::AofRewrite)
            .map_err(overlap_string)?;
        let res = self.rewrite_aof_inner(gate_held);
        job.finish(res.is_ok());
        res
    }

    fn bgrewriteaof_background_pit(&self, gate_held: bool) -> Result<(), String> {
        let (Some(buf_mutex), Some(io_mutex)) = (&self.aof, &self.aof_io) else {
            return Err("ERR AOF not configured (--aof)".to_string());
        };
        let job = self
            .persist_jobs
            .try_begin(JobKind::AofRewrite)
            .map_err(overlap_string)?;
        let shared = self.shared_self.get().and_then(Weak::upgrade);
        let gate = (!gate_held).then(|| self.tx_gate.write());

        // Synchronous fallback (same code as `--bgrewriteaof-mode sync`, under
        // the gate already held): used to recover a faulted AOF, when the
        // state is not shared through an `Arc`, or when the switch-point
        // flush itself fails and latches the fault.
        let run_sync = |job: JobGuard| {
            let res = self.rewrite_aof_inner(true);
            job.finish(res.is_ok());
            res
        };
        let Some(shared) = shared else {
            return run_sync(job);
        };
        if self.aof_faulted.load(Ordering::Acquire) {
            return run_sync(job);
        }
        let switch = match self.aof_switch_point(buf_mutex, io_mutex) {
            Ok(sp) => sp,
            Err(_flush_err) => return run_sync(job),
        };
        let captured = self.capture_keyspace();
        drop(gate);
        let records = match captured {
            Ok(records) => records,
            Err(msg) => {
                job.finish(false);
                return Err(format!("ERR AOF rewrite failed: {msg}"));
            }
        };
        spawn_job("expanse-kv-bgrewriteaof", job, move |jobs| {
            shared.finish_background_rewrite(switch, &records, jobs)
        })
    }

    /// Captures a point-in-time copy of the logical keyspace in key order.
    ///
    /// The caller holds `tx_gate.write()`. The scan order, per-key reads and
    /// expiry computation are the same as `save_snapshot` and
    /// `rewrite_aof_inner`, so a quiescent keyspace yields byte-identical
    /// files in both modes. Pages are bounded and no reclamation pin is held
    /// across I/O (`AGENTS.md` §2.5): there is no I/O here.
    ///
    /// Fails closed: an engine error while reading a key that the scan
    /// returned aborts the capture (as `rewrite_aof_inner` does) instead of
    /// writing a partial value or silently dropping the key. A key that
    /// disappears between the scan and its read (expiry) is skipped.
    ///
    /// The synchronous paths are not rewritten on top of this function: they
    /// stream key by key without materializing a copy, `save_snapshot` fails
    /// open on these errors, and the default mode must stay unchanged. The
    /// cross-mode byte-identity tests pin the equivalence instead.
    fn capture_keyspace(&self) -> Result<Vec<SnapshotRecord>, String> {
        let now_ms = self.engine.now_ms();
        let mut records = Vec::new();
        let mut cursor: Option<Vec<u8>> = None;
        loop {
            let page = self.engine.scan(cursor.as_deref(), b"", 256);
            for key in page.items {
                let Some(ktype) = self.engine.key_type(&key) else {
                    continue;
                };
                let pttl = self.engine.pttl(&key);
                let expiry_ms = if pttl > 0 {
                    Some(now_ms.saturating_add(pttl as u64))
                } else {
                    None
                };
                let record = match ktype {
                    KeyType::String => {
                        let Some(value) = self
                            .engine
                            .get(&key)
                            .map_err(|e| format!("engine read error during capture: {e}"))?
                        else {
                            continue;
                        };
                        SnapshotRecord::String {
                            key,
                            value,
                            expiry_ms,
                        }
                    }
                    KeyType::Hash => {
                        let mut fields = Vec::new();
                        let mut hcur: Option<Vec<u8>> = None;
                        loop {
                            let hp = self
                                .engine
                                .hscan(&key, hcur.as_deref(), 256)
                                .map_err(|e| format!("engine hscan error during capture: {e}"))?;
                            fields.extend(hp.items);
                            hcur = hp.next_cursor;
                            if hcur.is_none() {
                                break;
                            }
                        }
                        SnapshotRecord::Hash {
                            key,
                            fields,
                            expiry_ms,
                        }
                    }
                    KeyType::ZSet => {
                        let items = self
                            .engine
                            .zrange_by_rank(&key, 0, -1, false)
                            .map_err(|e| format!("engine zrange error during capture: {e}"))?;
                        let entries = items.into_iter().map(|(m, s)| (s, m)).collect();
                        SnapshotRecord::ZSet {
                            key,
                            entries,
                            expiry_ms,
                        }
                    }
                    KeyType::Bitmap => {
                        let bits = self
                            .engine
                            .bitmap_set_offsets(&key)
                            .map_err(|e| format!("engine bitmap error during capture: {e}"))?;
                        SnapshotRecord::Bitmap {
                            key,
                            bits,
                            expiry_ms,
                        }
                    }
                };
                records.push(record);
            }
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        Ok(records)
    }

    /// Waits until every issued AOF sequence ticket has been emitted into the
    /// staging buffer. The caller holds `tx_gate.write()`, so no new ticket
    /// can be issued meanwhile (tickets issued under the gate by the eviction
    /// slow path commit after releasing it, which this drains).
    fn drain_aof_tickets(&self, buf_mutex: &Mutex<AofBufferState>) -> Result<(), String> {
        let mut buf = buf_mutex.lock().map_err(|_| {
            self.aof_faulted.store(true, Ordering::Release);
            "ERR AOF buffer mutex poisoned".to_string()
        })?;
        while buf.next_emit_seq < self.aof_next_seq.load(Ordering::Acquire) {
            buf.waiters += 1;
            match self.aof_cond.wait(buf) {
                Ok(mut g) => {
                    g.waiters = g.waiters.saturating_sub(1);
                    buf = g;
                }
                Err(_) => {
                    self.aof_faulted.store(true, Ordering::Release);
                    return Err("ERR AOF buffer mutex poisoned".to_string());
                }
            }
        }
        Ok(())
    }

    /// Drains and writes every logged frame to the live AOF, then records its
    /// length as the switch point. The caller holds `tx_gate.write()`. A write
    /// failure latches the AOF fault and is returned.
    fn aof_switch_point(
        &self,
        buf_mutex: &Mutex<AofBufferState>,
        io_mutex: &Mutex<AofIoState>,
    ) -> Result<AofSwitchPoint, String> {
        self.drain_aof_tickets(buf_mutex)?;
        let mut io = match io_mutex.lock() {
            Ok(g) => g,
            Err(_) => {
                let msg = "ERR AOF I/O mutex poisoned".to_string();
                self.latch_aof_fault(buf_mutex, msg.clone());
                return Err(msg);
            }
        };
        if let Err(msg) = self.swap_and_write_under_io(&mut io, buf_mutex, 0) {
            self.latch_aof_fault(buf_mutex, msg.clone());
            return Err(msg);
        }
        let path = io.file.path().to_path_buf();
        let opened = File::open(&path).and_then(|reader| {
            let offset = reader.metadata()?.len();
            Ok((reader, offset))
        });
        match opened {
            Ok((reader, offset)) => Ok(AofSwitchPoint {
                path,
                reader,
                offset,
            }),
            // Nothing was lost: the live AOF is complete and unfaulted. The
            // caller falls back to the synchronous rewrite.
            Err(e) => Err(format!("ERR AOF rewrite could not read live AOF: {e}")),
        }
    }

    /// Flushes the staging buffer to the live AOF under `io_mutex` and returns
    /// the live AOF length, which is then a frame boundary. Fails, without
    /// reading a length, if a fault is latched (a failed write may have left a
    /// partial frame; faults are latched while `io_mutex` is held).
    fn flush_and_measure_live_aof(
        &self,
        sp: &AofSwitchPoint,
        buf_mutex: &Mutex<AofBufferState>,
        io: &mut AofIoState,
    ) -> Result<u64, AofError> {
        if let Err(msg) = self.swap_and_write_under_io(io, buf_mutex, 0) {
            self.latch_aof_fault(buf_mutex, msg.clone());
            return Err(io_other(msg));
        }
        if self.aof_faulted.load(Ordering::Acquire) {
            return Err(io_other(FAULTED_DURING_REWRITE));
        }
        Ok(sp.reader.metadata()?.len())
    }

    /// Returns an error unless the staging buffer is empty and every issued
    /// sequence ticket has been emitted (`next_emit_seq == issued`).
    fn check_rewrite_complete(buf: &AofBufferState, issued: u64) -> Result<(), String> {
        if !buf.staging.is_empty() || buf.next_emit_seq != issued {
            return Err(format!(
                "ERR AOF rewrite abandoned before rename: {} staged bytes, emitted sequence {} of {issued} issued",
                buf.staging.len(),
                buf.next_emit_seq
            ));
        }
        Ok(())
    }

    /// Background half of a `background-pit` `BGREWRITEAOF` (module docs,
    /// steps 3 to 6).
    fn finish_background_rewrite(
        &self,
        mut sp: AofSwitchPoint,
        records: &[SnapshotRecord],
        jobs: &PersistJobs,
    ) -> Result<(), String> {
        let (Some(buf_mutex), Some(io_mutex)) = (&self.aof, &self.aof_io) else {
            return Err("ERR AOF not configured (--aof)".to_string());
        };
        #[cfg(test)]
        jobs.run_hook(JobKind::AofRewrite, JobPhase::BeforeWrite)
            .map_err(|e| format!("ERR AOF rewrite failed: {e}"))?;
        #[cfg(not(test))]
        let _ = jobs;

        // Declared before the closure and dropped in reverse order on every
        // return path: `buf_mutex`, then `io_mutex`, then the gate.
        let mut gate: Option<TxWriteGuard<'_>> = None;
        let mut io_guard: Option<MutexGuard<'_, AofIoState>> = None;
        let mut buf_guard: Option<MutexGuard<'_, AofBufferState>> = None;
        let target = sp.path.clone();
        let rewritten = rewrite_aof_atomic_and_open_file(&target, self.aof_fsync, |sink| {
            // Step 3: the compacted base. A fault latched meanwhile abandons
            // the job at once, freeing the slot for the synchronous recovery.
            #[cfg(test)]
            let mut first = true;
            for record in records {
                if self.aof_faulted.load(Ordering::Acquire) {
                    return Err(io_other(FAULTED_DURING_REWRITE));
                }
                write_record_as_aof(record, sink)?;
                #[cfg(test)]
                if std::mem::take(&mut first) {
                    jobs.run_hook(JobKind::AofRewrite, JobPhase::AfterFirstRecord)?;
                }
            }
            sink.flush_and_sync_data()?;
            #[cfg(test)]
            jobs.run_hook(JobKind::AofRewrite, JobPhase::BeforeFinalize)?;

            // Step 4: copy the tail logged so far without the gate. Writers
            // keep appending past `end`; nothing below `end` changes.
            let end = {
                let mut io = io_mutex.lock().map_err(|_| {
                    let msg = "ERR AOF I/O mutex poisoned".to_string();
                    self.latch_aof_fault(buf_mutex, msg.clone());
                    io_other(msg)
                })?;
                self.flush_and_measure_live_aof(&sp, buf_mutex, &mut io)?
            };
            copy_aof_range(&mut sp, end, sink, &self.aof_faulted)?;
            sink.flush_and_sync_data()?;
            if self.aof_faulted.load(Ordering::Acquire) {
                return Err(io_other(FAULTED_DURING_REWRITE));
            }
            #[cfg(test)]
            jobs.run_hook(JobKind::AofRewrite, JobPhase::AfterPreCopy)?;

            // Step 5: under the gate, drain and copy only the remaining delta.
            gate = Some(self.tx_gate.write());
            self.drain_aof_tickets(buf_mutex).map_err(io_other)?;
            let mut io = io_mutex.lock().map_err(|_| {
                let msg = "ERR AOF I/O mutex poisoned".to_string();
                self.latch_aof_fault(buf_mutex, msg.clone());
                io_other(msg)
            })?;
            let end = self.flush_and_measure_live_aof(&sp, buf_mutex, &mut io)?;
            copy_aof_range(&mut sp, end, sink, &self.aof_faulted)?;
            // Take `buf_mutex` before the rename (lock order io -> buf, as in
            // `rewrite_aof_inner`) so the new handle can always be installed.
            let buf = buf_mutex.lock().map_err(|_| {
                self.aof_faulted.store(true, Ordering::Release);
                io_other("ERR AOF buffer mutex poisoned")
            })?;
            #[cfg(test)]
            jobs.run_hook(JobKind::AofRewrite, JobPhase::BeforeRename)?;
            // Fail closed before the rename: with the gate, `io_mutex` and
            // `buf_mutex` held, every issued frame must already be in the
            // live AOF and therefore in the copied tail. A staged frame or an
            // issued-but-unemitted ticket here would be missing from the new
            // file, so the rewrite is abandoned and the live AOF kept.
            Self::check_rewrite_complete(&buf, self.aof_next_seq.load(Ordering::Acquire))
                .map_err(io_other)?;
            io_guard = Some(io);
            buf_guard = Some(buf);
            Ok(())
        });
        let (_written, new_file) = rewritten.map_err(|e| format!("ERR AOF rewrite failed: {e}"))?;
        let (Some(mut io), Some(mut buf)) = (io_guard.take(), buf_guard.take()) else {
            return Err("ERR AOF rewrite finished without holding the AOF locks".to_string());
        };

        // Step 6 mirrors the tail of `rewrite_aof_inner`.
        io.file = new_file;
        buf.staging.clear();
        io.flush_buf.clear();
        if let Err(e) = sync_parent_dir(&target) {
            let msg = format!("ERR AOF rewrite parent-dir sync failed: {e}");
            buf.faulted = Some(msg.clone());
            self.aof_faulted.store(true, Ordering::Release);
            return Err(msg);
        }
        #[cfg(test)]
        if let Some(ref hook) = self.aof_io_fault_hook
            && let Err(e) = hook(super::AofIoOp::PostRename, &target, &[])
        {
            let msg = format!("ERR AOF rewrite finalization failed: {e}");
            buf.faulted = Some(msg.clone());
            self.aof_faulted.store(true, Ordering::Release);
            return Err(msg);
        }
        io.flushed_seq = buf.next_emit_seq;
        io.synced_seq = buf.next_emit_seq;
        self.aof_flushed_seq
            .store(io.flushed_seq, Ordering::Release);
        self.aof_synced_seq.store(io.synced_seq, Ordering::Release);
        drop(buf);
        drop(io);
        drop(gate);
        Ok(())
    }
}

/// Conformance tests written against the persistence seam: the commands, the
/// `INFO persistence` fields, the job slot and the files on disk. A
/// replacement strategy must pass the same tests.
#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicBool, AtomicU64};
    use std::sync::mpsc;

    use expanse_kv_persist::aof::FsyncPolicy;
    use expanse_kv_persist::snapshot::load_snapshot;

    use super::super::{AofIoOp, ConnState};
    use super::*;
    use crate::config::ServerConfig;
    use crate::persist_jobs::{AOF_REWRITE_IN_PROGRESS_ERR, BGSAVE_IN_PROGRESS_ERR, JobHook};

    const FIXED_CLOCK_MS: u64 = 1_900_000_000_000;

    fn temp_dir(label: &str) -> PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("expanse-kv-bg-{label}-{}-{id}", std::process::id()));
        if dir.exists() {
            std::fs::remove_dir_all(&dir).unwrap();
        }
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn share(state: ServerState) -> Arc<ServerState> {
        let state = Arc::new(state);
        state.install_shared_handle();
        state.engine.set_clock_ms(FIXED_CLOCK_MS);
        state
    }

    fn snapshot_cfg(dir: &Path, mode: BackgroundMode) -> ServerConfig {
        ServerConfig {
            snapshot_path: Some(dir.join("dump.snap")),
            bgsave_mode: mode,
            ..ServerConfig::default()
        }
    }

    fn aof_cfg(dir: &Path, mode: BackgroundMode, fsync: FsyncPolicy) -> ServerConfig {
        ServerConfig {
            aof_path: Some(dir.join("appendonly.aof")),
            fsync_policy: fsync,
            bgrewriteaof_mode: mode,
            ..ServerConfig::default()
        }
    }

    fn exec_on(state: &ServerState, conn: &mut ConnState, args: &[&[u8]]) -> Vec<u8> {
        let mut reader = state.engine.reader();
        let mut out = Vec::new();
        conn.pending_aof_replies.clear();
        state.handle_command(args, conn, &mut reader, &mut out);
        state.finalize_batch_aof(conn, &mut out);
        out
    }

    fn exec(state: &ServerState, args: &[&[u8]]) -> Vec<u8> {
        exec_on(state, &mut ConnState::new(true), args)
    }

    fn err_reply(msg: &[u8]) -> Vec<u8> {
        let mut v = b"-".to_vec();
        v.extend_from_slice(msg);
        v.extend_from_slice(b"\r\n");
        v
    }

    fn info_field(state: &ServerState, name: &str) -> String {
        let raw = exec(state, &[b"INFO"]);
        let text = String::from_utf8(raw).unwrap();
        let prefix = format!("{name}:");
        text.split("\r\n")
            .find_map(|l| l.strip_prefix(&prefix))
            .unwrap_or_else(|| panic!("INFO lacks {name}: {text:?}"))
            .to_string()
    }

    /// Writes one key of every type, two with a TTL.
    fn populate(state: &ServerState) {
        assert_eq!(exec(state, &[b"SET", b"s1", b"v1"]), b"+OK\r\n");
        assert_eq!(
            exec(state, &[b"SET", b"s2", b"v2", b"PX", b"500000"]),
            b"+OK\r\n"
        );
        assert_eq!(exec(state, &[b"INCRBY", b"ctr", b"10"]), b":10\r\n");
        assert_eq!(
            exec(state, &[b"HSET", b"h", b"f1", b"a", b"f2", b"b"]),
            b":2\r\n"
        );
        assert_eq!(
            exec(state, &[b"ZADD", b"z", b"1.5", b"m1", b"-2", b"m2"]),
            b":2\r\n"
        );
        assert_eq!(exec(state, &[b"SETBIT", b"bm", b"77", b"1"]), b":0\r\n");
        assert_eq!(exec(state, &[b"PEXPIRE", b"h", b"900000"]), b":1\r\n");
    }

    fn load_records(path: &Path) -> BTreeMap<Vec<u8>, SnapshotRecord> {
        let mut map = BTreeMap::new();
        load_snapshot(path, |rec| {
            let key = match &rec {
                SnapshotRecord::String { key, .. }
                | SnapshotRecord::Hash { key, .. }
                | SnapshotRecord::ZSet { key, .. }
                | SnapshotRecord::Bitmap { key, .. } => key.clone(),
            };
            map.insert(key, rec);
            Ok(())
        })
        .unwrap();
        map
    }

    fn string_value(map: &BTreeMap<Vec<u8>, SnapshotRecord>, key: &[u8]) -> Option<Vec<u8>> {
        match map.get(key) {
            Some(SnapshotRecord::String { value, .. }) => Some(value.clone()),
            Some(other) => panic!("unexpected record for {key:?}: {other:?}"),
            None => None,
        }
    }

    /// Replays a copy of `aof` into a fresh server (the live file is never
    /// reopened by the check).
    fn replay_copy(aof: &Path) -> ServerState {
        let dir = temp_dir("replay");
        let copy = dir.join("replay.aof");
        std::fs::copy(aof, &copy).unwrap();
        let state = ServerState::from_config(&ServerConfig {
            aof_path: Some(copy),
            ..ServerConfig::default()
        })
        .unwrap();
        state.engine.set_clock_ms(FIXED_CLOCK_MS);
        state
    }

    fn tmp_files(dir: &Path) -> Vec<String> {
        std::fs::read_dir(dir)
            .unwrap()
            .filter_map(Result::ok)
            .map(|e| e.file_name().to_string_lossy().into_owned())
            .filter(|n| n.ends_with(".tmp"))
            .collect()
    }

    /// Parks a job at chosen phases until released, reports each arrival and
    /// records every phase of `kind` the job passed through.
    struct Hold {
        reached: mpsc::Receiver<JobPhase>,
        release: mpsc::Sender<()>,
        seen: Arc<Mutex<Vec<JobPhase>>>,
    }

    /// Installs a hook that parks the job at each of `phases` of `kind`. With
    /// `fail`, a parked phase returns an error once released.
    fn hold_phases(jobs: &PersistJobs, kind: JobKind, phases: &[JobPhase], fail: bool) -> Hold {
        let (reached_tx, reached_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let reached_tx = Mutex::new(reached_tx);
        let release_rx = Mutex::new(release_rx);
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_hook = Arc::clone(&seen);
        let phases = phases.to_vec();
        let hook: JobHook = Arc::new(move |k, p| {
            if k != kind {
                return Ok(());
            }
            seen_hook.lock().unwrap().push(p);
            if phases.contains(&p) {
                reached_tx.lock().unwrap().send(p).unwrap();
                release_rx.lock().unwrap().recv().unwrap();
                if fail {
                    return Err(std::io::Error::other("injected job failure"));
                }
            }
            Ok(())
        });
        jobs.set_hook(Some(hook));
        Hold {
            reached: reached_rx,
            release: release_tx,
            seen,
        }
    }

    fn hold_at(jobs: &PersistJobs, kind: JobKind, phase: JobPhase, fail: bool) -> Hold {
        hold_phases(jobs, kind, &[phase], fail)
    }

    /// Dispatches a command without `finalize_batch_aof`, so under `everysec`
    /// its AOF frame stays in the staging buffer, not yet written to the file.
    fn stage(state: &ServerState, conn: &mut ConnState, args: &[&[u8]]) -> Vec<u8> {
        let mut reader = state.engine.reader();
        let mut out = Vec::new();
        conn.pending_aof_replies.clear();
        state.handle_command(args, conn, &mut reader, &mut out);
        conn.pending_aof_replies.clear();
        out
    }

    /// Every key with its type, value and TTL, in key order, read through
    /// commands.
    fn dump(state: &ServerState) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut out = Vec::new();
        let mut cursor: Option<Vec<u8>> = None;
        loop {
            let page = state.engine.scan(cursor.as_deref(), b"", 256);
            for key in page.items {
                let mut v = exec(state, &[b"TYPE", &key]);
                let read: Vec<&[u8]> = match v.as_slice() {
                    b"+hash\r\n" => vec![b"HGETALL", &key],
                    b"+zset\r\n" => vec![b"ZRANGE", &key, b"0", b"-1", b"WITHSCORES"],
                    _ => vec![b"GET", &key],
                };
                v.extend(exec(state, &read));
                v.extend(exec(state, &[b"PTTL", &key]));
                out.push((key, v));
            }
            cursor = page.next_cursor;
            if cursor.is_none() {
                break;
            }
        }
        out
    }

    #[test]
    fn background_bgsave_rejects_overlap_and_reports_progress_in_info() {
        let dir = temp_dir("bgsave-overlap");
        let state = share(
            ServerState::from_config(&snapshot_cfg(&dir, BackgroundMode::BackgroundPit)).unwrap(),
        );
        populate(&state);
        assert_eq!(info_field(&state, "rdb_bgsave_in_progress"), "0");
        assert_eq!(info_field(&state, "bgsave_mode"), "background-pit");
        let hold = hold_at(
            &state.persist_jobs,
            JobKind::BgSave,
            JobPhase::BeforeWrite,
            false,
        );

        assert_eq!(
            exec(&state, &[b"BGSAVE"]),
            b"+Background saving started\r\n"
        );
        hold.reached.recv().unwrap();
        assert_eq!(info_field(&state, "rdb_bgsave_in_progress"), "1");
        assert_eq!(
            exec(&state, &[b"BGSAVE"]),
            err_reply(BGSAVE_IN_PROGRESS_ERR)
        );
        assert_eq!(exec(&state, &[b"SAVE"]), err_reply(BGSAVE_IN_PROGRESS_ERR));
        // The AOF rewrite slot is independent of the snapshot slot.
        assert_eq!(
            exec(&state, &[b"BGREWRITEAOF"]),
            b"-ERR AOF not configured (--aof)\r\n"
        );

        hold.release.send(()).unwrap();
        state.wait_for_persist_jobs();
        assert_eq!(info_field(&state, "rdb_bgsave_in_progress"), "0");
        assert_eq!(info_field(&state, "rdb_last_bgsave_status"), "ok");
        assert_eq!(load_records(&dir.join("dump.snap")).len(), 6);
    }

    #[test]
    fn background_bgsave_is_point_in_time() {
        let dir = temp_dir("bgsave-pit");
        let state = share(
            ServerState::from_config(&snapshot_cfg(&dir, BackgroundMode::BackgroundPit)).unwrap(),
        );
        populate(&state);
        let hold = hold_at(
            &state.persist_jobs,
            JobKind::BgSave,
            JobPhase::BeforeWrite,
            false,
        );
        assert_eq!(
            exec(&state, &[b"BGSAVE"]),
            b"+Background saving started\r\n"
        );
        hold.reached.recv().unwrap();

        // Every write below is acknowledged after BGSAVE returned and before
        // the snapshot file is written.
        assert_eq!(exec(&state, &[b"SET", b"s1", b"changed"]), b"+OK\r\n");
        assert_eq!(exec(&state, &[b"SET", b"late", b"x"]), b"+OK\r\n");
        assert_eq!(exec(&state, &[b"DEL", b"z"]), b":1\r\n");
        assert_eq!(exec(&state, &[b"INCR", b"ctr"]), b":11\r\n");
        hold.release.send(()).unwrap();
        state.wait_for_persist_jobs();

        let snap = load_records(&dir.join("dump.snap"));
        assert_eq!(string_value(&snap, b"s1"), Some(b"v1".to_vec()));
        assert_eq!(string_value(&snap, b"ctr"), Some(b"10".to_vec()));
        assert_eq!(string_value(&snap, b"late"), None);
        assert!(matches!(
            snap.get(b"z".as_slice()),
            Some(SnapshotRecord::ZSet { entries, .. }) if entries.len() == 2
        ));
        assert_eq!(string_value(&snap, b"s2"), Some(b"v2".to_vec()));

        // Loading the file into a fresh server yields the pre-BGSAVE state.
        let fresh = ServerState::from_config(&snapshot_cfg(&dir, BackgroundMode::Sync)).unwrap();
        fresh.engine.set_clock_ms(FIXED_CLOCK_MS);
        assert_eq!(exec(&fresh, &[b"GET", b"s1"]), b"$2\r\nv1\r\n");
        assert_eq!(exec(&fresh, &[b"GET", b"late"]), b"$-1\r\n");
        assert_eq!(exec(&fresh, &[b"ZCARD", b"z"]), b":2\r\n");
        assert_eq!(exec(&fresh, &[b"HGET", b"h", b"f2"]), b"$1\r\nb\r\n");
        assert_eq!(exec(&fresh, &[b"GETBIT", b"bm", b"77"]), b":1\r\n");
        // The live server kept the later writes.
        assert_eq!(exec(&state, &[b"GET", b"s1"]), b"$7\r\nchanged\r\n");
    }

    #[test]
    fn background_bgsave_inside_multi_contains_the_whole_transaction() {
        let dir = temp_dir("bgsave-multi");
        let state = share(
            ServerState::from_config(&snapshot_cfg(&dir, BackgroundMode::BackgroundPit)).unwrap(),
        );
        let mut conn = ConnState::new(true);
        assert_eq!(exec_on(&state, &mut conn, &[b"MULTI"]), b"+OK\r\n");
        exec_on(&state, &mut conn, &[b"SET", b"a", b"1"]);
        exec_on(&state, &mut conn, &[b"BGSAVE"]);
        exec_on(&state, &mut conn, &[b"SET", b"b", b"2"]);
        assert_eq!(
            exec_on(&state, &mut conn, &[b"EXEC"]),
            b"*3\r\n+OK\r\n+Background saving started\r\n+OK\r\n"
        );
        state.wait_for_persist_jobs();
        let snap = load_records(&dir.join("dump.snap"));
        assert_eq!(string_value(&snap, b"a"), Some(b"1".to_vec()));
        assert_eq!(string_value(&snap, b"b"), Some(b"2".to_vec()));
    }

    #[test]
    fn failed_background_bgsave_leaves_previous_snapshot_whole_and_no_temp_file() {
        let dir = temp_dir("bgsave-crash");
        let snap_path = dir.join("dump.snap");
        let state = share(
            ServerState::from_config(&snapshot_cfg(&dir, BackgroundMode::BackgroundPit)).unwrap(),
        );
        populate(&state);
        assert_eq!(
            exec(&state, &[b"BGSAVE"]),
            b"+Background saving started\r\n"
        );
        state.wait_for_persist_jobs();
        let first = std::fs::read(&snap_path).unwrap();

        assert_eq!(exec(&state, &[b"SET", b"s1", b"second"]), b"+OK\r\n");
        let hold = hold_at(
            &state.persist_jobs,
            JobKind::BgSave,
            JobPhase::AfterFirstRecord,
            true,
        );
        assert_eq!(
            exec(&state, &[b"BGSAVE"]),
            b"+Background saving started\r\n"
        );
        hold.reached.recv().unwrap();
        // Mid-write: the new bytes exist only in a temporary file; the target
        // is still the previous, complete, checksum-valid snapshot.
        assert_eq!(tmp_files(&dir).len(), 1, "expected one in-flight temp file");
        assert_eq!(std::fs::read(&snap_path).unwrap(), first);
        assert_eq!(
            string_value(&load_records(&snap_path), b"s1"),
            Some(b"v1".to_vec())
        );

        hold.release.send(()).unwrap();
        state.wait_for_persist_jobs();
        assert_eq!(info_field(&state, "rdb_last_bgsave_status"), "err");
        assert_eq!(std::fs::read(&snap_path).unwrap(), first);
        assert!(tmp_files(&dir).is_empty(), "{:?}", tmp_files(&dir));

        // The slot is free again and a later BGSAVE succeeds.
        state.persist_jobs.set_hook(None);
        assert_eq!(
            exec(&state, &[b"BGSAVE"]),
            b"+Background saving started\r\n"
        );
        state.wait_for_persist_jobs();
        assert_eq!(info_field(&state, "rdb_last_bgsave_status"), "ok");
        assert_eq!(
            string_value(&load_records(&snap_path), b"s1"),
            Some(b"second".to_vec())
        );
    }

    #[test]
    fn snapshot_files_are_byte_identical_across_modes_for_a_quiescent_keyspace() {
        let mut files: Vec<Vec<u8>> = Vec::new();
        for mode in [BackgroundMode::Sync, BackgroundMode::BackgroundPit] {
            let dir = temp_dir("bgsave-bytes");
            let state = share(ServerState::from_config(&snapshot_cfg(&dir, mode)).unwrap());
            populate(&state);
            assert_eq!(
                exec(&state, &[b"BGSAVE"]),
                b"+Background saving started\r\n"
            );
            state.wait_for_persist_jobs();
            assert_eq!(info_field(&state, "rdb_last_bgsave_status"), "ok");
            let bg = std::fs::read(dir.join("dump.snap")).unwrap();
            // SAVE stays synchronous in both modes and writes the same bytes.
            assert_eq!(exec(&state, &[b"SAVE"]), b"+OK\r\n");
            assert_eq!(std::fs::read(dir.join("dump.snap")).unwrap(), bg);
            files.push(bg);
        }
        assert!(files[0].len() > 8);
        assert_eq!(files[0], files[1]);
    }

    #[test]
    fn aof_rewrite_files_are_byte_identical_across_modes_for_a_quiescent_keyspace() {
        let mut files = Vec::new();
        for mode in [BackgroundMode::Sync, BackgroundMode::BackgroundPit] {
            let dir = temp_dir("rewrite-bytes");
            let state =
                share(ServerState::from_config(&aof_cfg(&dir, mode, FsyncPolicy::Always)).unwrap());
            populate(&state);
            assert_eq!(
                exec(&state, &[b"BGREWRITEAOF"]),
                b"+Background append only file rewriting started\r\n"
            );
            state.wait_for_persist_jobs();
            assert_eq!(info_field(&state, "aof_last_bgrewrite_status"), "ok");
            files.push(std::fs::read(dir.join("appendonly.aof")).unwrap());
        }
        assert!(!files[0].is_empty());
        assert_eq!(files[0], files[1]);
    }

    fn assert_same_keyspace(live: &ServerState, replayed: &ServerState, keys: &[&[u8]]) {
        for key in keys {
            for verb in [b"TYPE".as_slice(), b"PTTL".as_slice()] {
                let cmd = [verb, key];
                assert_eq!(exec(live, &cmd), exec(replayed, &cmd), "{cmd:?}");
            }
            let t = exec(live, &[b"TYPE", key]);
            let read: Vec<&[u8]> = match t.as_slice() {
                b"+string\r\n" => vec![b"GET", key],
                b"+hash\r\n" => vec![b"HGETALL", key],
                b"+zset\r\n" => vec![b"ZRANGE", key, b"0", b"-1", b"WITHSCORES"],
                _ => vec![b"EXISTS", key],
            };
            assert_eq!(exec(live, &read), exec(replayed, &read), "{read:?}");
        }
    }

    #[test]
    fn background_bgrewriteaof_keeps_every_write_issued_during_the_job_in_order() {
        for fsync in [FsyncPolicy::Always, FsyncPolicy::EverySec] {
            let dir = temp_dir("rewrite-tail");
            let aof_path = dir.join("appendonly.aof");
            let state = share(
                ServerState::from_config(&aof_cfg(&dir, BackgroundMode::BackgroundPit, fsync))
                    .unwrap(),
            );
            populate(&state);
            // History that the compacted base must collapse.
            for _ in 0..5 {
                exec(&state, &[b"INCR", b"ctr"]);
            }
            assert_eq!(exec(&state, &[b"SET", b"gone", b"x"]), b"+OK\r\n");
            assert_eq!(exec(&state, &[b"DEL", b"gone"]), b":1\r\n");

            let hold = hold_at(
                &state.persist_jobs,
                JobKind::AofRewrite,
                JobPhase::BeforeFinalize,
                false,
            );
            assert_eq!(
                exec(&state, &[b"BGREWRITEAOF"]),
                b"+Background append only file rewriting started\r\n"
            );
            hold.reached.recv().unwrap();
            assert_eq!(info_field(&state, "aof_rewrite_in_progress"), "1");
            assert_eq!(
                exec(&state, &[b"BGREWRITEAOF"]),
                err_reply(AOF_REWRITE_IN_PROGRESS_ERR)
            );

            // Non-idempotent writes during the job: each must apply exactly
            // once after replay.
            assert_eq!(exec(&state, &[b"INCR", b"ctr"]), b":16\r\n");
            assert_eq!(exec(&state, &[b"SET", b"s1", b"during"]), b"+OK\r\n");
            assert_eq!(exec(&state, &[b"HDEL", b"h", b"f1"]), b":1\r\n");
            let mut conn = ConnState::new(true);
            exec_on(&state, &mut conn, &[b"MULTI"]);
            exec_on(&state, &mut conn, &[b"INCRBY", b"ctr", b"100"]);
            exec_on(&state, &mut conn, &[b"SET", b"tx", b"1"]);
            assert_eq!(
                exec_on(&state, &mut conn, &[b"EXEC"]),
                b"*2\r\n:116\r\n+OK\r\n"
            );
            assert_eq!(exec(&state, &[b"DEL", b"bm"]), b":1\r\n");

            hold.release.send(()).unwrap();
            state.wait_for_persist_jobs();
            assert_eq!(info_field(&state, "aof_rewrite_in_progress"), "0");
            assert_eq!(info_field(&state, "aof_last_bgrewrite_status"), "ok");

            // Writes after the swap land in the new file.
            assert_eq!(exec(&state, &[b"INCR", b"ctr"]), b":117\r\n");
            assert_eq!(exec(&state, &[b"SET", b"after", b"y"]), b"+OK\r\n");
            state.flush_aof().unwrap();

            let bytes = std::fs::read(&aof_path).unwrap();
            assert!(
                !String::from_utf8_lossy(&bytes).contains("gone"),
                "the rewritten AOF must not carry pre-capture history"
            );
            let replayed = replay_copy(&aof_path);
            assert_same_keyspace(
                &state,
                &replayed,
                &[
                    b"s1", b"s2", b"ctr", b"h", b"z", b"bm", b"tx", b"after", b"gone",
                ],
            );
            assert_eq!(exec(&replayed, &[b"GET", b"ctr"]), b"$3\r\n117\r\n");
            assert!(tmp_files(&dir).is_empty(), "{:?}", tmp_files(&dir));
        }
    }

    #[test]
    fn background_bgrewriteaof_inside_multi_observes_the_whole_transaction() {
        for fsync in [FsyncPolicy::Always, FsyncPolicy::EverySec] {
            let dir = temp_dir("rewrite-multi");
            let aof_path = dir.join("appendonly.aof");
            let state = share(
                ServerState::from_config(&aof_cfg(&dir, BackgroundMode::BackgroundPit, fsync))
                    .unwrap(),
            );
            let mut conn = ConnState::new(true);
            exec_on(&state, &mut conn, &[b"MULTI"]);
            exec_on(&state, &mut conn, &[b"INCR", b"c"]);
            exec_on(&state, &mut conn, &[b"BGREWRITEAOF"]);
            exec_on(&state, &mut conn, &[b"SET", b"a", b"1"]);
            assert_eq!(
                exec_on(&state, &mut conn, &[b"EXEC"]),
                b"*3\r\n:1\r\n+Background append only file rewriting started\r\n+OK\r\n"
            );
            state.wait_for_persist_jobs();
            assert_eq!(info_field(&state, "aof_last_bgrewrite_status"), "ok");
            state.flush_aof().unwrap();
            let replayed = replay_copy(&aof_path);
            assert_eq!(
                exec(&replayed, &[b"GET", b"c"]),
                b"$1\r\n1\r\n",
                "{fsync:?}"
            );
            assert_eq!(exec(&replayed, &[b"GET", b"a"]), b"$1\r\n1\r\n");
        }
    }

    #[test]
    fn background_bgrewriteaof_writes_frames_still_staged_at_the_switch_and_finalize() {
        let dir = temp_dir("rewrite-staged");
        let aof_path = dir.join("appendonly.aof");
        let state = share(
            ServerState::from_config(&aof_cfg(
                &dir,
                BackgroundMode::BackgroundPit,
                FsyncPolicy::EverySec,
            ))
            .unwrap(),
        );
        let mut conn = ConnState::new(true);
        assert_eq!(exec(&state, &[b"INCR", b"c"]), b":1\r\n");
        // Staged, not written, when BGREWRITEAOF takes the switch point: it
        // belongs to the captured state and must not reappear in the tail.
        assert_eq!(stage(&state, &mut conn, &[b"INCR", b"c"]), b":2\r\n");

        let hold = hold_phases(
            &state.persist_jobs,
            JobKind::AofRewrite,
            &[JobPhase::BeforeFinalize, JobPhase::AfterPreCopy],
            false,
        );
        assert_eq!(
            exec(&state, &[b"BGREWRITEAOF"]),
            b"+Background append only file rewriting started\r\n"
        );
        // Staged before the ungated tail copy.
        assert_eq!(hold.reached.recv().unwrap(), JobPhase::BeforeFinalize);
        assert_eq!(stage(&state, &mut conn, &[b"INCR", b"c"]), b":3\r\n");
        hold.release.send(()).unwrap();
        // Staged after it: only the gated delta copy can carry it.
        assert_eq!(hold.reached.recv().unwrap(), JobPhase::AfterPreCopy);
        assert_eq!(stage(&state, &mut conn, &[b"INCR", b"c"]), b":4\r\n");
        hold.release.send(()).unwrap();
        state.wait_for_persist_jobs();
        assert_eq!(info_field(&state, "aof_last_bgrewrite_status"), "ok");

        state.flush_aof().unwrap();
        let replayed = replay_copy(&aof_path);
        assert_eq!(exec(&replayed, &[b"GET", b"c"]), b"$1\r\n4\r\n");
    }

    #[test]
    fn background_bgrewriteaof_keeps_eviction_deletes_logged_during_the_job() {
        use expanse_kv_engine::{EngineConfig, EvictionPolicy};
        let dir = temp_dir("rewrite-evict");
        let aof_path = dir.join("appendonly.aof");
        let state = share(
            ServerState::from_config(&ServerConfig {
                engine: EngineConfig {
                    max_memory: 24 * 1024,
                    eviction_policy: EvictionPolicy::AllKeysLru,
                    shards: 1,
                },
                ..aof_cfg(&dir, BackgroundMode::BackgroundPit, FsyncPolicy::EverySec)
            })
            .unwrap(),
        );
        let val = vec![b'x'; 1024];
        for i in 0..12u32 {
            let key = format!("pre:{i:03}").into_bytes();
            assert_eq!(exec(&state, &[b"SET", &key, &val]), b"+OK\r\n");
        }
        let hold = hold_phases(
            &state.persist_jobs,
            JobKind::AofRewrite,
            &[JobPhase::BeforeFinalize, JobPhase::AfterPreCopy],
            false,
        );
        assert_eq!(
            exec(&state, &[b"BGREWRITEAOF"]),
            b"+Background append only file rewriting started\r\n"
        );
        let evictions_before = state.aof_eviction_concurrent_total.load(Ordering::Relaxed)
            + state.aof_eviction_slow_path_total.load(Ordering::Relaxed);
        let mut conn = ConnState::new(true);
        for phase in [JobPhase::BeforeFinalize, JobPhase::AfterPreCopy] {
            assert_eq!(hold.reached.recv().unwrap(), phase);
            for i in 0..30u32 {
                let key = format!("during:{phase:?}:{i:03}").into_bytes();
                // Alternate written and staged frames.
                let reply = if i % 2 == 0 {
                    exec(&state, &[b"SET", &key, &val])
                } else {
                    stage(&state, &mut conn, &[b"SET", &key, &val])
                };
                assert_eq!(reply, b"+OK\r\n");
            }
            hold.release.send(()).unwrap();
        }
        state.wait_for_persist_jobs();
        assert_eq!(info_field(&state, "aof_last_bgrewrite_status"), "ok");
        let evictions = state.aof_eviction_concurrent_total.load(Ordering::Relaxed)
            + state.aof_eviction_slow_path_total.load(Ordering::Relaxed)
            - evictions_before;
        assert!(evictions > 0, "expected evictions during the job");

        state.flush_aof().unwrap();
        let raw = std::fs::read(&aof_path).unwrap();
        assert!(raw.windows(7).any(|w| w == b"$3\r\nDEL"), "no DEL frames");
        let replayed = replay_copy(&aof_path);
        let live = dump(&state);
        assert!(live.len() < 72, "evictions must have removed keys");
        assert_eq!(dump(&replayed), live);
    }

    #[test]
    fn background_bgrewriteaof_racing_concurrent_writers_replays_to_live_state() {
        use std::sync::atomic::AtomicUsize;
        for fsync in [FsyncPolicy::Always, FsyncPolicy::EverySec] {
            let dir = temp_dir("rewrite-stress");
            let aof_path = dir.join("appendonly.aof");
            let state = share(
                ServerState::from_config(&aof_cfg(&dir, BackgroundMode::BackgroundPit, fsync))
                    .unwrap(),
            );
            let ops = Arc::new(AtomicUsize::new(0));
            let stop = Arc::new(AtomicBool::new(false));
            let writers: Vec<_> = (0..4u32)
                .map(|t| {
                    let state = Arc::clone(&state);
                    let ops = Arc::clone(&ops);
                    let stop = Arc::clone(&stop);
                    std::thread::spawn(move || {
                        let mut conn = ConnState::new(true);
                        let mut i = 0u32;
                        while !stop.load(Ordering::Acquire) {
                            let k = format!("k{}", i % 37).into_bytes();
                            let own = format!("t{t}:{}", i % 11).into_bytes();
                            let v = format!("{t}:{i}").into_bytes();
                            match i % 5 {
                                0 => {
                                    exec_on(&state, &mut conn, &[b"INCR", b"shared"]);
                                }
                                1 => {
                                    stage(&state, &mut conn, &[b"SET", &k, &v]);
                                }
                                2 => {
                                    exec_on(&state, &mut conn, &[b"HSET", b"h", &own, &v]);
                                }
                                3 => {
                                    exec_on(&state, &mut conn, &[b"MULTI"]);
                                    exec_on(&state, &mut conn, &[b"INCRBY", &own, b"3"]);
                                    exec_on(&state, &mut conn, &[b"DEL", &k]);
                                    exec_on(&state, &mut conn, &[b"EXEC"]);
                                }
                                _ => {
                                    exec_on(&state, &mut conn, &[b"ZADD", b"z", b"1", &own]);
                                }
                            }
                            i += 1;
                            ops.fetch_add(1, Ordering::AcqRel);
                        }
                    })
                })
                .collect();
            let wait_ops = |n: usize| {
                let target = ops.load(Ordering::Acquire) + n;
                while ops.load(Ordering::Acquire) < target {
                    std::thread::yield_now();
                }
            };

            wait_ops(200);
            let hold = hold_phases(
                &state.persist_jobs,
                JobKind::AofRewrite,
                &[JobPhase::BeforeFinalize, JobPhase::AfterPreCopy],
                false,
            );
            assert_eq!(
                exec(&state, &[b"BGREWRITEAOF"]),
                b"+Background append only file rewriting started\r\n"
            );
            for _ in 0..2 {
                hold.reached.recv().unwrap();
                wait_ops(200);
                hold.release.send(()).unwrap();
            }
            // The gated finalize races the writers, which keep running.
            state.wait_for_persist_jobs();
            assert_eq!(info_field(&state, "aof_last_bgrewrite_status"), "ok");
            // A second, unparked rewrite races them as well.
            state.persist_jobs.set_hook(None);
            assert_eq!(
                exec(&state, &[b"BGREWRITEAOF"]),
                b"+Background append only file rewriting started\r\n"
            );
            state.wait_for_persist_jobs();
            wait_ops(200);
            stop.store(true, Ordering::Release);
            for w in writers {
                w.join().unwrap();
            }
            assert_eq!(info_field(&state, "aof_last_bgrewrite_status"), "ok");

            state.flush_aof().unwrap();
            let replayed = replay_copy(&aof_path);
            assert_eq!(dump(&replayed), dump(&state), "{fsync:?}");
        }
    }

    #[test]
    fn background_bgrewriteaof_fault_during_the_base_write_frees_the_slot_at_once() {
        let dir = temp_dir("rewrite-fault-early");
        let aof_path = dir.join("appendonly.aof");
        let mut raw = ServerState::from_config(&aof_cfg(
            &dir,
            BackgroundMode::BackgroundPit,
            FsyncPolicy::Always,
        ))
        .unwrap();
        let fail_next = Arc::new(AtomicBool::new(false));
        let fail_hook = Arc::clone(&fail_next);
        raw.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Append && fail_hook.swap(false, Ordering::SeqCst) {
                return Err("injected append error".to_string());
            }
            Ok(())
        }));
        let state = share(raw);
        populate(&state);

        let hold = hold_at(
            &state.persist_jobs,
            JobKind::AofRewrite,
            JobPhase::AfterFirstRecord,
            false,
        );
        assert_eq!(
            exec(&state, &[b"BGREWRITEAOF"]),
            b"+Background append only file rewriting started\r\n"
        );
        hold.reached.recv().unwrap();
        fail_next.store(true, Ordering::SeqCst);
        let reply = exec(&state, &[b"SET", b"lost", b"1"]);
        assert!(reply.starts_with(b"-ERR AOF append failed"), "{reply:?}");
        hold.release.send(()).unwrap();
        state.wait_for_persist_jobs();

        // Abandoned before the rest of the base, not at the finalize step.
        let seen = hold.seen.lock().unwrap().clone();
        assert_eq!(
            seen,
            vec![JobPhase::BeforeWrite, JobPhase::AfterFirstRecord],
            "the job must stop at the next record once the fault latches"
        );
        assert_eq!(info_field(&state, "aof_last_bgrewrite_status"), "err");
        assert!(tmp_files(&dir).is_empty(), "{:?}", tmp_files(&dir));

        // Recovery is available immediately.
        state.persist_jobs.set_hook(None);
        assert_eq!(
            exec(&state, &[b"BGREWRITEAOF"]),
            b"+Background append only file rewriting started\r\n"
        );
        assert!(!state.aof_faulted.load(Ordering::Acquire));
        let replayed = replay_copy(&aof_path);
        assert_eq!(dump(&replayed), dump(&state));
    }

    #[test]
    fn background_bgrewriteaof_aborts_before_rename_when_a_ticket_is_unemitted() {
        let dir = temp_dir("rewrite-precheck");
        let aof_path = dir.join("appendonly.aof");
        let state = share(
            ServerState::from_config(&aof_cfg(
                &dir,
                BackgroundMode::BackgroundPit,
                FsyncPolicy::EverySec,
            ))
            .unwrap(),
        );
        populate(&state);
        assert_eq!(exec(&state, &[b"SET", b"gone", b"x"]), b"+OK\r\n");
        assert_eq!(exec(&state, &[b"DEL", b"gone"]), b":1\r\n");

        // At the last moment before the rename (gate, io_mutex and buf_mutex
        // held), simulate a ticket issued but never emitted: the failure a
        // missed drain would cause. Record the live AOF as it is then.
        let weak = Arc::downgrade(&state);
        let path = aof_path.clone();
        let at_rename: Arc<Mutex<Option<Vec<u8>>>> = Arc::new(Mutex::new(None));
        let at_rename_hook = Arc::clone(&at_rename);
        let hook: JobHook = Arc::new(move |k, p| {
            if k == JobKind::AofRewrite && p == JobPhase::BeforeRename {
                let st = weak.upgrade().expect("state alive");
                st.aof_next_seq.fetch_add(1, Ordering::AcqRel);
                *at_rename_hook.lock().unwrap() = Some(std::fs::read(&path)?);
            }
            Ok(())
        });
        state.persist_jobs.set_hook(Some(hook));

        assert_eq!(
            exec(&state, &[b"BGREWRITEAOF"]),
            b"+Background append only file rewriting started\r\n"
        );
        state.wait_for_persist_jobs();
        state.persist_jobs.set_hook(None);
        state.aof_next_seq.fetch_sub(1, Ordering::AcqRel);

        assert_eq!(info_field(&state, "aof_last_bgrewrite_status"), "err");
        let before = at_rename
            .lock()
            .unwrap()
            .clone()
            .expect("job reached the rename check");
        let after = std::fs::read(&aof_path).unwrap();
        assert_eq!(after, before, "the live AOF must be unchanged: no rename");
        assert!(
            String::from_utf8_lossy(&after).contains("gone"),
            "the uncompacted live AOF must still be in place"
        );
        assert!(tmp_files(&dir).is_empty(), "{:?}", tmp_files(&dir));
        assert!(!state.aof_faulted.load(Ordering::Acquire));

        // The kept AOF still accepts writes and replays to the live state.
        assert_eq!(exec(&state, &[b"INCR", b"ctr"]), b":11\r\n");
        state.flush_aof().unwrap();
        assert_eq!(dump(&replay_copy(&aof_path)), dump(&state));
    }

    #[test]
    fn rewrite_completeness_check_rejects_staged_bytes_and_unemitted_tickets() {
        let mut buf = AofBufferState::new(PathBuf::from("unused.aof"));
        assert_eq!(ServerState::check_rewrite_complete(&buf, 0), Ok(()));
        buf.next_emit_seq = 7;
        assert_eq!(ServerState::check_rewrite_complete(&buf, 7), Ok(()));
        assert!(ServerState::check_rewrite_complete(&buf, 8).is_err());
        buf.staging.extend_from_slice(b"*1\r\n$4\r\nPING\r\n");
        assert!(ServerState::check_rewrite_complete(&buf, 7).is_err());
    }

    #[test]
    fn tail_copy_stops_when_the_fault_latch_is_set() {
        let dir = temp_dir("tail-copy-fault");
        let live = dir.join("live.aof");
        let mut frames = Vec::new();
        for i in 0..50_000u32 {
            let v = i.to_string();
            expanse_kv_persist::aof::encode_aof_command(&[b"SET", b"k", v.as_bytes()], &mut frames);
        }
        std::fs::write(&live, &frames).unwrap();
        let end = frames.len() as u64;
        assert!(end > 256 * 1024, "needs more than one chunk");

        for faulted in [true, false] {
            let target = dir.join(format!("copy-{faulted}.aof"));
            let mut sp = AofSwitchPoint {
                path: live.clone(),
                reader: File::open(&live).unwrap(),
                offset: 0,
            };
            let flag = AtomicBool::new(faulted);
            let res = rewrite_aof_atomic_and_open_file(&target, FsyncPolicy::No, |sink| {
                copy_aof_range(&mut sp, end, sink, &flag)
            });
            if faulted {
                assert!(res.is_err());
                assert!(!target.exists(), "an aborted copy must not be renamed");
                assert_eq!(sp.offset, 0);
            } else {
                assert!(res.is_ok());
                assert_eq!(std::fs::read(&target).unwrap(), frames);
                assert_eq!(sp.offset, end);
            }
        }
        assert!(tmp_files(&dir).is_empty(), "{:?}", tmp_files(&dir));
    }

    #[test]
    fn configuration_errors_do_not_occupy_the_slot_or_change_the_status() {
        let state = share(ServerState::from_config(&ServerConfig::default()).unwrap());
        for mode_cmd in [&b"SAVE"[..], b"BGSAVE"] {
            assert_eq!(
                exec(&state, &[mode_cmd]),
                b"-ERR snapshot path not configured (--snapshot)\r\n"
            );
        }
        assert_eq!(
            exec(&state, &[b"BGREWRITEAOF"]),
            b"-ERR AOF not configured (--aof)\r\n"
        );
        assert_eq!(info_field(&state, "rdb_last_bgsave_status"), "ok");
        assert_eq!(info_field(&state, "aof_last_bgrewrite_status"), "ok");
    }

    #[test]
    fn background_bgrewriteaof_is_abandoned_when_the_aof_faults_mid_job() {
        let dir = temp_dir("rewrite-fault");
        let aof_path = dir.join("appendonly.aof");
        let mut raw = ServerState::from_config(&aof_cfg(
            &dir,
            BackgroundMode::BackgroundPit,
            FsyncPolicy::Always,
        ))
        .unwrap();
        let fail_next = Arc::new(AtomicBool::new(false));
        let fail_hook = Arc::clone(&fail_next);
        raw.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == AofIoOp::Append && fail_hook.swap(false, Ordering::SeqCst) {
                return Err("injected append error".to_string());
            }
            Ok(())
        }));
        let state = share(raw);
        populate(&state);

        let hold = hold_at(
            &state.persist_jobs,
            JobKind::AofRewrite,
            JobPhase::BeforeFinalize,
            false,
        );
        assert_eq!(
            exec(&state, &[b"BGREWRITEAOF"]),
            b"+Background append only file rewriting started\r\n"
        );
        hold.reached.recv().unwrap();
        fail_next.store(true, Ordering::SeqCst);
        let reply = exec(&state, &[b"SET", b"lost", b"1"]);
        assert!(reply.starts_with(b"-ERR AOF append failed"), "{reply:?}");
        assert!(state.aof_faulted.load(Ordering::Acquire));

        hold.release.send(()).unwrap();
        state.wait_for_persist_jobs();
        assert_eq!(info_field(&state, "aof_last_bgrewrite_status"), "err");
        // The fault stays latched and no temp file is left behind.
        assert!(state.aof_faulted.load(Ordering::Acquire));
        assert!(tmp_files(&dir).is_empty(), "{:?}", tmp_files(&dir));

        // A BGREWRITEAOF while faulted runs the synchronous recovery path:
        // when it replies, the fault is cleared and the file is complete.
        state.persist_jobs.set_hook(None);
        assert_eq!(
            exec(&state, &[b"BGREWRITEAOF"]),
            b"+Background append only file rewriting started\r\n"
        );
        assert!(!state.aof_faulted.load(Ordering::Acquire));
        assert_eq!(info_field(&state, "aof_rewrite_in_progress"), "0");
        assert_eq!(info_field(&state, "aof_last_bgrewrite_status"), "ok");
        let replayed = replay_copy(&aof_path);
        assert_same_keyspace(&state, &replayed, &[b"s1", b"ctr", b"h", b"lost"]);
    }

    #[test]
    fn background_bgrewriteaof_without_a_shared_handle_runs_synchronously() {
        let dir = temp_dir("rewrite-unshared");
        let aof_path = dir.join("appendonly.aof");
        let state = ServerState::from_config(&aof_cfg(
            &dir,
            BackgroundMode::BackgroundPit,
            FsyncPolicy::Always,
        ))
        .unwrap();
        // No `install_shared_handle`. The parking hook is never reached on the
        // synchronous path, so this test would hang if the job were spawned.
        let _hold = hold_at(
            &state.persist_jobs,
            JobKind::AofRewrite,
            JobPhase::BeforeFinalize,
            false,
        );
        exec(&state, &[b"SET", b"k", b"old"]);
        exec(&state, &[b"SET", b"k", b"new"]);
        assert_eq!(
            exec(&state, &[b"BGREWRITEAOF"]),
            b"+Background append only file rewriting started\r\n"
        );
        assert_eq!(info_field(&state, "aof_rewrite_in_progress"), "0");
        let mut expected = Vec::new();
        expanse_kv_persist::aof::encode_aof_command(&[b"SET", b"k", b"new"], &mut expected);
        assert_eq!(std::fs::read(&aof_path).unwrap(), expected);
    }
}
