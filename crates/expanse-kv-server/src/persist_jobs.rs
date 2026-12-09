//! Background persistence job state for `BGSAVE` and `BGREWRITEAOF`
//! (`docs/PRD.md` §4.2, issue #145).
//!
//! This module is the seam between the command router and however a
//! background persistence job is executed. It owns only job bookkeeping:
//!
//! - at most one `BGSAVE` and at most one `BGREWRITEAOF` in progress at a time
//!   (a second request is rejected with the Redis error text, see
//!   [`BGSAVE_IN_PROGRESS_ERR`] and [`AOF_REWRITE_IN_PROGRESS_ERR`]);
//! - the status (`ok` / `err`) of the last finished job of each kind and the
//!   time of the last successful save;
//! - the `INFO persistence` fields derived from that state.
//!
//! How a job runs is selected separately by [`BackgroundMode`], read from the
//! `--bgsave-mode` and `--bgrewriteaof-mode` flags in one place
//! (`ServerState::from_config`). The execution strategies live in
//! `router::background`.

use std::fmt;
use std::str::FromStr;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{SystemTime, UNIX_EPOCH};

/// Error reply (without the leading `-`) for a `BGSAVE` or `SAVE` issued while
/// a `BGSAVE` is in progress.
pub const BGSAVE_IN_PROGRESS_ERR: &[u8] = b"ERR Background save already in progress";

/// Error reply (without the leading `-`) for a `BGREWRITEAOF` issued while an
/// AOF rewrite is in progress.
pub const AOF_REWRITE_IN_PROGRESS_ERR: &[u8] =
    b"ERR Background append only file rewriting already in progress";

/// Execution strategy for a background persistence command.
///
/// This enum is the ablation switch for issue #145. [`BackgroundMode::Sync`]
/// is the default and runs the command on the calling client thread exactly
/// as before the switch existed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BackgroundMode {
    /// Run synchronously on the client command thread (pre-#145 behaviour).
    #[default]
    Sync,
    /// Capture a point-in-time in-memory copy of the logical keyspace under
    /// the exclusive transaction gate, release the gate, then serialize and
    /// write the file on a background thread. Costs roughly one extra copy of
    /// the live data in memory while the job runs (unmeasured).
    BackgroundPit,
}

impl BackgroundMode {
    /// Returns the flag spelling of this mode (`sync` or `background-pit`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sync => "sync",
            Self::BackgroundPit => "background-pit",
        }
    }
}

impl fmt::Display for BackgroundMode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for BackgroundMode {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "sync" => Ok(Self::Sync),
            "background-pit" => Ok(Self::BackgroundPit),
            _ => Err(format!(
                "invalid background persistence mode `{s}` (expected sync | background-pit)"
            )),
        }
    }
}

/// Kind of background persistence job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobKind {
    /// `BGSAVE` (binary snapshot).
    BgSave,
    /// `BGREWRITEAOF` (AOF compaction).
    AofRewrite,
}

impl JobKind {
    /// Error reply (without the leading `-`) when this kind is already running.
    #[must_use]
    pub const fn overlap_error(self) -> &'static [u8] {
        match self {
            Self::BgSave => BGSAVE_IN_PROGRESS_ERR,
            Self::AofRewrite => AOF_REWRITE_IN_PROGRESS_ERR,
        }
    }
}

/// Test-only interception points inside a background job.
#[cfg(test)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum JobPhase {
    /// On the background thread, after the point-in-time capture and before
    /// the temporary file is created.
    BeforeWrite,
    /// After the first record has been written to the temporary file and
    /// before the file is synced and renamed.
    AfterFirstRecord,
    /// `BGREWRITEAOF` only: after the compacted base is written and synced,
    /// before the tail logged so far is copied without the gate.
    BeforeFinalize,
    /// `BGREWRITEAOF` only: after that ungated tail copy, before the
    /// exclusive gate is taken to copy the remaining delta and rename.
    AfterPreCopy,
    /// `BGREWRITEAOF` only: under the gate with `io_mutex` and `buf_mutex`
    /// held, immediately before the pre-rename completeness check.
    BeforeRename,
}

/// Test-only hook. Returning an error aborts the job at that phase.
#[cfg(test)]
pub(crate) type JobHook = Arc<dyn Fn(JobKind, JobPhase) -> std::io::Result<()> + Send + Sync>;

#[derive(Debug, Clone, Copy)]
struct Slot {
    in_progress: bool,
    last_ok: bool,
}

impl Slot {
    const fn idle() -> Self {
        Self {
            in_progress: false,
            last_ok: true,
        }
    }
}

#[derive(Debug)]
struct Inner {
    bgsave: Slot,
    aof_rewrite: Slot,
    last_save_unix_secs: u64,
}

impl Inner {
    fn slot_mut(&mut self, kind: JobKind) -> &mut Slot {
        match kind {
            JobKind::BgSave => &mut self.bgsave,
            JobKind::AofRewrite => &mut self.aof_rewrite,
        }
    }

    fn slot(&self, kind: JobKind) -> Slot {
        match kind {
            JobKind::BgSave => self.bgsave,
            JobKind::AofRewrite => self.aof_rewrite,
        }
    }
}

/// Snapshot of one job kind's state, as reported by `INFO persistence`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JobStatus {
    /// `true` while a job of this kind is running.
    pub in_progress: bool,
    /// `true` if the last finished job of this kind succeeded (also `true`
    /// before any job has run, matching Redis).
    pub last_ok: bool,
}

/// Shared background persistence job state.
///
/// Lock discipline: `inner` is a leaf lock. It is never held while acquiring
/// the transaction gate, an AOF mutex or an engine lock, and never across I/O.
pub struct PersistJobs {
    inner: Mutex<Inner>,
    idle: Condvar,
    #[cfg(test)]
    hook: Mutex<Option<JobHook>>,
}

impl fmt::Debug for PersistJobs {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PersistJobs")
            .field("inner", &*self.lock())
            .finish_non_exhaustive()
    }
}

fn unix_secs_now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

impl PersistJobs {
    /// Creates idle job state. The last-save time starts at construction time
    /// (server start), as in Redis.
    #[must_use]
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(Inner {
                bgsave: Slot::idle(),
                aof_rewrite: Slot::idle(),
                last_save_unix_secs: unix_secs_now(),
            }),
            idle: Condvar::new(),
            #[cfg(test)]
            hook: Mutex::new(None),
        })
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        // The state is plain flags; a panic while holding the lock cannot
        // leave it torn, so recover from poisoning rather than propagate it.
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Claims the slot for `kind`.
    ///
    /// # Errors
    /// Returns the overlap error reply if a job of `kind` is already running.
    pub fn try_begin(self: &Arc<Self>, kind: JobKind) -> Result<JobGuard, &'static [u8]> {
        let mut inner = self.lock();
        let slot = inner.slot_mut(kind);
        if slot.in_progress {
            return Err(kind.overlap_error());
        }
        slot.in_progress = true;
        Ok(JobGuard {
            jobs: Arc::clone(self),
            kind,
            records_status: true,
            finished: false,
        })
    }

    /// Claims the snapshot slot for a foreground `SAVE`.
    ///
    /// `SAVE` and `BGSAVE` write the same file, so they exclude each other:
    /// while either runs, the other is rejected with
    /// [`BGSAVE_IN_PROGRESS_ERR`] and `rdb_bgsave_in_progress` reads `1`. A
    /// finished `SAVE` updates the last-save time but not
    /// `rdb_last_bgsave_status`.
    ///
    /// # Errors
    /// Returns [`BGSAVE_IN_PROGRESS_ERR`] if a snapshot job is already running.
    pub fn try_begin_save(self: &Arc<Self>) -> Result<JobGuard, &'static [u8]> {
        let mut guard = self.try_begin(JobKind::BgSave)?;
        guard.records_status = false;
        Ok(guard)
    }

    /// Returns the current state of `kind`.
    #[must_use]
    pub fn status(&self, kind: JobKind) -> JobStatus {
        let slot = self.lock().slot(kind);
        JobStatus {
            in_progress: slot.in_progress,
            last_ok: slot.last_ok,
        }
    }

    /// Unix time in seconds of the last successful `SAVE` or `BGSAVE` (server
    /// start time if none has succeeded).
    #[must_use]
    pub fn last_save_unix_secs(&self) -> u64 {
        self.lock().last_save_unix_secs
    }

    /// Records a successful synchronous `SAVE`.
    pub fn record_save_success(&self) {
        self.lock().last_save_unix_secs = unix_secs_now();
    }

    /// Blocks until no job of `kind` is running.
    pub fn wait_idle(&self, kind: JobKind) {
        let mut inner = self.lock();
        while inner.slot(kind).in_progress {
            inner = self
                .idle
                .wait(inner)
                .unwrap_or_else(std::sync::PoisonError::into_inner);
        }
    }

    /// Blocks until no job of any kind is running (graceful shutdown).
    pub fn wait_all_idle(&self) {
        self.wait_idle(JobKind::BgSave);
        self.wait_idle(JobKind::AofRewrite);
    }

    /// Appends the `INFO persistence` job fields (CRLF-terminated lines).
    pub fn write_info_fields(
        &self,
        bgsave_mode: BackgroundMode,
        bgrewriteaof_mode: BackgroundMode,
        out: &mut String,
    ) {
        let inner = self.lock();
        let status = |ok: bool| if ok { "ok" } else { "err" };
        out.push_str(&format!(
            "rdb_bgsave_in_progress:{}\r\nrdb_last_save_time:{}\r\nrdb_last_bgsave_status:{}\r\naof_rewrite_in_progress:{}\r\naof_last_bgrewrite_status:{}\r\nbgsave_mode:{bgsave_mode}\r\nbgrewriteaof_mode:{bgrewriteaof_mode}\r\n",
            u8::from(inner.bgsave.in_progress),
            inner.last_save_unix_secs,
            status(inner.bgsave.last_ok),
            u8::from(inner.aof_rewrite.in_progress),
            status(inner.aof_rewrite.last_ok),
        ));
    }

    fn finish(&self, kind: JobKind, ok: bool, records_status: bool) {
        {
            let mut inner = self.lock();
            let slot = inner.slot_mut(kind);
            slot.in_progress = false;
            if records_status {
                slot.last_ok = ok;
            }
            if ok && kind == JobKind::BgSave {
                inner.last_save_unix_secs = unix_secs_now();
            }
        }
        self.idle.notify_all();
    }

    /// Installs (or clears) the test hook.
    #[cfg(test)]
    pub(crate) fn set_hook(&self, hook: Option<JobHook>) {
        *self
            .hook
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = hook;
    }

    /// Runs the test hook for `phase`, if one is installed.
    #[cfg(test)]
    pub(crate) fn run_hook(&self, kind: JobKind, phase: JobPhase) -> std::io::Result<()> {
        let hook = self
            .hook
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        hook.map_or(Ok(()), |h| h(kind, phase))
    }
}

/// Ownership of one job slot. Finishing records the outcome; dropping an
/// unfinished guard (for example on a panic in the job) records `err` so the
/// slot is never leaked as permanently in progress.
#[must_use = "dropping a JobGuard immediately records the job as failed"]
pub struct JobGuard {
    jobs: Arc<PersistJobs>,
    kind: JobKind,
    records_status: bool,
    finished: bool,
}

impl JobGuard {
    /// Kind of job this guard owns.
    #[must_use]
    pub fn kind(&self) -> JobKind {
        self.kind
    }

    /// Shared job state this guard belongs to.
    #[must_use]
    pub fn jobs(&self) -> &Arc<PersistJobs> {
        &self.jobs
    }

    /// Releases the slot and records the outcome.
    pub fn finish(mut self, ok: bool) {
        self.finished = true;
        self.jobs.finish(self.kind, ok, self.records_status);
    }
}

impl Drop for JobGuard {
    fn drop(&mut self) {
        if !self.finished {
            self.jobs.finish(self.kind, false, self.records_status);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn info(jobs: &PersistJobs) -> String {
        let mut s = String::new();
        jobs.write_info_fields(BackgroundMode::Sync, BackgroundMode::BackgroundPit, &mut s);
        s
    }

    #[test]
    fn mode_parses_flag_spellings_and_rejects_others() {
        assert_eq!("sync".parse::<BackgroundMode>(), Ok(BackgroundMode::Sync));
        assert_eq!(
            "Background-PIT".parse::<BackgroundMode>(),
            Ok(BackgroundMode::BackgroundPit)
        );
        assert!("fork".parse::<BackgroundMode>().is_err());
        assert_eq!(BackgroundMode::default(), BackgroundMode::Sync);
        assert_eq!(BackgroundMode::BackgroundPit.to_string(), "background-pit");
    }

    #[test]
    fn second_begin_of_same_kind_is_rejected_until_finish() {
        let jobs = PersistJobs::new();
        let g = jobs.try_begin(JobKind::BgSave).unwrap();
        assert_eq!(
            jobs.try_begin(JobKind::BgSave).err(),
            Some(BGSAVE_IN_PROGRESS_ERR)
        );
        // The other kind is independent.
        let r = jobs.try_begin(JobKind::AofRewrite).unwrap();
        assert_eq!(
            jobs.try_begin(JobKind::AofRewrite).err(),
            Some(AOF_REWRITE_IN_PROGRESS_ERR)
        );
        g.finish(true);
        r.finish(true);
        jobs.try_begin(JobKind::BgSave).unwrap().finish(true);
    }

    #[test]
    fn info_fields_track_progress_and_last_status() {
        let jobs = PersistJobs::new();
        let s = info(&jobs);
        assert!(s.contains("rdb_bgsave_in_progress:0\r\n"), "{s}");
        assert!(s.contains("rdb_last_bgsave_status:ok\r\n"), "{s}");
        assert!(s.contains("aof_rewrite_in_progress:0\r\n"), "{s}");
        assert!(s.contains("bgsave_mode:sync\r\n"), "{s}");
        assert!(s.contains("bgrewriteaof_mode:background-pit\r\n"), "{s}");

        let g = jobs.try_begin(JobKind::BgSave).unwrap();
        assert!(info(&jobs).contains("rdb_bgsave_in_progress:1\r\n"));
        g.finish(false);
        let s = info(&jobs);
        assert!(s.contains("rdb_bgsave_in_progress:0\r\n"), "{s}");
        assert!(s.contains("rdb_last_bgsave_status:err\r\n"), "{s}");
        assert!(s.contains("aof_last_bgrewrite_status:ok\r\n"), "{s}");

        let r = jobs.try_begin(JobKind::AofRewrite).unwrap();
        assert!(info(&jobs).contains("aof_rewrite_in_progress:1\r\n"));
        drop(r);
        let s = info(&jobs);
        assert!(s.contains("aof_rewrite_in_progress:0\r\n"), "{s}");
        assert!(
            s.contains("aof_last_bgrewrite_status:err\r\n"),
            "an unfinished guard dropped must record err: {s}"
        );
    }

    #[test]
    fn save_shares_the_snapshot_slot_but_not_the_bgsave_status() {
        let jobs = PersistJobs::new();
        let save = jobs.try_begin_save().unwrap();
        assert_eq!(
            jobs.try_begin(JobKind::BgSave).err(),
            Some(BGSAVE_IN_PROGRESS_ERR)
        );
        save.finish(false);
        assert_eq!(
            jobs.status(JobKind::BgSave),
            JobStatus {
                in_progress: false,
                last_ok: true
            },
            "a failed SAVE must not change rdb_last_bgsave_status"
        );
        let bg = jobs.try_begin(JobKind::BgSave).unwrap();
        assert_eq!(jobs.try_begin_save().err(), Some(BGSAVE_IN_PROGRESS_ERR));
        bg.finish(true);
    }

    #[test]
    fn wait_idle_returns_after_finish_on_another_thread() {
        let jobs = PersistJobs::new();
        let g = jobs.try_begin(JobKind::AofRewrite).unwrap();
        let (tx, rx) = std::sync::mpsc::channel::<()>();
        let t = std::thread::spawn(move || {
            rx.recv().unwrap();
            g.finish(true);
        });
        assert!(jobs.status(JobKind::AofRewrite).in_progress);
        tx.send(()).unwrap();
        jobs.wait_idle(JobKind::AofRewrite);
        assert_eq!(
            jobs.status(JobKind::AofRewrite),
            JobStatus {
                in_progress: false,
                last_ok: true
            }
        );
        t.join().unwrap();
    }
}
