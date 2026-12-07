//! Opt-in per-batch diagnostic telemetry for `#117` (residual cost of AOF
//! eviction logging).
//!
//! When the `diag-batch-telemetry` Cargo feature is disabled (the default),
//! every function in this module compiles to an empty `#[inline(always)]`
//! no-op with zero runtime state, zero hot-path overhead, and no telemetry
//! symbols emitted into the release binary.
//!
//! When `diag-batch-telemetry` is enabled, each worker thread accumulates
//! `BatchRecord` entries in a pre-reserved thread-local buffer (zero locks and
//! zero I/O on the hot path), counts any cap overflow in `DROPPED_RECORDS`
//! (failing loud in the analyzer if non-zero), and flushes them into a
//! process-wide collector when the worker exits. At clean server shutdown
//! (after worker threads join and no epoch pin is held, `AGENTS.md` §2.5),
//! [`dump_to_env_path`] writes the collected records plus a trailing `_meta`
//! summary line as NDJSON to `EXPANSE_BATCH_TELEMETRY_PATH` (if set).

/// Per-batch timing and eviction/lock telemetry record.
#[cfg(feature = "diag-batch-telemetry")]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BatchRecord {
    /// I/O worker thread index (`0..num_workers`).
    pub worker_id: usize,
    /// Monotonic connection identifier.
    pub conn_id: u64,
    /// Batch start timestamp in nanoseconds since process telemetry epoch.
    pub start_ns: u64,
    /// Batch end timestamp in nanoseconds since process telemetry epoch.
    pub end_ns: u64,
    /// Number of commands processed in this batch.
    pub cmds: u32,
    /// Number of `dispatch_with_eviction_slow_path` invocations in this batch.
    pub slow_path_hits: u32,
    /// Cumulative wait time acquiring `StripedTxGate::read` in nanoseconds.
    pub tx_gate_read_wait_ns: u64,
    /// Cumulative wait time acquiring `StripedTxGate::write` in nanoseconds.
    pub tx_gate_write_wait_ns: u64,
    /// Cumulative wait time acquiring `aof_key_gate` stripe mutexes in nanoseconds.
    pub aof_key_gate_wait_ns: u64,
    /// Cumulative wait time acquiring `buf_mutex` (`ServerState::aof`) in nanoseconds.
    pub buf_mutex_wait_ns: u64,
    /// Cumulative wait time blocked in `aof_cond.wait` in nanoseconds.
    pub aof_cond_wait_ns: u64,
    /// Cumulative wait time acquiring `io_mutex` (`ServerState::aof_io`) in nanoseconds.
    pub io_mutex_wait_ns: u64,
    /// Number of dropped/skipped `AofSeqTicket` slots in this batch.
    pub skipped_aof_tickets: u32,
    /// Number of `evict_concurrent_step` victim deletions in this batch.
    pub evict_concurrent_steps: u32,
}

#[cfg(feature = "diag-batch-telemetry")]
mod imp {
    use super::BatchRecord;
    use std::cell::RefCell;
    use std::fs::File;
    use std::io::{BufWriter, Write};
    use std::path::Path;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::sync::{Mutex, OnceLock};
    use std::time::{Instant, SystemTime, UNIX_EPOCH};

    const DEFAULT_PER_THREAD_CAP: usize = 1_000_000;
    const INITIAL_PER_THREAD_RESERVE: usize = 65_536;

    static PROCESS_EPOCH: OnceLock<(Instant, u64)> = OnceLock::new();
    static COLLECTED: OnceLock<Mutex<Vec<BatchRecord>>> = OnceLock::new();
    static DROPPED_RECORDS: AtomicU64 = AtomicU64::new(0);

    thread_local! {
        static TLS_ACTIVE: RefCell<Option<BatchRecord>> = const { RefCell::new(None) };
        static TLS_RECORDS: RefCell<Vec<BatchRecord>> = const { RefCell::new(Vec::new()) };
    }

    /// Monotonic wait timer active only under `diag-batch-telemetry`.
    pub struct WaitTimer(Instant);

    impl WaitTimer {
        /// Starts a monotonic wait timer.
        #[inline]
        #[must_use]
        pub fn start() -> Self {
            Self(Instant::now())
        }

        /// Returns elapsed nanoseconds since [`Self::start`].
        #[inline]
        #[must_use]
        pub fn elapsed_ns(self) -> u64 {
            u64::try_from(self.0.elapsed().as_nanos()).unwrap_or(u64::MAX)
        }
    }

    #[inline]
    fn process_epoch() -> &'static (Instant, u64) {
        PROCESS_EPOCH.get_or_init(|| {
            let now = Instant::now();
            let unix_ns = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_or(0, |d| u64::try_from(d.as_nanos()).unwrap_or(u64::MAX));
            (now, unix_ns)
        })
    }

    #[inline]
    fn now_ns() -> u64 {
        let (epoch, _) = *process_epoch();
        u64::try_from(epoch.elapsed().as_nanos()).unwrap_or(u64::MAX)
    }

    #[inline]
    fn collector() -> &'static Mutex<Vec<BatchRecord>> {
        COLLECTED.get_or_init(|| Mutex::new(Vec::new()))
    }

    /// Starts recording a batch on the current thread.
    #[inline]
    pub fn begin_batch(worker_id: usize, conn_id: u64) {
        let start_ns = now_ns();
        TLS_ACTIVE.with(|cell| {
            *cell.borrow_mut() = Some(BatchRecord {
                worker_id,
                conn_id,
                start_ns,
                end_ns: start_ns,
                ..BatchRecord::default()
            });
        });
    }

    /// Finishes the active batch on the current thread and appends it to the
    /// pre-reserved thread-local buffer, counting any overflow past
    /// `DEFAULT_PER_THREAD_CAP` in `DROPPED_RECORDS`.
    #[inline]
    pub fn end_batch(cmds: u32) {
        let end_ns = now_ns();
        let finished = TLS_ACTIVE.with(|cell| {
            cell.borrow_mut().take().map(|mut rec| {
                rec.end_ns = end_ns;
                rec.cmds = cmds;
                rec
            })
        });
        if let Some(rec) = finished {
            TLS_RECORDS.with(|cell| {
                let mut v = cell.borrow_mut();
                if v.capacity() == 0 {
                    v.reserve(INITIAL_PER_THREAD_RESERVE);
                }
                if v.len() < DEFAULT_PER_THREAD_CAP {
                    v.push(rec);
                } else {
                    DROPPED_RECORDS.fetch_add(1, Ordering::Relaxed);
                }
            });
        }
    }

    #[inline]
    fn update_active(f: impl FnOnce(&mut BatchRecord)) {
        TLS_ACTIVE.with(|cell| {
            if let Some(ref mut rec) = *cell.borrow_mut() {
                f(rec);
            }
        });
    }

    /// Increments `slow_path_hits` on the active batch.
    #[inline]
    pub fn record_slow_path_hit() {
        update_active(|r| r.slow_path_hits = r.slow_path_hits.saturating_add(1));
    }

    /// Adds `wait_ns` to `tx_gate_read_wait_ns` on the active batch.
    #[inline]
    pub fn record_tx_gate_read_wait_ns(wait_ns: u64) {
        update_active(|r| r.tx_gate_read_wait_ns = r.tx_gate_read_wait_ns.saturating_add(wait_ns));
    }

    /// Adds `wait_ns` to `tx_gate_write_wait_ns` on the active batch.
    #[inline]
    pub fn record_tx_gate_write_wait_ns(wait_ns: u64) {
        update_active(|r| {
            r.tx_gate_write_wait_ns = r.tx_gate_write_wait_ns.saturating_add(wait_ns);
        });
    }

    /// Adds `wait_ns` to `aof_key_gate_wait_ns` on the active batch.
    #[inline]
    pub fn record_aof_key_gate_wait_ns(wait_ns: u64) {
        update_active(|r| {
            r.aof_key_gate_wait_ns = r.aof_key_gate_wait_ns.saturating_add(wait_ns);
        });
    }

    /// Adds `wait_ns` to `buf_mutex_wait_ns` on the active batch.
    #[inline]
    pub fn record_buf_mutex_wait_ns(wait_ns: u64) {
        update_active(|r| r.buf_mutex_wait_ns = r.buf_mutex_wait_ns.saturating_add(wait_ns));
    }

    /// Adds `wait_ns` to `aof_cond_wait_ns` on the active batch.
    #[inline]
    pub fn record_aof_cond_wait_ns(wait_ns: u64) {
        update_active(|r| r.aof_cond_wait_ns = r.aof_cond_wait_ns.saturating_add(wait_ns));
    }

    /// Adds `wait_ns` to `io_mutex_wait_ns` on the active batch.
    #[inline]
    pub fn record_io_mutex_wait_ns(wait_ns: u64) {
        update_active(|r| r.io_mutex_wait_ns = r.io_mutex_wait_ns.saturating_add(wait_ns));
    }

    /// Increments `skipped_aof_tickets` on the active batch.
    #[inline]
    pub fn record_skipped_aof_ticket() {
        update_active(|r| r.skipped_aof_tickets = r.skipped_aof_tickets.saturating_add(1));
    }

    /// Increments `evict_concurrent_steps` on the active batch.
    #[inline]
    pub fn record_evict_concurrent_step() {
        update_active(|r| r.evict_concurrent_steps = r.evict_concurrent_steps.saturating_add(1));
    }

    /// Moves all records buffered on the current worker thread into the global
    /// shutdown collector. Called once per worker thread on shutdown.
    pub fn flush_current_thread() {
        let local = TLS_RECORDS.with(|cell| std::mem::take(&mut *cell.borrow_mut()));
        if !local.is_empty()
            && let Ok(mut guard) = collector().lock()
        {
            guard.extend(local);
        }
    }

    /// Writes all collected records plus a trailing `_meta` summary line as
    /// NDJSON to `path`.
    ///
    /// # Errors
    /// Returns an error string if creating or writing the file fails.
    pub fn dump_to_path(path: &Path) -> Result<usize, String> {
        flush_current_thread();
        let records = match collector().lock() {
            Ok(mut guard) => std::mem::take(&mut *guard),
            Err(_) => return Err("batch telemetry collector mutex poisoned".to_string()),
        };
        let dropped = DROPPED_RECORDS.swap(0, Ordering::AcqRel);
        let file = File::create(path)
            .map_err(|e| format!("failed to create telemetry file `{}`: {e}", path.display()))?;
        let mut w = BufWriter::new(file);
        for r in &records {
            writeln!(
                w,
                "{{\"worker_id\":{},\"conn_id\":{},\"start_ns\":{},\"end_ns\":{},\"duration_ns\":{},\"cmds\":{},\"slow_path_hits\":{},\"tx_gate_read_wait_ns\":{},\"tx_gate_write_wait_ns\":{},\"aof_key_gate_wait_ns\":{},\"buf_mutex_wait_ns\":{},\"aof_cond_wait_ns\":{},\"io_mutex_wait_ns\":{},\"skipped_aof_tickets\":{},\"evict_concurrent_steps\":{}}}",
                r.worker_id,
                r.conn_id,
                r.start_ns,
                r.end_ns,
                r.end_ns.saturating_sub(r.start_ns),
                r.cmds,
                r.slow_path_hits,
                r.tx_gate_read_wait_ns,
                r.tx_gate_write_wait_ns,
                r.aof_key_gate_wait_ns,
                r.buf_mutex_wait_ns,
                r.aof_cond_wait_ns,
                r.io_mutex_wait_ns,
                r.skipped_aof_tickets,
                r.evict_concurrent_steps,
            )
            .map_err(|e| format!("failed to write telemetry record: {e}"))?;
        }
        let (_, epoch_unix_ns) = *process_epoch();
        writeln!(
            w,
            "{{\"_meta\":true,\"written_records\":{},\"dropped_records\":{},\"epoch_unix_ns\":{}}}",
            records.len(),
            dropped,
            epoch_unix_ns,
        )
        .map_err(|e| format!("failed to write telemetry meta line: {e}"))?;
        w.flush()
            .map_err(|e| format!("failed to flush telemetry file `{}`: {e}", path.display()))?;
        Ok(records.len())
    }

    /// Dumps collected records to `EXPANSE_BATCH_TELEMETRY_PATH` if set.
    ///
    /// # Errors
    /// Returns an error string if the environment variable is set and writing
    /// the NDJSON dump fails.
    pub fn dump_to_env_path() -> Result<(), String> {
        let Ok(path_str) = std::env::var("EXPANSE_BATCH_TELEMETRY_PATH") else {
            return Ok(());
        };
        if path_str.is_empty() {
            return Ok(());
        }
        let _count = dump_to_path(Path::new(&path_str))?;
        Ok(())
    }

    /// Clears thread-local and global records (used by unit tests).
    #[cfg(test)]
    pub fn clear_for_test() {
        TLS_ACTIVE.with(|c| *c.borrow_mut() = None);
        TLS_RECORDS.with(|c| c.borrow_mut().clear());
        DROPPED_RECORDS.store(0, Ordering::Release);
        if let Ok(mut g) = collector().lock() {
            g.clear();
        }
    }

    /// Flushes the current thread and drains all collected records (used by unit tests).
    #[cfg(test)]
    pub fn take_records_for_test() -> Vec<BatchRecord> {
        flush_current_thread();
        match collector().lock() {
            Ok(mut g) => std::mem::take(&mut *g),
            Err(_) => Vec::new(),
        }
    }
}

#[cfg(not(feature = "diag-batch-telemetry"))]
mod imp {
    /// Zero-sized no-op timer when `diag-batch-telemetry` is disabled.
    pub struct WaitTimer;

    impl WaitTimer {
        /// Zero-cost no-op.
        #[inline(always)]
        #[must_use]
        pub const fn start() -> Self {
            Self
        }

        /// Zero-cost no-op.
        #[inline(always)]
        #[must_use]
        pub const fn elapsed_ns(self) -> u64 {
            0
        }
    }

    /// Zero-cost no-op when `diag-batch-telemetry` is disabled.
    #[inline(always)]
    pub fn begin_batch(_worker_id: usize, _conn_id: u64) {}

    /// Zero-cost no-op when `diag-batch-telemetry` is disabled.
    #[inline(always)]
    pub fn end_batch(_cmds: u32) {}

    /// Zero-cost no-op when `diag-batch-telemetry` is disabled.
    #[inline(always)]
    pub fn record_slow_path_hit() {}

    /// Zero-cost no-op when `diag-batch-telemetry` is disabled.
    #[inline(always)]
    pub fn record_tx_gate_read_wait_ns(_wait_ns: u64) {}

    /// Zero-cost no-op when `diag-batch-telemetry` is disabled.
    #[inline(always)]
    pub fn record_tx_gate_write_wait_ns(_wait_ns: u64) {}

    /// Zero-cost no-op when `diag-batch-telemetry` is disabled.
    #[inline(always)]
    pub fn record_aof_key_gate_wait_ns(_wait_ns: u64) {}

    /// Zero-cost no-op when `diag-batch-telemetry` is disabled.
    #[inline(always)]
    pub fn record_buf_mutex_wait_ns(_wait_ns: u64) {}

    /// Zero-cost no-op when `diag-batch-telemetry` is disabled.
    #[inline(always)]
    pub fn record_aof_cond_wait_ns(_wait_ns: u64) {}

    /// Zero-cost no-op when `diag-batch-telemetry` is disabled.
    #[inline(always)]
    pub fn record_io_mutex_wait_ns(_wait_ns: u64) {}

    /// Zero-cost no-op when `diag-batch-telemetry` is disabled.
    #[inline(always)]
    pub fn record_skipped_aof_ticket() {}

    /// Zero-cost no-op when `diag-batch-telemetry` is disabled.
    #[inline(always)]
    pub fn record_evict_concurrent_step() {}

    /// Zero-cost no-op when `diag-batch-telemetry` is disabled.
    #[inline(always)]
    pub fn flush_current_thread() {}

    /// Zero-cost no-op when `diag-batch-telemetry` is disabled.
    ///
    /// # Errors
    /// Never returns an error when the feature is disabled.
    #[inline(always)]
    pub fn dump_to_env_path() -> Result<(), String> {
        Ok(())
    }
}

pub use imp::*;
