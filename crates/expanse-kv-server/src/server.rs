//! Async `tokio` TCP listener, pipelined connection handler, background active
//! TTL expiry loop, and optional HTTP `/metrics` endpoint (`docs/PRD.md` §7 Phase 3).

use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use expanse_kv_core::resp::{
    CommandStatus, ParseLimits, encode_bulk_string, encode_null, encode_null_bulk,
    encode_simple_error, encode_simple_string, parse_command_into,
};
use expanse_kv_engine::SetOptions;
use rustls::ServerConfig as RustlsServerConfig;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, watch};
use tokio::task::LocalSet;
use tokio_rustls::TlsAcceptor;

use crate::batch_telemetry;
use crate::config::ServerConfig;
use crate::router::{ConnState, ServerState};
use crate::tls::{ClientAuthPolicy, client_cert_verifier};

/// Bound and initialized `expanse-kv` server ready to accept connections.
pub struct RunningServer {
    listener: TcpListener,
    local_addr: SocketAddr,
    tls_acceptor: Option<TlsAcceptor>,
    metrics_listener: Option<TcpListener>,
    metrics_addr: Option<SocketAddr>,
    state: Arc<ServerState>,
    active_expire_interval_ms: u64,
}

fn load_tls_acceptor(
    cert_path: &Path,
    key_path: &Path,
    client_auth: &ClientAuthPolicy,
) -> Result<TlsAcceptor, String> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
        .map_err(|e| format!("failed to open TLS cert `{}`: {e}", cert_path.display()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("failed to parse TLS cert `{}`: {e}", cert_path.display()))?;
    if certs.is_empty() {
        return Err(format!(
            "no PEM certificates found in `{}`",
            cert_path.display()
        ));
    }
    let key = PrivateKeyDer::from_pem_file(key_path)
        .map_err(|e| format!("failed to load TLS key `{}`: {e}", key_path.display()))?;
    let provider = Arc::new(crate::tls::crypto_provider());
    let client_verifier = client_cert_verifier(client_auth, Arc::clone(&provider))?;
    let tls_cfg = RustlsServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| format!("TLS protocol config error: {e}"))?
        .with_client_cert_verifier(client_verifier)
        .with_single_cert(certs, key)
        .map_err(|e| format!("invalid TLS cert/key pair: {e}"))?;
    Ok(TlsAcceptor::from(Arc::new(tls_cfg)))
}

impl RunningServer {
    /// Binds TCP listener(s) and initializes storage/AOF state from `config`.
    ///
    /// # Errors
    /// Returns an error string if AOF replay or TCP binding fails.
    pub async fn bind(config: &ServerConfig) -> Result<Self, String> {
        let tls_acceptor = match (&config.tls_cert, &config.tls_key) {
            (Some(cert), Some(key)) => Some(load_tls_acceptor(cert, key, &config.tls_client_auth)?),
            (None, None) => {
                if config.tls_client_auth != ClientAuthPolicy::Disabled {
                    return Err("tls_client_auth requires tls_cert and tls_key".to_string());
                }
                None
            }
            _ => {
                return Err("both tls_cert and tls_key must be configured together".to_string());
            }
        };
        let state = Arc::new(ServerState::from_config(config)?);
        state.install_shared_handle();
        let addr_str = format!("{}:{}", config.bind, config.port);
        let listener = TcpListener::bind(&addr_str)
            .await
            .map_err(|e| format!("failed to bind `{addr_str}`: {e}"))?;
        let local_addr = listener
            .local_addr()
            .map_err(|e| format!("failed to query local_addr: {e}"))?;

        let (metrics_listener, metrics_addr) = match config.metrics_port {
            Some(mp) => {
                let m_addr_str = format!("{}:{mp}", config.bind);
                let ml = TcpListener::bind(&m_addr_str)
                    .await
                    .map_err(|e| format!("failed to bind metrics `{m_addr_str}`: {e}"))?;
                let ma = ml
                    .local_addr()
                    .map_err(|e| format!("failed to query metrics local_addr: {e}"))?;
                (Some(ml), Some(ma))
            }
            None => (None, None),
        };

        Ok(Self {
            listener,
            local_addr,
            tls_acceptor,
            metrics_listener,
            metrics_addr,
            state,
            active_expire_interval_ms: config.active_expire_interval_ms,
        })
    }

    /// Returns the bound RESP TCP socket address.
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Returns the bound HTTP `/metrics` socket address, if enabled.
    #[must_use]
    pub const fn metrics_addr(&self) -> Option<SocketAddr> {
        self.metrics_addr
    }

    /// Returns a shared handle to [`ServerState`].
    #[must_use]
    pub fn state(&self) -> Arc<ServerState> {
        Arc::clone(&self.state)
    }

    /// Runs the accept loop, active TTL expiry background task, and optional
    /// `/metrics` HTTP server until `shutdown_rx` signals `true`.
    ///
    /// On shutdown, waits for any running `BGSAVE` / `BGREWRITEAOF` job, then
    /// flushes and fsyncs the AOF file if enabled.
    ///
    /// # Errors
    /// Returns an error string if flushing persistence on shutdown fails.
    pub async fn serve(self, mut shutdown_rx: watch::Receiver<bool>) -> Result<(), String> {
        // Spawn active TTL expiry background task.
        let expire_state = Arc::clone(&self.state);
        let interval_ms = self.active_expire_interval_ms.max(10);
        let expire_handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_millis(interval_ms));
            loop {
                ticker.tick().await;
                let _evicted = expire_state.engine.active_expire_cycle(20);
            }
        });

        // Spawn 1-second background AOF tick: flushes and calls sync_data()
        // under FsyncPolicy::EverySec, and issues a write(2)-only page-cache
        // flush under FsyncPolicy::No so idle servers do not leave buffered
        // writes stranded indefinitely in user space before SIGKILL.
        let aof_sync_state = Arc::clone(&self.state);
        let aof_sync_handle = tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(1));
            loop {
                ticker.tick().await;
                aof_sync_state.sync_aof_if_dirty();
            }
        });

        // Spawn optional HTTP /metrics listener.
        let metrics_handle = self.metrics_listener.map(|ml| {
            let m_state = Arc::clone(&self.state);
            tokio::spawn(async move {
                while let Ok((stream, _)) = ml.accept().await {
                    let st = Arc::clone(&m_state);
                    tokio::spawn(async move {
                        handle_metrics_conn(stream, st).await;
                    });
                }
            })
        });

        // Spawn thread-per-core single-threaded tokio LocalSet I/O workers so
        // connections stay pinned to one worker thread with zero work-stealing
        // task migration while sharing the single unified `ServerState`.
        let num_workers = std::thread::available_parallelism()
            .map(std::num::NonZeroUsize::get)
            .unwrap_or(4)
            .clamp(1, 32);
        let mut worker_txs: Vec<mpsc::UnboundedSender<(std::net::TcpStream, u64)>> =
            Vec::with_capacity(num_workers);
        let mut worker_threads = Vec::with_capacity(num_workers);

        for worker_idx in 0..num_workers {
            let (tx, mut rx) = mpsc::unbounded_channel::<(std::net::TcpStream, u64)>();
            worker_txs.push(tx);
            let w_state = Arc::clone(&self.state);
            let w_tls = self.tls_acceptor.clone();
            let handle = std::thread::spawn(move || {
                let rt = match tokio::runtime::Builder::new_current_thread()
                    .enable_io()
                    .enable_time()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(_) => return,
                };
                let local = LocalSet::new();
                rt.block_on(local.run_until(async move {
                    while let Some((std_stream, conn_id)) = rx.recv().await {
                        let Ok(stream) = TcpStream::from_std(std_stream) else {
                            w_state
                                .metrics
                                .connections_active
                                .fetch_sub(1, Ordering::Relaxed);
                            continue;
                        };
                        let st = Arc::clone(&w_state);
                        let acceptor = w_tls.clone();
                        tokio::task::spawn_local(async move {
                            match acceptor {
                                Some(tls) => match tls.accept(stream).await {
                                    Ok(tls_stream) => {
                                        handle_resp_conn(tls_stream, st, conn_id, worker_idx).await;
                                    }
                                    Err(_) => {
                                        st.metrics
                                            .connections_active
                                            .fetch_sub(1, Ordering::Relaxed);
                                    }
                                },
                                None => handle_tcp_conn(stream, st, conn_id, worker_idx).await,
                            }
                        });
                    }
                }));
                batch_telemetry::flush_current_thread();
            });
            worker_threads.push(handle);
        }

        // Spawn main RESP TCP accept loop dispatching round-robin to workers.
        let listener = self.listener;
        let accept_state = Arc::clone(&self.state);
        let accept_handle = tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, _peer)) => {
                        if stream.set_nodelay(true).is_err() {
                            continue;
                        }
                        let Ok(std_stream) = stream.into_std() else {
                            continue;
                        };
                        let conn_id = accept_state
                            .metrics
                            .connections_total
                            .fetch_add(1, Ordering::Relaxed)
                            + 1;
                        accept_state
                            .metrics
                            .connections_active
                            .fetch_add(1, Ordering::Relaxed);
                        let idx = (conn_id as usize) % worker_txs.len();
                        if worker_txs[idx].send((std_stream, conn_id)).is_err() {
                            accept_state
                                .metrics
                                .connections_active
                                .fetch_sub(1, Ordering::Relaxed);
                        }
                    }
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                }
            }
        });

        // Wait for shutdown signal.
        while !*shutdown_rx.borrow() {
            if shutdown_rx.changed().await.is_err() {
                break;
            }
        }

        accept_handle.abort();
        drop(accept_handle.await);
        expire_handle.abort();
        aof_sync_handle.abort();
        if let Some(mh) = metrics_handle {
            mh.abort();
        }
        for h in worker_threads {
            drop(h.join());
        }
        // Let a running BGSAVE / BGREWRITEAOF finish before the final flush.
        self.state.wait_for_persist_jobs();
        self.state.flush_aof()?;
        batch_telemetry::dump_to_env_path()?;
        Ok(())
    }
}

/// Maximum unread query buffer permitted before a client authenticates.
const MAX_PRE_AUTH_QUERY_BYTES: usize = 64 * 1024;
/// Maximum unread query buffer permitted for an authenticated connection.
const MAX_AUTH_QUERY_BYTES: usize = 16 * 1024 * 1024;
/// Flush reply buffer whenever it reaches 1 MiB to keep memory bounded.
const REPLY_FLUSH_THRESHOLD_BYTES: usize = 1024 * 1024;
/// Upper bound on TLS `flush` + `close_notify` shutdown so a stalled or dead
/// peer cannot pin a worker task on close.
const TLS_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(2);
/// Cap buffered AOF write replies per pipeline batch so per-connection
/// `pending_aof_replies` metadata stays bounded (`<= 24 KiB`) even on huge
/// pipelined `SET` bursts whose replies are tiny (`+OK\r\n`).
const AOF_BATCH_FLUSH_MAX_PENDING: usize = 1024;

/// Quick O(1) lower-bound check on the byte length of the leading RESP frame
/// so large incomplete bulk strings arriving in small TCP chunks avoid
/// quadratic re-parsing.
#[inline]
fn frame_definitely_incomplete(input: &[u8]) -> bool {
    if input.len() < 4 || input[0] != b'*' {
        return false;
    }
    let Some(crlf1) = input.iter().take(24).position(|&b| b == b'\n') else {
        return false;
    };
    let pos = crlf1 + 1;
    if pos + 4 > input.len() || input[pos] != b'$' {
        return false;
    }
    let Some(rel_nl) = input[pos..].iter().take(24).position(|&b| b == b'\n') else {
        return false;
    };
    let mut bulk_len = 0usize;
    let digits = &input[pos + 1..pos + rel_nl];
    let digits = digits.strip_suffix(b"\r").unwrap_or(digits);
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return false;
    }
    for &b in digits {
        bulk_len = bulk_len
            .saturating_mul(10)
            .saturating_add(usize::from(b - b'0'));
    }
    let min_needed = pos + rel_nl + 1 + bulk_len + 2;
    input.len() < min_needed
}

#[inline]
fn process_accum_batch(
    accum: &mut Vec<u8>,
    write_buf: &mut Vec<u8>,
    state: &ServerState,
    conn: &mut ConnState,
    reader: &mut expanse_kv_engine::EngineReader<'_>,
    limits: ParseLimits,
    local_cmds: &mut u64,
) -> bool {
    write_buf.clear();
    conn.pending_aof_replies.clear();
    let mut offset = 0usize;
    let mut protocol_error = false;
    {
        // Lazily allocated: stays zero-alloc on the fast GET/SET paths.
        let mut args: Vec<&[u8]> = Vec::new();
        while offset < accum.len() {
            if write_buf.len() >= REPLY_FLUSH_THRESHOLD_BYTES
                || conn.pending_aof_replies.len() >= AOF_BATCH_FLUSH_MAX_PENDING
            {
                break;
            }
            if conn.authenticated && !conn.in_multi {
                let mut fast_ops = 0usize;
                let mut fast_rg = None;
                while offset < accum.len()
                    && write_buf.len() < REPLY_FLUSH_THRESHOLD_BYTES
                    && conn.pending_aof_replies.len() < AOF_BATCH_FLUSH_MAX_PENDING
                    && fast_ops < 32
                {
                    let fast_slice = &accum[offset..];
                    if let Some((key, consumed)) = try_parse_fast_get(fast_slice) {
                        if fast_rg.is_none() {
                            fast_rg = Some(state.tx_gate.read(conn.worker_stripe));
                        }
                        let reply_start = write_buf.len();
                        match state.engine.get_resp_with_reader(
                            reader,
                            key,
                            write_buf,
                            encode_bulk_string,
                        ) {
                            Ok(true) => {}
                            Ok(false) => {
                                if conn.resp3 {
                                    encode_null(write_buf);
                                } else {
                                    encode_null_bulk(write_buf);
                                }
                            }
                            Err(e) => {
                                state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                                let msg = e.to_string();
                                encode_simple_error(msg.as_bytes(), write_buf);
                            }
                        }
                        state.record_key_read_aof_dep(conn, key, reply_start, write_buf.len());
                        *local_cmds += 1;
                        offset += consumed;
                        fast_ops += 1;
                        if state.tx_gate.writer_waiting() {
                            break;
                        }
                        continue;
                    }
                    if state.aof.is_none()
                        && let Some((key, val, consumed)) = try_parse_fast_set(fast_slice)
                    {
                        if fast_rg.is_none() {
                            fast_rg = Some(state.tx_gate.read(conn.worker_stripe));
                        }
                        match state
                            .engine
                            .set_with_reader(reader, key, val, SetOptions::default())
                        {
                            Ok((true, _)) => encode_simple_string(b"OK", write_buf),
                            Ok((false, _)) => {
                                if conn.resp3 {
                                    encode_null(write_buf);
                                } else {
                                    encode_null_bulk(write_buf);
                                }
                            }
                            Err(e) => {
                                state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                                let msg = e.to_string();
                                encode_simple_error(msg.as_bytes(), write_buf);
                            }
                        }
                        *local_cmds += 1;
                        offset += consumed;
                        fast_ops += 1;
                        if state.tx_gate.writer_waiting() {
                            break;
                        }
                        continue;
                    }
                    break;
                }
                drop(fast_rg);
                if offset >= accum.len() || write_buf.len() >= REPLY_FLUSH_THRESHOLD_BYTES {
                    break;
                }
                if fast_ops > 0 {
                    continue;
                }
            }
            let slice = &accum[offset..];

            if frame_definitely_incomplete(slice) {
                break;
            }

            match parse_command_into(slice, &mut args, limits) {
                Ok(CommandStatus::Complete { consumed }) => {
                    state.handle_command(&args, conn, reader, write_buf);
                    *local_cmds += 1;
                    offset += consumed;
                    if conn.should_close {
                        break;
                    }
                }
                Ok(CommandStatus::Incomplete) => break,
                Err(e) => {
                    state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
                    let msg = format!("ERR Protocol error: {e}");
                    encode_simple_error(msg.as_bytes(), write_buf);
                    protocol_error = true;
                    break;
                }
            }
        }
    }

    // Flush all buffered AOF writes for this batch to the OS page cache
    // (`write(2)`) once before any reply byte in `write_buf` leaves the
    // process. Covers normal batch end, 1 MiB mid-batch flush, 1024-pending
    // cap, MULTI/EXEC, QUIT, command errors, and protocol errors across both
    // TCP (`handle_tcp_conn`) and TLS (`handle_resp_conn`).
    state.finalize_batch_aof(conn, write_buf);

    if offset == accum.len() {
        accum.clear();
    } else if offset > 0 {
        accum.drain(..offset);
    }
    protocol_error
}

async fn handle_tcp_conn(
    mut stream: TcpStream,
    state: Arc<ServerState>,
    conn_id: u64,
    worker_idx: usize,
) {
    let limits = ParseLimits::default();
    let mut conn = ConnState::new(state.requirepass.is_none());
    conn.id = conn_id;
    conn.worker_stripe = worker_idx;

    let mut accum: Vec<u8> = Vec::with_capacity(64 * 1024);
    let mut write_buf: Vec<u8> = Vec::with_capacity(64 * 1024);
    let mut reader = state.engine.reader();
    let mut local_cmds = 0u64;
    let mut local_read_bytes = 0u64;
    let mut local_write_bytes = 0u64;

    loop {
        let max_query = if conn.authenticated {
            MAX_AUTH_QUERY_BYTES
        } else {
            MAX_PRE_AUTH_QUERY_BYTES
        };
        if accum.len() > max_query {
            state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
            let _write_res = stream
                .write_all(b"-ERR max query buffer exceeded\r\n")
                .await;
            break;
        }
        if accum.capacity() - accum.len() < 4096 {
            accum.reserve(64 * 1024);
        }
        let n = match stream.read_buf(&mut accum).await {
            Ok(0) | Err(_) => break,
            Ok(n) => n,
        };
        local_read_bytes += n as u64;
        if accum.len() > max_query {
            state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
            let _write_res = stream
                .write_all(b"-ERR max query buffer exceeded\r\n")
                .await;
            break;
        }

        let mut protocol_error;
        let mut io_error = false;
        loop {
            let before_len = accum.len();
            let cmds_before = local_cmds;
            batch_telemetry::begin_batch(worker_idx, conn_id);
            protocol_error = process_accum_batch(
                &mut accum,
                &mut write_buf,
                &state,
                &mut conn,
                &mut reader,
                limits,
                &mut local_cmds,
            );
            let batch_cmds = u32::try_from(local_cmds - cmds_before).unwrap_or(u32::MAX);
            batch_telemetry::end_batch(batch_cmds);

            if !write_buf.is_empty() {
                match stream.try_write(&write_buf) {
                    Ok(written) if written == write_buf.len() => {}
                    Ok(written) => {
                        if stream.write_all(&write_buf[written..]).await.is_err() {
                            io_error = true;
                            break;
                        }
                    }
                    Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        if stream.write_all(&write_buf).await.is_err() {
                            io_error = true;
                            break;
                        }
                    }
                    Err(_) => {
                        io_error = true;
                        break;
                    }
                }
                local_write_bytes += write_buf.len() as u64;
            }
            if protocol_error || conn.should_close || accum.is_empty() || accum.len() == before_len
            {
                break;
            }
        }
        if io_error {
            break;
        }

        if local_cmds >= 1024 {
            state
                .metrics
                .commands_total
                .fetch_add(local_cmds, Ordering::Relaxed);
            state
                .metrics
                .read_bytes_total
                .fetch_add(local_read_bytes, Ordering::Relaxed);
            state
                .metrics
                .write_bytes_total
                .fetch_add(local_write_bytes, Ordering::Relaxed);
            local_cmds = 0;
            local_read_bytes = 0;
            local_write_bytes = 0;
        }

        if protocol_error || conn.should_close {
            break;
        }
    }

    if local_cmds > 0 {
        state
            .metrics
            .commands_total
            .fetch_add(local_cmds, Ordering::Relaxed);
    }
    if local_read_bytes > 0 {
        state
            .metrics
            .read_bytes_total
            .fetch_add(local_read_bytes, Ordering::Relaxed);
    }
    if local_write_bytes > 0 {
        state
            .metrics
            .write_bytes_total
            .fetch_add(local_write_bytes, Ordering::Relaxed);
    }
    state
        .metrics
        .connections_active
        .fetch_sub(1, Ordering::Relaxed);
}

async fn handle_resp_conn<S>(
    mut stream: S,
    state: Arc<ServerState>,
    conn_id: u64,
    worker_idx: usize,
) where
    S: AsyncRead + AsyncWrite + Unpin,
{
    let limits = ParseLimits::default();
    let mut conn = ConnState::new(state.requirepass.is_none());
    conn.id = conn_id;
    conn.worker_stripe = worker_idx;

    let mut accum: Vec<u8> = Vec::with_capacity(64 * 1024);
    let mut write_buf: Vec<u8> = Vec::with_capacity(64 * 1024);
    let mut reader = state.engine.reader();
    let mut local_cmds = 0u64;
    let mut local_read_bytes = 0u64;
    let mut local_write_bytes = 0u64;

    let mut conn_io_error = false;
    loop {
        let max_query = if conn.authenticated {
            MAX_AUTH_QUERY_BYTES
        } else {
            MAX_PRE_AUTH_QUERY_BYTES
        };
        if accum.len() > max_query {
            state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
            if stream
                .write_all(b"-ERR max query buffer exceeded\r\n")
                .await
                .is_ok()
            {
                let _flush_res = stream.flush().await;
            }
            break;
        }
        if accum.capacity() - accum.len() < 4096 {
            accum.reserve(64 * 1024);
        }
        let n = match stream.read_buf(&mut accum).await {
            Ok(0) => break,
            Err(_) => {
                conn_io_error = true;
                break;
            }
            Ok(n) => n,
        };
        local_read_bytes += n as u64;
        if accum.len() > max_query {
            state.metrics.errors_total.fetch_add(1, Ordering::Relaxed);
            if stream
                .write_all(b"-ERR max query buffer exceeded\r\n")
                .await
                .is_ok()
            {
                let _flush_res = stream.flush().await;
            }
            break;
        }

        let mut protocol_error;
        let mut io_error = false;
        loop {
            let before_len = accum.len();
            let cmds_before = local_cmds;
            batch_telemetry::begin_batch(worker_idx, conn_id);
            protocol_error = process_accum_batch(
                &mut accum,
                &mut write_buf,
                &state,
                &mut conn,
                &mut reader,
                limits,
                &mut local_cmds,
            );
            let batch_cmds = u32::try_from(local_cmds - cmds_before).unwrap_or(u32::MAX);
            batch_telemetry::end_batch(batch_cmds);

            if !write_buf.is_empty() {
                if stream.write_all(&write_buf).await.is_err() || stream.flush().await.is_err() {
                    io_error = true;
                    break;
                }
                local_write_bytes += write_buf.len() as u64;
            }
            if protocol_error || conn.should_close || accum.is_empty() || accum.len() == before_len
            {
                break;
            }
        }
        if io_error {
            conn_io_error = true;
            break;
        }

        if local_cmds >= 1024 {
            state
                .metrics
                .commands_total
                .fetch_add(local_cmds, Ordering::Relaxed);
            state
                .metrics
                .read_bytes_total
                .fetch_add(local_read_bytes, Ordering::Relaxed);
            state
                .metrics
                .write_bytes_total
                .fetch_add(local_write_bytes, Ordering::Relaxed);
            local_cmds = 0;
            local_read_bytes = 0;
            local_write_bytes = 0;
        }

        if protocol_error || conn.should_close {
            break;
        }
    }

    if !conn_io_error {
        let _shutdown_res = tokio::time::timeout(TLS_SHUTDOWN_TIMEOUT, async {
            stream.flush().await?;
            stream.shutdown().await
        })
        .await;
    }

    if local_cmds > 0 {
        state
            .metrics
            .commands_total
            .fetch_add(local_cmds, Ordering::Relaxed);
    }
    if local_read_bytes > 0 {
        state
            .metrics
            .read_bytes_total
            .fetch_add(local_read_bytes, Ordering::Relaxed);
    }
    if local_write_bytes > 0 {
        state
            .metrics
            .write_bytes_total
            .fetch_add(local_write_bytes, Ordering::Relaxed);
    }

    state
        .metrics
        .connections_active
        .fetch_sub(1, Ordering::Relaxed);
}

/// Parses a `$<1..3 digits>\r\n<bytes>\r\n` bulk string at `input[pos..]`,
/// returning `(slice, next_pos)`.
#[inline]
fn parse_fast_bulk(input: &[u8], pos: usize) -> Option<(&[u8], usize)> {
    if pos + 4 > input.len() || input[pos] != b'$' {
        return None;
    }
    let b0 = input[pos + 1];
    if !b0.is_ascii_digit() {
        return None;
    }
    let d0 = usize::from(b0 - b'0');
    let (len, start) = if input[pos + 2] == b'\r' && input[pos + 3] == b'\n' {
        (d0, pos + 4)
    } else if pos + 5 <= input.len()
        && input[pos + 2].is_ascii_digit()
        && input[pos + 3] == b'\r'
        && input[pos + 4] == b'\n'
    {
        (d0 * 10 + usize::from(input[pos + 2] - b'0'), pos + 5)
    } else if pos + 6 <= input.len()
        && input[pos + 2].is_ascii_digit()
        && input[pos + 3].is_ascii_digit()
        && input[pos + 4] == b'\r'
        && input[pos + 5] == b'\n'
    {
        (
            d0 * 100 + usize::from(input[pos + 2] - b'0') * 10 + usize::from(input[pos + 3] - b'0'),
            pos + 6,
        )
    } else {
        return None;
    };
    let end = start + len;
    let next = end + 2;
    if next > input.len() || input[end] != b'\r' || input[end + 1] != b'\n' {
        return None;
    }
    Some((&input[start..end], next))
}

/// Zero-allocation fast-path matcher for `*2\r\n$3\r\nGET\r\n$<len>\r\n<key>\r\n`.
#[inline]
fn try_parse_fast_get(input: &[u8]) -> Option<(&[u8], usize)> {
    if input.len() < 18 || &input[..13] != b"*2\r\n$3\r\nGET\r\n" {
        return None;
    }
    parse_fast_bulk(input, 13)
}

/// Zero-allocation fast-path matcher for `*3\r\n$3\r\nSET\r\n$<klen>\r\n<key>\r\n$<vlen>\r\n<val>\r\n`.
#[inline]
fn try_parse_fast_set(input: &[u8]) -> Option<(&[u8], &[u8], usize)> {
    if input.len() < 22 || &input[..13] != b"*3\r\n$3\r\nSET\r\n" {
        return None;
    }
    let (key, next) = parse_fast_bulk(input, 13)?;
    let (val, total) = parse_fast_bulk(input, next)?;
    Some((key, val, total))
}

async fn handle_metrics_conn(mut stream: TcpStream, state: Arc<ServerState>) {
    let mut req = [0u8; 1024];
    if stream.read(&mut req).await.is_err() {
        return;
    }
    let body = state.metrics.render_prometheus(&state.engine);
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: text/plain; version=0.0.4\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    let _write_res = stream.write_all(response.as_bytes()).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::VecDeque;
    use std::pin::Pin;
    use std::sync::Mutex;
    use std::task::{Context, Poll, Waker};

    /// In-memory `AsyncRead + AsyncWrite` stream modelling a user-space
    /// buffered TLS layer (`tokio-rustls`): `poll_write` only stages bytes in
    /// `staged`, and those bytes become visible to the client ONLY when
    /// `poll_flush` runs. `poll_shutdown` records `shutdown_called`.
    struct SharedPipe {
        c2s: VecDeque<u8>,
        c2s_eof: bool,
        c2s_waker: Option<Waker>,
        staged: Vec<u8>,
        flushed: VecDeque<u8>,
        flushed_waker: Option<Waker>,
        shutdown_called: bool,
    }

    struct BufferedServerStream(Arc<Mutex<SharedPipe>>);

    impl AsyncRead for BufferedServerStream {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut tokio::io::ReadBuf<'_>,
        ) -> Poll<std::io::Result<()>> {
            let mut pipe = self.0.lock().unwrap();
            if !pipe.c2s.is_empty() {
                let n = pipe.c2s.len().min(buf.remaining());
                for _ in 0..n {
                    if let Some(b) = pipe.c2s.pop_front() {
                        buf.put_slice(&[b]);
                    }
                }
                return Poll::Ready(Ok(()));
            }
            if pipe.c2s_eof {
                return Poll::Ready(Ok(()));
            }
            pipe.c2s_waker = Some(cx.waker().clone());
            Poll::Pending
        }
    }

    impl AsyncWrite for BufferedServerStream {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<std::io::Result<usize>> {
            let mut pipe = self.0.lock().unwrap();
            pipe.staged.extend_from_slice(buf);
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            let mut pipe = self.0.lock().unwrap();
            if !pipe.staged.is_empty() {
                let drained: Vec<u8> = std::mem::take(&mut pipe.staged);
                pipe.flushed.extend(drained);
                if let Some(w) = pipe.flushed_waker.take() {
                    w.wake();
                }
            }
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
            let mut pipe = self.0.lock().unwrap();
            pipe.shutdown_called = true;
            if let Some(w) = pipe.flushed_waker.take() {
                w.wake();
            }
            Poll::Ready(Ok(()))
        }
    }

    fn new_pipe() -> (Arc<Mutex<SharedPipe>>, BufferedServerStream) {
        let shared = Arc::new(Mutex::new(SharedPipe {
            c2s: VecDeque::new(),
            c2s_eof: false,
            c2s_waker: None,
            staged: Vec::new(),
            flushed: VecDeque::new(),
            flushed_waker: None,
            shutdown_called: false,
        }));
        (Arc::clone(&shared), BufferedServerStream(shared))
    }

    fn client_send(pipe: &Arc<Mutex<SharedPipe>>, data: &[u8]) {
        let mut p = pipe.lock().unwrap();
        p.c2s.extend(data);
        if let Some(w) = p.c2s_waker.take() {
            w.wake();
        }
    }

    async fn client_read_exact(pipe: &Arc<Mutex<SharedPipe>>, want: usize) -> Vec<u8> {
        tokio::time::timeout(
            Duration::from_secs(2),
            std::future::poll_fn(|cx| {
                let mut p = pipe.lock().unwrap();
                if p.flushed.len() >= want {
                    let out: Vec<u8> = p.flushed.drain(..want).collect();
                    return Poll::Ready(out);
                }
                p.flushed_waker = Some(cx.waker().clone());
                Poll::Pending
            }),
        )
        .await
        .expect("timed out waiting for flushed bytes (missing stream.flush())")
    }

    #[test]
    fn handle_resp_conn_flushes_every_reply_max_query_error_and_pre_close_deterministically() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_io()
            .enable_time()
            .build()
            .unwrap();
        let local = LocalSet::new();
        rt.block_on(local.run_until(async {
            // 1. Normal reply + pre-close QUIT reply + TLS shutdown (close_notify).
            let state = Arc::new(ServerState::from_config(&ServerConfig::default()).unwrap());
            let (pipe, server_stream) = new_pipe();
            let srv =
                tokio::task::spawn_local(handle_resp_conn(server_stream, Arc::clone(&state), 1, 0));

            // Send PING and require +PONG\r\n to become readable with NO further input.
            client_send(&pipe, b"*1\r\n$4\r\nPING\r\n");
            let pong = client_read_exact(&pipe, 7).await;
            assert_eq!(pong, b"+PONG\r\n");

            // Send SET + QUIT: both replies must flush and shutdown() must be called.
            client_send(
                &pipe,
                b"*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$1\r\nv\r\n*1\r\n$4\r\nQUIT\r\n",
            );
            let replies = client_read_exact(&pipe, 10).await;
            assert_eq!(replies, b"+OK\r\n+OK\r\n");
            tokio::time::timeout(Duration::from_secs(2), srv)
                .await
                .expect("server task did not exit after QUIT")
                .unwrap();
            assert!(
                pipe.lock().unwrap().shutdown_called,
                "handle_resp_conn must call stream.shutdown() on clean close"
            );

            // 2. Max-query error path (unauthenticated > 64 KiB): error reply must flush.
            let auth_cfg = ServerConfig {
                requirepass: Some("secret".to_string()),
                ..ServerConfig::default()
            };
            let auth_state = Arc::new(ServerState::from_config(&auth_cfg).unwrap());
            let (pipe2, server_stream2) = new_pipe();
            let srv2 = tokio::task::spawn_local(handle_resp_conn(
                server_stream2,
                Arc::clone(&auth_state),
                2,
                0,
            ));

            let oversized = vec![b'X'; MAX_PRE_AUTH_QUERY_BYTES + 128];
            client_send(&pipe2, &oversized);
            let err_reply = client_read_exact(&pipe2, 32).await;
            assert_eq!(err_reply, b"-ERR max query buffer exceeded\r\n");
            tokio::time::timeout(Duration::from_secs(2), srv2)
                .await
                .expect("server task did not exit after max-query error")
                .unwrap();
            assert!(pipe2.lock().unwrap().shutdown_called);
        }));
    }

    #[test]
    fn process_accum_batch_caps_pending_aof_replies_at_1024() {
        use expanse_kv_persist::aof::FsyncPolicy;

        let dir =
            std::env::temp_dir().join(format!("expanse-kv-batch-cap-1024-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("appendonly.aof");

        let cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg).unwrap();
        let mut conn = ConnState::new(true);
        let mut reader = state.engine.reader();

        // Pipeline 1500 small SET commands (~7.5 KiB of replies, well below
        // REPLY_FLUSH_THRESHOLD_BYTES = 1 MiB) so the 1024 pending-AOF cap is
        // the sole trigger that splits the batch.
        let total = 1500usize;
        let mut accum = Vec::with_capacity(total * 32);
        for i in 0..total {
            let k = format!("k{i:04}");
            let v = format!("v{i:04}");
            accum.extend_from_slice(
                format!(
                    "*3\r\n$3\r\nSET\r\n${}\r\n{}\r\n${}\r\n{}\r\n",
                    k.len(),
                    k,
                    v.len(),
                    v
                )
                .as_bytes(),
            );
        }

        let mut write_buf = Vec::new();
        let mut local_cmds = 0u64;
        let limits = ParseLimits::default();

        // First call MUST stop at AOF_BATCH_FLUSH_MAX_PENDING (1024) commands,
        // flush AOF to page cache once, and leave the remaining 476 in `accum`.
        let proto_err = process_accum_batch(
            &mut accum,
            &mut write_buf,
            &state,
            &mut conn,
            &mut reader,
            limits,
            &mut local_cmds,
        );
        assert!(!proto_err);
        assert_eq!(local_cmds, AOF_BATCH_FLUSH_MAX_PENDING as u64);
        assert!(!accum.is_empty(), "476 commands must remain in accum");
        assert!(
            conn.pending_aof_replies.is_empty(),
            "finalize_batch_aof must clear pending_aof_replies"
        );
        assert_eq!(write_buf.len(), AOF_BATCH_FLUSH_MAX_PENDING * 5);
        assert!(write_buf.as_chunks::<5>().0.iter().all(|c| c == b"+OK\r\n"));

        // Second call drains the remaining 476 commands.
        let proto_err2 = process_accum_batch(
            &mut accum,
            &mut write_buf,
            &state,
            &mut conn,
            &mut reader,
            limits,
            &mut local_cmds,
        );
        assert!(!proto_err2);
        assert_eq!(local_cmds, total as u64);
        assert!(accum.is_empty());
        assert_eq!(write_buf.len(), (total - AOF_BATCH_FLUSH_MAX_PENDING) * 5);
        assert!(write_buf.as_chunks::<5>().0.iter().all(|c| c == b"+OK\r\n"));

        drop(reader);
        drop(state);

        // Replay must recover all 1500 keys without any explicit shutdown flush.
        let replayed = ServerState::from_config(&cfg).unwrap();
        for i in 0..total {
            let k = format!("k{i:04}");
            let v = format!("v{i:04}");
            assert_eq!(
                replayed.engine.get(k.as_bytes()).unwrap().as_deref(),
                Some(v.as_bytes())
            );
        }

        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn process_accum_batch_fast_get_bypasses_1024_cap_and_rewrites_unflushed_span_only() {
        use expanse_kv_persist::aof::FsyncPolicy;

        let dir =
            std::env::temp_dir().join(format!("expanse-kv-fast-get-spans-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let aof_path = dir.join("appendonly.aof");

        let cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path.clone()),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let state = ServerState::from_config(&cfg).unwrap();
        let mut conn_a = ConnState::new(true);
        let mut conn_b = ConnState::new(true);
        let mut reader = state.engine.reader();
        let limits = ParseLimits::default();

        // 1. Write and flush k_ok via process_accum_batch.
        let mut accum = b"*3\r\n$3\r\nSET\r\n$4\r\nk_ok\r\n$4\r\nv_ok\r\n".to_vec();
        let mut write_buf = Vec::new();
        let mut local_cmds = 0u64;
        assert!(!process_accum_batch(
            &mut accum,
            &mut write_buf,
            &state,
            &mut conn_a,
            &mut reader,
            limits,
            &mut local_cmds,
        ));
        assert_eq!(write_buf, b"+OK\r\n");

        // 2. Pipeline 1500 fast GETs on already-flushed k_ok: MUST NOT push
        //    to pending_aof_replies and MUST process all 1500 in ONE batch
        //    (not capped at AOF_BATCH_FLUSH_MAX_PENDING = 1024).
        let get_count = 1500usize;
        accum.clear();
        for _ in 0..get_count {
            accum.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$4\r\nk_ok\r\n");
        }
        local_cmds = 0;
        assert!(!process_accum_batch(
            &mut accum,
            &mut write_buf,
            &state,
            &mut conn_b,
            &mut reader,
            limits,
            &mut local_cmds,
        ));
        assert_eq!(local_cmds, get_count as u64);
        assert!(accum.is_empty());
        assert_eq!(write_buf.len(), get_count * 10); // "$4\r\nv_ok\r\n" = 10 bytes

        // 3. Stage an unflushed write on a second key via Conn A (withholding
        //    Conn A's finalize_batch_aof), then run Conn B's fast GET through
        //    process_accum_batch: Conn B MUST flush the staged write to the OS
        //    page cache before its reply leaves.
        let mut out_a = Vec::new();
        state.handle_command(
            &[b"SET", b"k_unflushed_fast", b"v_new"],
            &mut conn_a,
            &mut reader,
            &mut out_a,
        );
        assert_eq!(out_a, b"+OK\r\n");

        accum = b"*2\r\n$3\r\nGET\r\n$4\r\nk_ok\r\n*2\r\n$3\r\nGET\r\n$16\r\nk_unflushed_fast\r\n*1\r\n$4\r\nPING\r\n".to_vec();
        local_cmds = 0;
        assert!(!process_accum_batch(
            &mut accum,
            &mut write_buf,
            &state,
            &mut conn_b,
            &mut reader,
            limits,
            &mut local_cmds,
        ));
        assert_eq!(local_cmds, 3);
        assert_eq!(write_buf, b"$4\r\nv_ok\r\n$5\r\nv_new\r\n+PONG\r\n");

        // Snapshot AOF immediately before Conn A flushes or drops: replay MUST
        // contain k_unflushed_fast.
        let crash_copy = dir.join("crash.aof");
        std::fs::copy(&aof_path, &crash_copy).unwrap();
        let replay_cfg = ServerConfig {
            port: 0,
            aof_path: Some(crash_copy),
            fsync_policy: FsyncPolicy::No,
            ..ServerConfig::default()
        };
        let replayed = ServerState::from_config(&replay_cfg).unwrap();
        assert_eq!(
            replayed.engine.get(b"k_unflushed_fast").unwrap().as_deref(),
            Some(b"v_new".as_slice())
        );

        drop(reader);
        drop(state);

        // 4. Per-reply -ERR rewrite through the real process_accum_batch path:
        //    on a mixed pipeline [GET k_ok (flushed), GET k_dirty (unflushed
        //    on distinct stripe), PING], a flush failure rewrites ONLY
        //    GET k_dirty to -ERR while preserving GET k_ok and PING verbatim.
        let aof_path_err = dir.join("per_reply_err.aof");
        let err_cfg = ServerConfig {
            port: 0,
            aof_path: Some(aof_path_err),
            fsync_policy: FsyncPolicy::EverySec,
            ..ServerConfig::default()
        };
        let mut err_state = ServerState::from_config(&err_cfg).unwrap();
        let fail_flush = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let fail_flush_hook = Arc::clone(&fail_flush);
        err_state.aof_io_fault_hook = Some(Arc::new(move |op, _path, _bytes| {
            if op == crate::router::AofIoOp::Flush && fail_flush_hook.load(Ordering::SeqCst) {
                return Err("injected fast-get flush error".to_string());
            }
            Ok(())
        }));

        let mut reader2 = err_state.engine.reader();
        let mut ca = ConnState::new(true);
        let mut cb = ConnState::new(true);
        accum = b"*3\r\n$3\r\nSET\r\n$4\r\nk_ok\r\n$4\r\nv_ok\r\n".to_vec();
        local_cmds = 0;
        assert!(!process_accum_batch(
            &mut accum,
            &mut write_buf,
            &err_state,
            &mut ca,
            &mut reader2,
            limits,
            &mut local_cmds,
        ));
        assert_eq!(write_buf, b"+OK\r\n");

        // Stage k_dirty_0 (different stripe from k_ok) without flushing.
        let mut out_dirty = Vec::new();
        err_state.handle_command(
            &[b"SET", b"k_dirty_0", b"v_bad"],
            &mut ca,
            &mut reader2,
            &mut out_dirty,
        );
        assert_eq!(out_dirty, b"+OK\r\n");

        fail_flush.store(true, Ordering::SeqCst);
        accum = b"*2\r\n$3\r\nGET\r\n$4\r\nk_ok\r\n*2\r\n$3\r\nGET\r\n$9\r\nk_dirty_0\r\n*1\r\n$4\r\nPING\r\n".to_vec();
        local_cmds = 0;
        assert!(!process_accum_batch(
            &mut accum,
            &mut write_buf,
            &err_state,
            &mut cb,
            &mut reader2,
            limits,
            &mut local_cmds,
        ));
        assert_eq!(local_cmds, 3);
        assert_eq!(
            write_buf,
            b"$4\r\nv_ok\r\n-ERR AOF flush failed: injected fast-get flush error\r\n+PONG\r\n"
        );

        drop(reader2);
        drop(err_state);
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
