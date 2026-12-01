//! Reusable fair equal-core comparative RESP2 benchmark driver
//! (`AGENTS.md` §8.3, §8.4, §8.6, §8.11; `docs/PRD.md` §6.1).
//!
//! Supports:
//! - `--populate-only`: populates `N` prefix-structured keys
//!   (`org:{o:04}:user:{u:06}:session:{id:08}`) and prints JSON with
//!   `populate_secs` so the caller can immediately sample server RSS.
//! - `--workload read100|rw95|rw95_zipf|rw50|prefix_scan`:
//!   - `read100`: 100% `GET`, uniform keys
//!   - `rw95`: 95% `GET` / 5% `SET`, uniform keys
//!   - `rw95_zipf`: 95% `GET` / 5% `SET`, Zipfian (`s = 0.99`) hot-key skew
//!   - `rw50`: 50% `GET` / 50% `SET`, uniform keys (write-heavy regime)
//!   - `prefix_scan`: full `SCAN <cursor> MATCH org:0000:* COUNT 100` sweep
//!     across all configured shards until cursor returns `"0"`

use std::env;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Barrier, mpsc};
use std::thread;
use std::time::Instant;

use expanse_kv_bench::stats::{bca_ci_95, percentile_sorted};

struct XorShift64(u64);

impl XorShift64 {
    #[inline]
    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    #[inline]
    fn next_f64(&mut self) -> f64 {
        // Uniform in (0, 1) using 53 bits of precision.
        let bits = self.next() >> 11;
        ((bits as f64) + 0.5) * (1.0 / ((1u64 << 53) as f64))
    }
}

/// Fast Gray et al. (1994) / YCSB Zipfian generator (`theta = 0.99`).
#[derive(Clone, Copy)]
struct Zipfian {
    n: u64,
    theta: f64,
    alpha: f64,
    zetan: f64,
    eta: f64,
}

impl Zipfian {
    fn new(n: u64, theta: f64) -> Self {
        let n_eff = n.max(2);
        let zetan = Self::zeta_approx(n_eff, theta);
        let zeta2 = 1.0 + 2.0_f64.powf(-theta);
        let alpha = 1.0 / (1.0 - theta);
        let eta = (1.0 - (2.0 / n_eff as f64).powf(1.0 - theta)) / (1.0 - zeta2 / zetan);
        Self {
            n: n_eff,
            theta,
            alpha,
            zetan,
            eta,
        }
    }

    fn zeta_approx(n: u64, theta: f64) -> f64 {
        // Exact sum for the first 10_000 terms + Euler-Maclaurin integral tail.
        let cutoff = n.min(10_000);
        let mut sum = 0.0_f64;
        for i in 1..=cutoff {
            sum += (i as f64).powf(-theta);
        }
        if n > cutoff {
            let a = (cutoff as f64) + 0.5;
            let b = (n as f64) + 0.5;
            let exp = 1.0 - theta;
            sum += (b.powf(exp) - a.powf(exp)) / exp;
        }
        sum
    }

    #[inline]
    fn sample(&self, rng: &mut XorShift64) -> u64 {
        let u = rng.next_f64();
        let uz = u * self.zetan;
        if uz < 1.0 {
            return 0;
        }
        if uz < 1.0 + 0.5_f64.powf(self.theta) {
            return 1;
        }
        let rank = ((self.n as f64) * (self.eta * u - self.eta + 1.0).powf(self.alpha)) as u64;
        rank.min(self.n - 1)
    }
}

#[inline]
fn splitmix64(mut x: u64) -> u64 {
    x = x.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

#[inline]
fn write_fixed_dec(mut v: u64, dst: &mut [u8]) {
    let mut i = dst.len();
    while i > 0 {
        i -= 1;
        dst[i] = b'0' + (v % 10) as u8;
        v /= 10;
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum KeyShape {
    Prefix37,
    Seq8,
    Seq16,
    Seq24,
}

impl KeyShape {
    fn parse(s: &str) -> Self {
        match s {
            "prefix37" => Self::Prefix37,
            "seq8" => Self::Seq8,
            "seq16" => Self::Seq16,
            "seq24" => Self::Seq24,
            other => panic!("unknown key-shape `{other}`"),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Prefix37 => "prefix37",
            Self::Seq8 => "seq8",
            Self::Seq16 => "seq16",
            Self::Seq24 => "seq24",
        }
    }
}

#[inline]
fn format_key_shape(shape: KeyShape, id: u64, out: &mut Vec<u8>) {
    out.clear();
    match shape {
        KeyShape::Prefix37 => {
            // Exact 37-byte key: "org:0000:user:000000:session:00000000"
            let mut buf = *b"org:0000:user:000000:session:00000000";
            let org = id % 64;
            let user = (id / 64) % 4096;
            write_fixed_dec(org, &mut buf[4..8]);
            write_fixed_dec(user, &mut buf[14..20]);
            write_fixed_dec(id, &mut buf[29..37]);
            out.extend_from_slice(&buf);
        }
        KeyShape::Seq8 => {
            // Exact 8-byte sequential decimal key: "00000000"
            let mut buf = *b"00000000";
            write_fixed_dec(id, &mut buf);
            out.extend_from_slice(&buf);
        }
        KeyShape::Seq16 => {
            // Exact 16-byte sequential key: "key:000000000000"
            let mut buf = *b"key:000000000000";
            write_fixed_dec(id, &mut buf[4..16]);
            out.extend_from_slice(&buf);
        }
        KeyShape::Seq24 => {
            // Exact 24-byte sequential key: "key:seq:0000000000000000"
            let mut buf = *b"key:seq:0000000000000000";
            write_fixed_dec(id, &mut buf[8..24]);
            out.extend_from_slice(&buf);
        }
    }
}

#[inline]
fn append_get(key: &[u8], out: &mut Vec<u8>) {
    if key.len() == 37 {
        out.extend_from_slice(b"*2\r\n$3\r\nGET\r\n$37\r\n");
    } else {
        write!(out, "*2\r\n$3\r\nGET\r\n${}\r\n", key.len()).expect("format GET");
    }
    out.extend_from_slice(key);
    out.extend_from_slice(b"\r\n");
}

#[inline]
fn append_set(key: &[u8], val: &[u8], out: &mut Vec<u8>) {
    if key.len() == 37 && val.len() == 64 {
        out.extend_from_slice(b"*3\r\n$3\r\nSET\r\n$37\r\n");
        out.extend_from_slice(key);
        out.extend_from_slice(b"\r\n$64\r\n");
        out.extend_from_slice(val);
        out.extend_from_slice(b"\r\n");
        return;
    }
    write!(out, "*3\r\n$3\r\nSET\r\n${}\r\n", key.len()).expect("format SET");
    out.extend_from_slice(key);
    write!(out, "\r\n${}\r\n", val.len()).expect("format SET len");
    out.extend_from_slice(val);
    out.extend_from_slice(b"\r\n");
}

fn validate_max_key_id(shape: KeyShape, max_id: u64) -> Result<(), String> {
    match shape {
        KeyShape::Prefix37 | KeyShape::Seq8 if max_id >= 100_000_000 => Err(format!(
            "key shape `{}` supports at most 8 decimal digits (< 100_000_000), got max_id={max_id}",
            shape.name()
        )),
        _ => Ok(()),
    }
}

/// Aggregated reply accounting for one pipelined batch.
#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
struct ReplyBatchStats {
    checksum: u64,
    oom_errors: u64,
    other_errors: u64,
}

impl ReplyBatchStats {
    fn total_errors(self) -> u64 {
        self.oom_errors + self.other_errors
    }

    fn merge(&mut self, other: Self) {
        self.checksum = self.checksum.wrapping_add(other.checksum);
        self.oom_errors += other.oom_errors;
        self.other_errors += other.other_errors;
    }
}

/// Zero-allocation pipelined RESP2 reply reader (`AGENTS.md` §8.6).
struct ReplyReader {
    buf: Vec<u8>,
    pos: usize,
    filled: usize,
}

impl ReplyReader {
    fn new() -> Self {
        Self {
            buf: vec![0u8; 64 * 1024],
            pos: 0,
            filled: 0,
        }
    }

    fn read_n_replies(&mut self, stream: &mut TcpStream, count: usize) -> ReplyBatchStats {
        self.read_n_replies_from(stream, count)
    }

    fn read_n_replies_from<R: Read>(&mut self, stream: &mut R, count: usize) -> ReplyBatchStats {
        let mut stats = ReplyBatchStats::default();
        let mut remaining = count;
        while remaining > 0 {
            while remaining > 0 && self.pos < self.filled {
                let slice = &self.buf[self.pos..self.filled];
                match parse_one_reply(slice) {
                    Some((consumed, val_bytes)) => {
                        if slice.starts_with(b"-OOM") {
                            stats.oom_errors += 1;
                        } else if slice.starts_with(b"-") {
                            stats.other_errors += 1;
                        }
                        self.pos += consumed;
                        stats.checksum = stats.checksum.wrapping_add(val_bytes);
                        remaining -= 1;
                    }
                    None => break,
                }
            }
            if remaining == 0 {
                if self.pos == self.filled {
                    self.pos = 0;
                    self.filled = 0;
                }
                break;
            }
            self.refill_from(stream);
        }
        stats
    }

    /// Reads one `SCAN` reply (`*2\r\n$<clen>\r\n<cursor>\r\n*<k>\r\n...`),
    /// returning `(next_cursor_bytes, key_count, key_bytes_checksum)`.
    fn read_scan_reply(&mut self, stream: &mut TcpStream) -> (Vec<u8>, u64, u64) {
        loop {
            let slice = &self.buf[self.pos..self.filled];
            if let Some((consumed, cursor, key_count, key_bytes)) = parse_scan_reply(slice) {
                self.pos += consumed;
                if self.pos == self.filled {
                    self.pos = 0;
                    self.filled = 0;
                }
                return (cursor, key_count, key_bytes);
            }
            self.refill(stream);
        }
    }

    fn refill(&mut self, stream: &mut TcpStream) {
        self.refill_from(stream);
    }

    fn refill_from<R: Read>(&mut self, stream: &mut R) {
        if self.pos > 0 {
            let rem = self.filled - self.pos;
            self.buf.copy_within(self.pos..self.filled, 0);
            self.pos = 0;
            self.filled = rem;
        }
        if self.filled == self.buf.len() {
            self.buf.resize(self.buf.len() * 2, 0);
        }
        let n = stream
            .read(&mut self.buf[self.filled..])
            .expect("read reply bytes");
        assert!(n > 0, "unexpected EOF while reading replies");
        self.filled += n;
    }
}

#[inline]
fn find_crlf(slice: &[u8], start: usize) -> Option<usize> {
    let mut i = start;
    let len = slice.len();
    while i + 1 < len {
        if slice[i] == b'\r' && slice[i + 1] == b'\n' {
            return Some(i);
        }
        i += 1;
    }
    None
}

#[inline]
fn parse_usize_ascii(bytes: &[u8]) -> usize {
    let mut n = 0usize;
    for &b in bytes {
        n = n * 10 + usize::from(b - b'0');
    }
    n
}

#[inline]
fn parse_one_reply(slice: &[u8]) -> Option<(usize, u64)> {
    let crlf = find_crlf(slice, 1)?;
    match slice[0] {
        b'+' | b':' | b'-' => Some((crlf + 2, (crlf + 2) as u64)),
        b'$' => {
            if crlf == 3 && slice[1] == b'-' && slice[2] == b'1' {
                return Some((5, 0));
            }
            let n = parse_usize_ascii(&slice[1..crlf]);
            let total = crlf + 2 + n + 2;
            if total > slice.len() {
                return None;
            }
            Some((total, n as u64))
        }
        other => panic!("unexpected RESP reply prefix byte 0x{other:02x}"),
    }
}

fn parse_scan_reply(slice: &[u8]) -> Option<(usize, Vec<u8>, u64, u64)> {
    let crlf0 = find_crlf(slice, 0)?;
    assert_eq!(
        slice[0],
        b'*',
        "expected SCAN array reply, got: {}",
        String::from_utf8_lossy(&slice[..crlf0])
    );
    let mut off = crlf0 + 2;
    // Cursor bulk string
    if off >= slice.len() {
        return None;
    }
    let crlf1 = find_crlf(slice, off)?;
    assert_eq!(slice[off], b'$', "expected bulk string cursor");
    let clen = parse_usize_ascii(&slice[off + 1..crlf1]);
    let cstart = crlf1 + 2;
    let cend = cstart + clen;
    if cend + 2 > slice.len() {
        return None;
    }
    let cursor = slice[cstart..cend].to_vec();
    off = cend + 2;

    // Keys array
    if off >= slice.len() {
        return None;
    }
    let crlf2 = find_crlf(slice, off)?;
    assert_eq!(slice[off], b'*', "expected keys array");
    let count = parse_usize_ascii(&slice[off + 1..crlf2]);
    off = crlf2 + 2;

    let mut key_bytes = 0u64;
    for _ in 0..count {
        if off >= slice.len() {
            return None;
        }
        let crlf_k = find_crlf(slice, off)?;
        assert_eq!(slice[off], b'$', "expected key bulk string");
        let klen = parse_usize_ascii(&slice[off + 1..crlf_k]);
        let next_off = crlf_k + 2 + klen + 2;
        if next_off > slice.len() {
            return None;
        }
        key_bytes = key_bytes.wrapping_add(klen as u64);
        off = next_off;
    }

    Some((off, cursor, count as u64, key_bytes))
}

fn read_loadavg_1m() -> Option<f64> {
    if let Ok(text) = std::fs::read_to_string("/proc/loadavg")
        && let Some(first) = text.split_whitespace().next()
        && let Ok(v) = first.parse::<f64>()
    {
        return Some(v);
    }
    None
}

fn populate(
    host: &str,
    ports: &[u16],
    n_keys: u64,
    conns: usize,
    val_len: usize,
    key_shape: KeyShape,
) -> f64 {
    let val = vec![b'x'; val_len];
    let n_shards = ports.len() as u64;
    let workers = if n_shards > 1 {
        ports.len()
    } else {
        conns.clamp(1, 16)
    };
    let t0 = Instant::now();
    let mut handles = Vec::with_capacity(workers);
    for tid in 0..workers {
        let port = ports[tid % ports.len()];
        let addr_owned = format!("{host}:{port}");
        let val_owned = val.clone();
        let (start, step, limit) = if n_shards > 1 {
            (tid as u64, n_shards, n_keys)
        } else {
            let per = n_keys.div_ceil(workers as u64);
            let s = (tid as u64) * per;
            let e = ((tid as u64 + 1) * per).min(n_keys);
            (s, 1, e)
        };
        if start >= limit {
            continue;
        }
        handles.push(thread::spawn(move || {
            let mut stream = TcpStream::connect(&addr_owned).expect("connect for populate");
            stream.set_nodelay(true).expect("set_nodelay");
            let mut reader = ReplyReader::new();
            let mut key = Vec::with_capacity(64);
            let mut batch = Vec::with_capacity(16 * 1024);
            let mut cur = start;
            let pipe = 64usize;
            while cur < limit {
                batch.clear();
                let mut count = 0usize;
                while cur < limit && count < pipe {
                    format_key_shape(key_shape, cur, &mut key);
                    append_set(&key, &val_owned, &mut batch);
                    cur += step;
                    count += 1;
                }
                stream.write_all(&batch).expect("write populate batch");
                let pop_stats = reader.read_n_replies(&mut stream, count);
                assert_eq!(
                    pop_stats.total_errors(),
                    0,
                    "populate received {} error replies (oom={}, other={})",
                    pop_stats.total_errors(),
                    pop_stats.oom_errors,
                    pop_stats.other_errors
                );
                std::hint::black_box(pop_stats.checksum);
            }
        }));
    }
    for h in handles {
        h.join().expect("populate thread panicked");
    }
    t0.elapsed().as_secs_f64()
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Workload {
    Read100,
    Rw95,
    Rw95Zipf,
    Rw50,
    EvictSteady,
    PrefixScan,
}

impl Workload {
    fn parse(s: &str) -> Self {
        match s {
            "read100" => Self::Read100,
            "rw95" => Self::Rw95,
            "rw95_zipf" => Self::Rw95Zipf,
            "rw50" => Self::Rw50,
            "evict_steady" => Self::EvictSteady,
            "prefix_scan" => Self::PrefixScan,
            other => panic!("unknown workload `{other}`"),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Read100 => "read100",
            Self::Rw95 => "rw95",
            Self::Rw95Zipf => "rw95_zipf",
            Self::Rw50 => "rw50",
            Self::EvictSteady => "evict_steady",
            Self::PrefixScan => "prefix_scan",
        }
    }
}

struct ReplicateResult {
    qps: f64,
    batch_p50_us: f64,
    batch_p99_us: f64,
    reader_qps: f64,
    reader_p99_us: f64,
    writer_qps: f64,
    writer_p99_us: f64,
    overlap_ratio: f64,
    sets_executed: u64,
    oom_errors: u64,
    other_errors: u64,
    checksum: u64,
    hot_shard_share: f64,
}

struct BenchParams<'a> {
    host: &'a str,
    ports: &'a [u16],
    n_keys: u64,
    conns: usize,
    reader_conns: usize,
    pipeline: usize,
    total_ops: usize,
    val_len: usize,
    key_shape: KeyShape,
}

fn run_point_replicate(
    params: &BenchParams<'_>,
    write_pct: u64,
    zipf: Option<Zipfian>,
    evict_base_id: Option<u64>,
    rep_seed: u64,
) -> ReplicateResult {
    let val = vec![b'v'; params.val_len];
    let n_shards = params.ports.len() as u64;
    let key_shape = params.key_shape;

    // Equal-socket (params.conns) and equal-pipeline (params.pipeline) routed
    // Zipfian driver for multi-shard arms: `groups = conns / n_shards` client
    // groups each hold 1 TCP socket per shard (total sockets == params.conns)
    // and feed full `P`-command RESP batches to each shard independently over
    // bounded channels (no serial barrier across shards per batch).
    if let Some(z) = zipf
        && n_shards > 1
    {
        let k = params.ports.len();
        let groups = (params.conns / k).max(1);
        let ops_per_group = (params.total_ops / groups).max(params.pipeline * k);
        let barrier = Arc::new(Barrier::new(groups * (k + 1)));
        let mut prod_handles = Vec::with_capacity(groups);
        let mut sock_handles = Vec::with_capacity(groups * k);

        for gid in 0..groups {
            let mut txs = Vec::with_capacity(k);
            for (sidx, &port) in params.ports.iter().enumerate() {
                let (tx, rx) = mpsc::sync_channel::<(Vec<u8>, usize, Instant)>(8);
                txs.push(tx);
                let addr_owned = format!("{}:{port}", params.host);
                let bar = Arc::clone(&barrier);
                sock_handles.push(thread::spawn(move || {
                    let mut stream =
                        TcpStream::connect(&addr_owned).expect("connect routed shard socket");
                    stream.set_nodelay(true).expect("set_nodelay");
                    let mut reader = ReplyReader::new();
                    let mut lats: Vec<u64> = Vec::with_capacity(4096);
                    let mut reply_stats = ReplyBatchStats::default();
                    let mut ops_done = 0u64;

                    bar.wait();
                    let t0 = Instant::now();
                    while let Ok((batch, count, enqueued_at)) = rx.recv() {
                        stream
                            .write_all(&batch)
                            .expect("write routed shard pipeline");
                        reply_stats.merge(reader.read_n_replies(&mut stream, count));
                        // Include channel wait + socket RTT so routed latency is end-to-end.
                        lats.push(enqueued_at.elapsed().as_nanos() as u64);
                        ops_done += count as u64;
                    }
                    (
                        sidx,
                        t0.elapsed().as_secs_f64(),
                        lats,
                        reply_stats,
                        ops_done,
                    )
                }));
            }

            let bar = Arc::clone(&barrier);
            let val_owned = val.clone();
            let n_keys = params.n_keys;
            let pipeline = params.pipeline;
            prod_handles.push(thread::spawn(move || {
                let mut rng =
                    XorShift64(rep_seed ^ ((gid as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15)));
                let mut key = Vec::with_capacity(64);
                let mut bufs: Vec<Vec<u8>> =
                    (0..k).map(|_| Vec::with_capacity(pipeline * 128)).collect();
                let mut counts: Vec<usize> = vec![0; k];

                bar.wait();
                for _ in 0..ops_per_group {
                    let r = rng.next();
                    let rank = z.sample(&mut rng);
                    let id = splitmix64(rank) % n_keys;
                    let sidx = (id % n_shards) as usize;
                    format_key_shape(key_shape, id, &mut key);
                    if write_pct > 0 && ((r >> 32) % 100) < write_pct {
                        append_set(&key, &val_owned, &mut bufs[sidx]);
                    } else {
                        append_get(&key, &mut bufs[sidx]);
                    }
                    counts[sidx] += 1;
                    if counts[sidx] == pipeline {
                        let full =
                            std::mem::replace(&mut bufs[sidx], Vec::with_capacity(pipeline * 128));
                        txs[sidx]
                            .send((full, pipeline, Instant::now()))
                            .expect("send shard batch");
                        counts[sidx] = 0;
                    }
                }
                for sidx in 0..k {
                    if counts[sidx] > 0 {
                        let tail = std::mem::take(&mut bufs[sidx]);
                        txs[sidx]
                            .send((tail, counts[sidx], Instant::now()))
                            .expect("send tail");
                    }
                }
            }));
        }

        for h in prod_handles {
            h.join().expect("zipf producer panicked");
        }
        let mut max_elapsed = 0.0f64;
        let mut all_lats_ns: Vec<u64> = Vec::new();
        let mut total_stats = ReplyBatchStats::default();
        let mut shard_ops = vec![0u64; k];
        let mut total_ops_done = 0u64;
        for h in sock_handles {
            let (sidx, elapsed, lats, st, ops) = h.join().expect("zipf socket panicked");
            if elapsed > max_elapsed {
                max_elapsed = elapsed;
            }
            all_lats_ns.extend_from_slice(&lats);
            total_stats.merge(st);
            shard_ops[sidx] += ops;
            total_ops_done += ops;
        }
        all_lats_ns.sort_unstable();
        let max_shard = shard_ops.into_iter().max().unwrap_or(0);
        let hot_shard_share = if total_ops_done > 0 {
            (max_shard as f64) / (total_ops_done as f64)
        } else {
            0.0
        };
        return ReplicateResult {
            qps: (total_ops_done as f64) / max_elapsed,
            batch_p50_us: percentile_sorted(&all_lats_ns, 50.0) as f64 / 1000.0,
            batch_p99_us: percentile_sorted(&all_lats_ns, 99.0) as f64 / 1000.0,
            reader_qps: 0.0,
            reader_p99_us: 0.0,
            writer_qps: 0.0,
            writer_p99_us: 0.0,
            overlap_ratio: 1.0,
            sets_executed: 0,
            oom_errors: total_stats.oom_errors,
            other_errors: total_stats.other_errors,
            checksum: total_stats.checksum,
            hot_shard_share,
        };
    }

    let barrier = Arc::new(Barrier::new(params.conns));
    let stop_on_first_finish = params.reader_conns > 0;
    let stop_flag = Arc::new(AtomicBool::new(false));
    let ops_per_conn = (params.total_ops / params.conns).max(params.pipeline);
    let batches_per_conn = ops_per_conn / params.pipeline;
    let mut handles = Vec::with_capacity(params.conns);

    for tid in 0..params.conns {
        let ports_owned: Vec<u16> = params.ports.to_vec();
        let host_owned = params.host.to_string();
        let bar = Arc::clone(&barrier);
        let stop = Arc::clone(&stop_flag);
        let val_owned = val.clone();
        let n_keys = params.n_keys;
        let pipeline = params.pipeline;
        let is_reader_only = tid < params.reader_conns;
        let shard_idx = (tid as u64) % n_shards;
        let shard_keys = if n_shards > 1 {
            (n_keys - shard_idx).div_ceil(n_shards).max(1)
        } else {
            n_keys
        };
        let thread_evict_base =
            evict_base_id.map(|base| base + (tid as u64) * ((batches_per_conn * pipeline) as u64));
        handles.push(thread::spawn(move || {
            let mut rng =
                XorShift64(rep_seed ^ ((tid as u64 + 1).wrapping_mul(0x9e37_79b9_7f4a_7c15)));
            let mut key = Vec::with_capacity(64);
            let mut latencies_ns: Vec<u64> = Vec::with_capacity(batches_per_conn);
            let mut reply_stats = ReplyBatchStats::default();
            let mut sets_done = 0u64;
            let mut ops_done = 0u64;
            let mut op_seq = 0u64;

            let port = ports_owned[tid % ports_owned.len()];
            let mut stream =
                TcpStream::connect(format!("{host_owned}:{port}")).expect("connect worker");
            stream.set_nodelay(true).expect("set_nodelay");
            let mut reader = ReplyReader::new();
            let mut batch = Vec::with_capacity(pipeline * (val_owned.len() + 64));

            bar.wait();
            let t0 = Instant::now();
            for _ in 0..batches_per_conn {
                if stop_on_first_finish && stop.load(Ordering::Relaxed) {
                    break;
                }
                batch.clear();
                for _ in 0..pipeline {
                    let r = rng.next();
                    if let Some(ev_base) = thread_evict_base
                        && !is_reader_only
                    {
                        let id = ev_base + op_seq;
                        op_seq += 1;
                        format_key_shape(key_shape, id, &mut key);
                        append_set(&key, &val_owned, &mut batch);
                        sets_done += 1;
                    } else {
                        let id = if let Some(z) = zipf {
                            let rank = z.sample(&mut rng);
                            splitmix64(rank) % n_keys
                        } else if n_shards > 1 {
                            (r % shard_keys) * n_shards + shard_idx
                        } else {
                            r % n_keys
                        };
                        format_key_shape(key_shape, id, &mut key);
                        if !is_reader_only && write_pct > 0 && ((r >> 32) % 100) < write_pct {
                            append_set(&key, &val_owned, &mut batch);
                            sets_done += 1;
                        } else {
                            append_get(&key, &mut batch);
                        }
                    }
                }
                let bt = Instant::now();
                stream.write_all(&batch).expect("write pipeline");
                reply_stats.merge(reader.read_n_replies(&mut stream, pipeline));
                latencies_ns.push(bt.elapsed().as_nanos() as u64);
                ops_done += pipeline as u64;
            }
            if stop_on_first_finish {
                stop.store(true, Ordering::Relaxed);
            }
            let elapsed = t0.elapsed().as_secs_f64();
            (
                is_reader_only,
                elapsed,
                latencies_ns,
                reply_stats,
                sets_done,
                ops_done,
            )
        }));
    }

    let mut min_elapsed = f64::MAX;
    let mut max_elapsed = 0.0f64;
    let mut reader_max_elapsed = 0.0f64;
    let mut writer_max_elapsed = 0.0f64;
    let mut reader_ops_done = 0u64;
    let mut writer_ops_done = 0u64;
    let mut total_ops_done = 0u64;
    let mut all_lats_ns: Vec<u64> = Vec::with_capacity(params.conns * batches_per_conn);
    let mut reader_lats_ns: Vec<u64> = Vec::new();
    let mut writer_lats_ns: Vec<u64> = Vec::new();
    let mut total_stats = ReplyBatchStats::default();
    let mut total_sets = 0u64;
    for h in handles {
        let (is_reader_only, elapsed, lats, st, sets_done, ops_done) =
            h.join().expect("worker panicked");
        if elapsed < min_elapsed {
            min_elapsed = elapsed;
        }
        if elapsed > max_elapsed {
            max_elapsed = elapsed;
        }
        if is_reader_only {
            if elapsed > reader_max_elapsed {
                reader_max_elapsed = elapsed;
            }
            reader_ops_done += ops_done;
            reader_lats_ns.extend_from_slice(&lats);
        } else {
            if elapsed > writer_max_elapsed {
                writer_max_elapsed = elapsed;
            }
            writer_ops_done += ops_done;
            writer_lats_ns.extend_from_slice(&lats);
        }
        total_ops_done += ops_done;
        all_lats_ns.extend_from_slice(&lats);
        total_stats.merge(st);
        total_sets += sets_done;
    }

    all_lats_ns.sort_unstable();
    reader_lats_ns.sort_unstable();
    writer_lats_ns.sort_unstable();
    let overlap_ratio = if max_elapsed > 0.0 && min_elapsed.is_finite() {
        (min_elapsed / max_elapsed).clamp(0.0, 1.0)
    } else {
        1.0
    };
    let reader_qps = if params.reader_conns > 0 && reader_max_elapsed > 0.0 {
        (reader_ops_done as f64) / reader_max_elapsed
    } else {
        0.0
    };
    let writer_qps = if writer_max_elapsed > 0.0 {
        (writer_ops_done as f64) / writer_max_elapsed
    } else {
        0.0
    };
    let reader_p99_us = if reader_lats_ns.is_empty() {
        0.0
    } else {
        percentile_sorted(&reader_lats_ns, 99.0) as f64 / 1000.0
    };
    let writer_p99_us = if writer_lats_ns.is_empty() {
        0.0
    } else {
        percentile_sorted(&writer_lats_ns, 99.0) as f64 / 1000.0
    };
    ReplicateResult {
        qps: (total_ops_done as f64) / max_elapsed,
        batch_p50_us: percentile_sorted(&all_lats_ns, 50.0) as f64 / 1000.0,
        batch_p99_us: percentile_sorted(&all_lats_ns, 99.0) as f64 / 1000.0,
        reader_qps,
        reader_p99_us,
        writer_qps,
        writer_p99_us,
        overlap_ratio,
        sets_executed: total_sets,
        oom_errors: total_stats.oom_errors,
        other_errors: total_stats.other_errors,
        checksum: total_stats.checksum,
        hot_shard_share: 0.0,
    }
}

/// Runs a complete `SCAN <cursor> MATCH org:0000:* COUNT 100` sweep across all
/// configured shards in parallel, returning total keys/sec, wall latency (ms),
/// and total keys matched.
fn run_prefix_scan_replicate(params: &BenchParams<'_>) -> (f64, f64, u64, u64) {
    let barrier = Arc::new(Barrier::new(params.ports.len()));
    let mut handles = Vec::with_capacity(params.ports.len());
    for &port in params.ports {
        let addr_owned = format!("{}:{port}", params.host);
        let bar = Arc::clone(&barrier);
        handles.push(thread::spawn(move || {
            let mut stream = TcpStream::connect(&addr_owned).expect("connect scan");
            stream.set_nodelay(true).expect("set_nodelay");
            let mut reader = ReplyReader::new();
            let mut cursor = b"0".to_vec();
            let mut cmd = Vec::with_capacity(128);
            let mut keys = 0u64;
            let mut bytes = 0u64;

            bar.wait();
            let t0 = Instant::now();
            loop {
                cmd.clear();
                write!(cmd, "*6\r\n$4\r\nSCAN\r\n${}\r\n", cursor.len()).expect("format SCAN");
                cmd.extend_from_slice(&cursor);
                cmd.extend_from_slice(
                    b"\r\n$5\r\nMATCH\r\n$10\r\norg:0000:*\r\n$5\r\nCOUNT\r\n$3\r\n100\r\n",
                );
                stream.write_all(&cmd).expect("write SCAN");
                let (next_cursor, kcount, kbytes) = reader.read_scan_reply(&mut stream);
                keys += kcount;
                bytes = bytes.wrapping_add(kbytes);
                if next_cursor.as_slice() == b"0" {
                    break;
                }
                cursor = next_cursor;
            }
            (t0.elapsed().as_secs_f64(), keys, bytes)
        }));
    }

    let mut max_secs = 0.0f64;
    let mut total_keys = 0u64;
    let mut total_bytes = 0u64;
    for h in handles {
        let (secs, k, b) = h.join().expect("scan worker panicked");
        if secs > max_secs {
            max_secs = secs;
        }
        total_keys += k;
        total_bytes = total_bytes.wrapping_add(b);
    }
    let keys_per_sec = (total_keys as f64) / max_secs;
    (keys_per_sec, max_secs * 1000.0, total_keys, total_bytes)
}

fn main() {
    let args: Vec<String> = env::args().collect();
    let mut host = "127.0.0.1".to_string();
    let mut ports: Vec<u16> = vec![6379];
    let mut n_keys: u64 = 1_000_000;
    let mut conns: usize = 32;
    let mut reader_conns: usize = 0;
    let mut pipeline: usize = 16;
    let mut total_ops: usize = 3_200_000;
    let mut replicates: usize = 5;
    let mut seed_offset: u64 = 0;
    let mut val_len: usize = 64;
    let mut populate_only = false;
    let mut skip_populate = false;
    let mut allow_errors = false;
    let mut workload = Workload::Read100;
    let mut key_shape = KeyShape::Prefix37;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--host" => {
                i += 1;
                host = args[i].clone();
            }
            "--port" => {
                i += 1;
                ports = vec![args[i].parse().expect("port")];
            }
            "--ports" => {
                i += 1;
                ports = args[i]
                    .split(',')
                    .map(|p| p.trim().parse::<u16>().expect("port in --ports"))
                    .collect();
                assert!(!ports.is_empty(), "--ports must not be empty");
            }
            "--n-keys" => {
                i += 1;
                n_keys = args[i].parse().expect("n-keys");
            }
            "--conns" => {
                i += 1;
                conns = args[i].parse().expect("conns");
            }
            "--reader-conns" => {
                i += 1;
                reader_conns = args[i].parse().expect("reader-conns");
            }
            "--key-shape" => {
                i += 1;
                key_shape = KeyShape::parse(&args[i]);
            }
            "--pipeline" => {
                i += 1;
                pipeline = args[i].parse().expect("pipeline");
            }
            "--total-ops" => {
                i += 1;
                total_ops = args[i].parse().expect("total-ops");
            }
            "--replicates" => {
                i += 1;
                replicates = args[i].parse().expect("replicates");
            }
            "--seed-offset" => {
                i += 1;
                seed_offset = args[i].parse().expect("seed-offset");
            }
            "--value-bytes" => {
                i += 1;
                val_len = args[i].parse().expect("value-bytes");
            }
            "--populate-only" => populate_only = true,
            "--skip-populate" => skip_populate = true,
            "--allow-errors" => allow_errors = true,
            "--workload" => {
                i += 1;
                workload = Workload::parse(&args[i]);
            }
            other => panic!("unknown argument: {other}"),
        }
        i += 1;
    }

    assert!(
        reader_conns < conns,
        "--reader-conns ({reader_conns}) must be less than --conns ({conns})"
    );
    let load_before = read_loadavg_1m().unwrap_or(-1.0);
    if populate_only {
        let pop_secs = populate(&host, &ports, n_keys, conns, val_len, key_shape);
        let load_after = read_loadavg_1m().unwrap_or(-1.0);
        println!(
            "{{\"n_keys\":{n_keys},\"key_shape\":\"{}\",\"shards\":{},\"value_bytes\":{val_len},\"populate_secs\":{pop_secs:.3},\"loadavg_before\":{load_before:.2},\"loadavg_after\":{load_after:.2}}}",
            key_shape.name(),
            ports.len()
        );
        return;
    }

    if !skip_populate {
        let pop_secs = populate(&host, &ports, n_keys, conns, val_len, key_shape);
        assert!(
            pop_secs >= 0.0,
            "populate elapsed time must be non-negative"
        );
    }

    let params = BenchParams {
        host: &host,
        ports: &ports,
        n_keys,
        conns,
        reader_conns,
        pipeline,
        total_ops,
        val_len,
        key_shape,
    };

    if workload == Workload::PrefixScan {
        let mut sweep_ms = Vec::with_capacity(replicates);
        let mut kps = Vec::with_capacity(replicates);
        let mut total_keys = 0u64;
        let mut checksum = 0u64;
        // 1 warmup sweep
        let warmup = run_prefix_scan_replicate(&params);
        assert!(warmup.2 > 0, "warmup prefix scan matched zero keys");
        for _ in 0..replicates {
            let (keys_per_sec, ms, keys, bytes) = run_prefix_scan_replicate(&params);
            kps.push(keys_per_sec);
            sweep_ms.push(ms);
            total_keys = keys;
            checksum = checksum.wrapping_add(bytes);
        }
        let load_after = read_loadavg_1m().unwrap_or(-1.0);
        let ms_ci = bca_ci_95(&sweep_ms, 2_000, 0xA11CE);
        let kps_ci = bca_ci_95(&kps, 2_000, 0xB0B0);
        println!(
            "{{\"workload\":\"prefix_scan\",\"n_keys\":{n_keys},\"shards\":{},\"replicates\":{replicates},\"keys_matched\":{total_keys},\"sweep_ms_mean\":{:.3},\"sweep_ms_ci95_lo\":{:.3},\"sweep_ms_ci95_hi\":{:.3},\"keys_per_sec_mean\":{:.1},\"keys_per_sec_ci95_lo\":{:.1},\"keys_per_sec_ci95_hi\":{:.1},\"replicates_ms\":{sweep_ms:?},\"loadavg_before\":{load_before:.2},\"loadavg_after\":{load_after:.2},\"checksum\":{checksum}}}",
            ports.len(),
            ms_ci.mean,
            ms_ci.ci_low,
            ms_ci.ci_high,
            kps_ci.mean,
            kps_ci.ci_low,
            kps_ci.ci_high
        );
        return;
    }

    let (write_pct, zipf, is_evict_steady) = match workload {
        Workload::Read100 => (0, None, false),
        Workload::Rw95 => (5, None, false),
        Workload::Rw95Zipf => (5, Some(Zipfian::new(n_keys, 0.99)), false),
        Workload::Rw50 => (50, None, false),
        Workload::EvictSteady => (100, None, true),
        Workload::PrefixScan => unreachable!(),
    };

    let ops_per_rep_stride =
        ((total_ops / conns).max(pipeline) / pipeline * pipeline * conns) as u64;
    let evict_id_base = if is_evict_steady { n_keys } else { 0 };
    let evict_id_stride = if is_evict_steady {
        ops_per_rep_stride
    } else {
        0
    };
    let max_key_id = if is_evict_steady {
        n_keys + ((replicates as u64) + 1) * ops_per_rep_stride
    } else {
        n_keys.saturating_sub(1)
    };
    validate_max_key_id(key_shape, max_key_id).expect("invalid key ID range for key shape");

    let warmup_evict_base = is_evict_steady.then_some(n_keys);

    // 1 warmup replicate (not recorded)
    let warmup = run_point_replicate(&params, write_pct, zipf, warmup_evict_base, 0x9999_0000);
    assert!(warmup.qps > 0.0, "warmup replicate recorded zero QPS");
    let warmup_errors = warmup.oom_errors + warmup.other_errors;
    if !allow_errors {
        assert_eq!(
            warmup_errors, 0,
            "warmup replicate received {warmup_errors} error replies (oom={}, other={}); pass --allow-errors if expected",
            warmup.oom_errors, warmup.other_errors
        );
    }

    let mut qps_samples = Vec::with_capacity(replicates);
    let mut p50_samples = Vec::with_capacity(replicates);
    let mut p99_samples = Vec::with_capacity(replicates);
    let mut reader_qps_samples = Vec::with_capacity(replicates);
    let mut reader_p99_samples = Vec::with_capacity(replicates);
    let mut writer_qps_samples = Vec::with_capacity(replicates);
    let mut writer_p99_samples = Vec::with_capacity(replicates);
    let mut overlap_samples = Vec::with_capacity(replicates);
    let mut hot_share_sum = 0.0f64;
    let mut timed_sets_executed = 0u64;
    let mut timed_oom_errors = 0u64;
    let mut timed_other_errors = 0u64;
    let mut checksum = 0u64;
    for r in 0..replicates {
        let rep_evict_base =
            is_evict_steady.then_some(n_keys + ((r as u64) + 1) * ops_per_rep_stride);
        let res = run_point_replicate(
            &params,
            write_pct,
            zipf,
            rep_evict_base,
            0xCAFE_BABE_0000_0000u64 ^ ((seed_offset + r as u64 + 1) * 0x517c_c1b7_2722_0a95),
        );
        if !allow_errors {
            let rep_errs = res.oom_errors + res.other_errors;
            assert_eq!(
                rep_errs, 0,
                "replicate {r} received {rep_errs} error replies (oom={}, other={}); pass --allow-errors if expected",
                res.oom_errors, res.other_errors
            );
        }
        qps_samples.push(res.qps);
        p50_samples.push(res.batch_p50_us);
        p99_samples.push(res.batch_p99_us);
        reader_qps_samples.push(res.reader_qps);
        reader_p99_samples.push(res.reader_p99_us);
        writer_qps_samples.push(res.writer_qps);
        writer_p99_samples.push(res.writer_p99_us);
        overlap_samples.push(res.overlap_ratio);
        hot_share_sum += res.hot_shard_share;
        timed_sets_executed += res.sets_executed;
        timed_oom_errors += res.oom_errors;
        timed_other_errors += res.other_errors;
        checksum = checksum.wrapping_add(res.checksum);
    }
    let rep_f = (replicates.max(1)) as f64;
    let hot_shard_share = hot_share_sum / rep_f;
    let reader_qps_mean = reader_qps_samples.iter().sum::<f64>() / rep_f;
    let reader_p99_us_mean = reader_p99_samples.iter().sum::<f64>() / rep_f;
    let writer_qps_mean = writer_qps_samples.iter().sum::<f64>() / rep_f;
    let writer_p99_us_mean = writer_p99_samples.iter().sum::<f64>() / rep_f;
    let overlap_ratio_mean = overlap_samples.iter().sum::<f64>() / rep_f;
    let total_sets_executed = warmup.sets_executed + timed_sets_executed;
    let timed_error_replies = timed_oom_errors + timed_other_errors;
    let load_after = read_loadavg_1m().unwrap_or(-1.0);
    let qps_ci = bca_ci_95(&qps_samples, 2_000, 0x1234_5678);
    let p50_ci = bca_ci_95(&p50_samples, 2_000, 0x2345_6789);
    let p99_ci = bca_ci_95(&p99_samples, 2_000, 0x3456_789A);

    println!(
        "{{\"workload\":\"{}\",\"key_shape\":\"{}\",\"n_keys\":{n_keys},\"shards\":{},\"conns\":{conns},\"reader_conns\":{reader_conns},\"pipeline\":{pipeline},\"total_ops\":{total_ops},\"replicates\":{replicates},\"value_bytes\":{val_len},\"evict_id_base\":{evict_id_base},\"evict_id_stride\":{evict_id_stride},\"timed_sets_executed\":{timed_sets_executed},\"total_sets_executed\":{total_sets_executed},\"error_replies\":{timed_error_replies},\"oom_errors\":{timed_oom_errors},\"other_errors\":{timed_other_errors},\"overlap_ratio_mean\":{overlap_ratio_mean:.4},\"hot_shard_share\":{hot_shard_share:.4},\"qps_mean\":{:.1},\"qps_ci95_lo\":{:.1},\"qps_ci95_hi\":{:.1},\"batch_p50_us_mean\":{:.2},\"batch_p99_us_mean\":{:.2},\"batch_p99_us_ci95_lo\":{:.2},\"batch_p99_us_ci95_hi\":{:.2},\"reader_qps_mean\":{reader_qps_mean:.1},\"reader_p99_us_mean\":{reader_p99_us_mean:.2},\"writer_qps_mean\":{writer_qps_mean:.1},\"writer_p99_us_mean\":{writer_p99_us_mean:.2},\"replicates_qps\":{qps_samples:?},\"replicates_p50_us\":{p50_samples:?},\"replicates_p99_us\":{p99_samples:?},\"replicates_reader_qps\":{reader_qps_samples:?},\"replicates_reader_p99_us\":{reader_p99_samples:?},\"replicates_writer_qps\":{writer_qps_samples:?},\"replicates_writer_p99_us\":{writer_p99_samples:?},\"replicates_overlap_ratio\":{overlap_samples:?},\"loadavg_before\":{load_before:.2},\"loadavg_after\":{load_after:.2},\"checksum\":{checksum}}}",
        workload.name(),
        key_shape.name(),
        ports.len(),
        qps_ci.mean,
        qps_ci.ci_low,
        qps_ci.ci_high,
        p50_ci.mean,
        p99_ci.mean,
        p99_ci.ci_low,
        p99_ci.ci_high
    );
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;
    use std::sync::atomic::AtomicU64;

    #[test]
    fn key_shapes_have_exact_byte_lengths_and_distinct_ids() {
        let mut a = Vec::new();
        let mut b = Vec::new();
        for (shape, expected_len) in [
            (KeyShape::Prefix37, 37usize),
            (KeyShape::Seq8, 8usize),
            (KeyShape::Seq16, 16usize),
            (KeyShape::Seq24, 24usize),
        ] {
            assert_eq!(KeyShape::parse(shape.name()), shape);
            format_key_shape(shape, 42, &mut a);
            format_key_shape(shape, 43, &mut b);
            assert_eq!(a.len(), expected_len, "shape {shape:?} len mismatch");
            assert_eq!(b.len(), expected_len, "shape {shape:?} len mismatch");
            assert_ne!(a, b, "shape {shape:?} collided on distinct IDs");
        }
        assert_eq!(Workload::parse("evict_steady"), Workload::EvictSteady);
    }

    #[test]
    fn validate_max_key_id_rejects_8_digit_wrap() {
        assert!(validate_max_key_id(KeyShape::Prefix37, 99_999_999).is_ok());
        assert!(validate_max_key_id(KeyShape::Prefix37, 100_000_000).is_err());
        assert!(validate_max_key_id(KeyShape::Seq8, 99_999_999).is_ok());
        assert!(validate_max_key_id(KeyShape::Seq8, 100_000_000).is_err());
        assert!(validate_max_key_id(KeyShape::Seq16, 100_000_000).is_ok());
        assert!(validate_max_key_id(KeyShape::Seq24, 100_000_000).is_ok());
    }

    #[test]
    fn reply_reader_counts_oom_and_other_error_prefixes() {
        let wire = b"+OK\r\n$3\r\nfoo\r\n-OOM command not allowed\r\n-ERR syntax error\r\n$-1\r\n";
        let mut cursor = Cursor::new(&wire[..]);
        let mut reader = ReplyReader::new();
        let stats = reader.read_n_replies_from(&mut cursor, 5);
        assert_eq!(stats.oom_errors, 1);
        assert_eq!(stats.other_errors, 1);
        assert_eq!(stats.total_errors(), 2);
        assert!(stats.checksum > 0);
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum SlowSide {
        Writer,
        Reader,
    }

    struct HandshakeState {
        slow_started: bool,
        fast_conn_closed: bool,
        timed_out: bool,
    }

    struct StopFlagRunOutcome {
        get_count: u64,
        set_count: u64,
        timed_out: bool,
        res: ReplicateResult,
    }

    fn read_resp_command(reader: &mut std::io::BufReader<TcpStream>) -> Option<&'static str> {
        use std::io::BufRead;

        let mut header = String::new();
        let n = reader
            .read_line(&mut header)
            .expect("read RESP array header");
        if n == 0 {
            return None;
        }
        assert!(
            header.starts_with('*'),
            "expected RESP array header, got {header:?}"
        );
        let argc: usize = header[1..].trim().parse().expect("parse RESP array length");
        assert!(argc >= 1, "expected non-empty RESP command");

        let mut cmd_name: Option<&'static str> = None;
        let mut len_line = String::new();
        let mut payload = Vec::new();
        for arg_idx in 0..argc {
            len_line.clear();
            let ln = reader
                .read_line(&mut len_line)
                .expect("read RESP bulk length");
            assert!(ln > 0, "unexpected EOF reading RESP bulk length");
            assert!(
                len_line.starts_with('$'),
                "expected RESP bulk header, got {len_line:?}"
            );
            let bulk_len: usize = len_line[1..]
                .trim()
                .parse()
                .expect("parse RESP bulk length");
            payload.resize(bulk_len + 2, 0);
            reader
                .read_exact(&mut payload)
                .expect("read RESP bulk payload");
            if arg_idx == 0 {
                cmd_name = match &payload[..bulk_len] {
                    b"GET" => Some("GET"),
                    b"SET" => Some("SET"),
                    other => panic!("unexpected command in stub server: {other:?}"),
                };
            }
        }
        cmd_name
    }

    fn run_stop_flag_handshake_test(slow_side: SlowSide, quota: u64) -> StopFlagRunOutcome {
        use std::io::BufReader;
        use std::net::TcpListener;
        use std::sync::{Condvar, Mutex};
        use std::time::Duration;

        const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

        let listener = TcpListener::bind("127.0.0.1:0").expect("bind stub listener");
        let port = listener.local_addr().expect("listener local_addr").port();

        let handshake = Arc::new((
            Mutex::new(HandshakeState {
                slow_started: false,
                fast_conn_closed: false,
                timed_out: false,
            }),
            Condvar::new(),
        ));
        let get_count = Arc::new(AtomicU64::new(0));
        let set_count = Arc::new(AtomicU64::new(0));

        let hs_srv = Arc::clone(&handshake);
        let gets_srv = Arc::clone(&get_count);
        let sets_srv = Arc::clone(&set_count);
        let srv_handle = thread::spawn(move || {
            listener
                .set_nonblocking(true)
                .expect("set_nonblocking listener");
            let accept_deadline = Instant::now() + HANDSHAKE_TIMEOUT;
            let mut conns = Vec::with_capacity(2);
            while conns.len() < 2 {
                match listener.accept() {
                    Ok((stream, _)) => {
                        stream.set_nonblocking(false).expect("blocking stream");
                        stream.set_nodelay(true).expect("set_nodelay");
                        stream
                            .set_read_timeout(Some(HANDSHAKE_TIMEOUT))
                            .expect("set_read_timeout");
                        let hs = Arc::clone(&hs_srv);
                        let gets = Arc::clone(&gets_srv);
                        let sets = Arc::clone(&sets_srv);
                        conns.push(thread::spawn(move || {
                            let mut writer = stream.try_clone().expect("clone stream for write");
                            let mut reader = BufReader::new(stream);
                            let mut local_fast = 0u64;
                            let mut local_slow = 0u64;
                            let mut served_fast = false;

                            let (fast_cmd, slow_cmd) = match slow_side {
                                SlowSide::Writer => ("GET", "SET"),
                                SlowSide::Reader => ("SET", "GET"),
                            };

                            while let Some(cmd) = read_resp_command(&mut reader) {
                                if cmd == fast_cmd {
                                    served_fast = true;
                                    local_fast += 1;
                                    if cmd == "GET" {
                                        gets.fetch_add(1, Ordering::Relaxed);
                                    } else {
                                        sets.fetch_add(1, Ordering::Relaxed);
                                    }
                                    if local_fast == quota {
                                        let (lock, cvar) = &*hs;
                                        let guard = lock.lock().expect("lock handshake");
                                        let (mut guard, _) = cvar
                                            .wait_timeout_while(guard, HANDSHAKE_TIMEOUT, |s| {
                                                !s.slow_started
                                            })
                                            .expect("wait slow_started");
                                        if !guard.slow_started {
                                            guard.timed_out = true;
                                        }
                                    }
                                } else if cmd == slow_cmd {
                                    local_slow += 1;
                                    if cmd == "GET" {
                                        gets.fetch_add(1, Ordering::Relaxed);
                                    } else {
                                        sets.fetch_add(1, Ordering::Relaxed);
                                    }
                                    if local_slow == 1 {
                                        let (lock, cvar) = &*hs;
                                        let mut guard = lock.lock().expect("lock handshake");
                                        guard.slow_started = true;
                                        cvar.notify_all();
                                        let (mut guard, _) = cvar
                                            .wait_timeout_while(guard, HANDSHAKE_TIMEOUT, |s| {
                                                !s.fast_conn_closed
                                            })
                                            .expect("wait fast_conn_closed");
                                        if !guard.fast_conn_closed {
                                            guard.timed_out = true;
                                        }
                                    }
                                }

                                let reply: &[u8] = if cmd == "SET" {
                                    b"+OK\r\n"
                                } else {
                                    b"$2\r\nok\r\n"
                                };
                                if writer.write_all(reply).is_err() {
                                    break;
                                }
                            }

                            if served_fast {
                                let (lock, cvar) = &*hs;
                                let mut guard = lock.lock().expect("lock handshake on fast EOF");
                                guard.fast_conn_closed = true;
                                cvar.notify_all();
                            }
                        }));
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        if Instant::now() >= accept_deadline {
                            let (lock, cvar) = &*hs_srv;
                            let mut guard = lock.lock().expect("lock handshake on accept timeout");
                            guard.timed_out = true;
                            guard.slow_started = true;
                            guard.fast_conn_closed = true;
                            cvar.notify_all();
                            break;
                        }
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(err) => panic!("stub accept failed: {err}"),
                }
            }
            for c in conns {
                c.join().expect("stub connection thread panicked");
            }
        });

        let params = BenchParams {
            host: "127.0.0.1",
            ports: &[port],
            n_keys: 64,
            conns: 2,
            reader_conns: 1,
            pipeline: 1,
            total_ops: (quota * 2) as usize,
            val_len: 8,
            key_shape: KeyShape::Seq8,
        };
        let res = run_point_replicate(&params, 100, None, None, 0x1234);
        srv_handle.join().expect("stub server thread panicked");

        let timed_out = handshake.0.lock().expect("lock handshake").timed_out;
        StopFlagRunOutcome {
            get_count: get_count.load(Ordering::Relaxed),
            set_count: set_count.load(Ordering::Relaxed),
            timed_out,
            res,
        }
    }

    #[test]
    fn reader_mix_stop_flag_halts_slower_writers_for_high_overlap() {
        let quota = 20u64;
        let out = run_stop_flag_handshake_test(SlowSide::Writer, quota);

        assert!(
            !out.timed_out,
            "deterministic stop-flag handshake timed out"
        );
        assert_eq!(
            out.get_count, quota,
            "fast reader must complete its full quota"
        );
        assert!(
            out.set_count >= 1 && out.set_count < quota,
            "stop flag must halt slower writer before full quota (got {}/{quota})",
            out.set_count
        );
        assert_eq!(
            out.res.sets_executed, out.set_count,
            "reported sets_executed must match server-observed SET count"
        );
        assert!(out.res.reader_qps > 0.0);
        assert!(out.res.writer_qps > 0.0);
        assert!(
            out.res.overlap_ratio.is_finite() && (0.0..=1.0).contains(&out.res.overlap_ratio),
            "overlap_ratio must be finite and in [0, 1], got {}",
            out.res.overlap_ratio
        );
    }

    #[test]
    fn reader_mix_stop_flag_halts_slower_readers() {
        let quota = 20u64;
        let out = run_stop_flag_handshake_test(SlowSide::Reader, quota);

        assert!(
            !out.timed_out,
            "deterministic stop-flag handshake timed out"
        );
        assert_eq!(
            out.set_count, quota,
            "fast writer must complete its full quota"
        );
        assert_eq!(
            out.res.sets_executed, quota,
            "reported sets_executed must match full writer quota"
        );
        assert!(
            out.get_count >= 1 && out.get_count < quota,
            "stop flag must halt slower reader before full quota (got {}/{quota})",
            out.get_count
        );
        assert!(out.res.reader_qps > 0.0);
        assert!(out.res.writer_qps > 0.0);
        assert!(
            out.res.overlap_ratio.is_finite() && (0.0..=1.0).contains(&out.res.overlap_ratio),
            "overlap_ratio must be finite and in [0, 1], got {}",
            out.res.overlap_ratio
        );
    }
}
