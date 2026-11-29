//! Bounded server-wide cursor table mapping numeric `u64` (`< 2^63`) wire IDs
//! to ordered radix-trie key bookmarks for `SCAN` and `HSCAN` (`docs/PRD.md`
//! §3.4, Issue `#111`).
//!
//! Entries store owned `Vec<u8>` bookmarks — never reclamation epoch pins
//! (`AGENTS.md` §2.5).

use std::collections::hash_map::RandomState;
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::hash::BuildHasher;

/// Error returned when a client supplies an invalid, unknown, evicted, or
/// wrong-namespace `SCAN`/`HSCAN` cursor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidCursor;

impl fmt::Display for InvalidCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid cursor")
    }
}

impl std::error::Error for InvalidCursor {}

/// Maximum numeric cursor ID (`2^63 - 1`), fitting in signed 64-bit integers.
pub const MAX_CURSOR_ID: u64 = (1u64 << 63) - 1;

/// Default global cap on stored cursor entries (`~8,192` concurrent scans at
/// 2 entries per active scan).
pub const DEFAULT_MAX_ENTRIES: usize = 16_384;

/// Default global cap on accounted bookmark + namespace-key bytes (`16 MiB`).
pub const DEFAULT_MAX_BYTES: usize = 16 * 1024 * 1024;

/// Default per-connection cap on stored cursor entries.
pub const DEFAULT_MAX_ENTRIES_PER_CONN: usize = 256;

/// Default per-connection cap on accounted bookmark + namespace-key bytes (`1 MiB`).
pub const DEFAULT_MAX_BYTES_PER_CONN: usize = 1024 * 1024;

/// Default maximum accounted bytes for a single cursor entry (`1 MiB`).
/// Bookmarks exceeding this limit fall back to the legacy `1:<hex>` wire format.
pub const DEFAULT_MAX_ENTRY_BYTES: usize = 1024 * 1024;

/// Namespace isolating `SCAN` cursors from `HSCAN <key>` cursors.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CursorNamespace {
    /// Keyspace-wide `SCAN`.
    Scan,
    /// Hash-specific `HSCAN <key>`.
    HScan {
        /// The hash key being scanned.
        key: Vec<u8>,
    },
}

impl CursorNamespace {
    #[inline]
    fn key_len(&self) -> usize {
        match self {
            Self::Scan => 0,
            Self::HScan { key } => key.len(),
        }
    }
}

/// Decoded wire cursor supplied by a client to `SCAN` or `HSCAN`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InputCursor {
    /// `"0"` — start a new scan.
    Start,
    /// Numeric `u64` cursor ID (`0 < id <= MAX_CURSOR_ID`) resolved in [`CursorTable`].
    Numeric(u64),
    /// Legacy `"1:<hex>"` stateless bookmark accepted for backwards compatibility.
    Legacy(Vec<u8>),
}

/// Parses a wire cursor argument (`"0"`, decimal `0 < id <= 2^63 - 1`, or legacy
/// `"1:<hex>"`).
///
/// # Errors
/// Returns [`InvalidCursor`] for malformed, negative, zero-padded non-`"0"`,
/// overflow (`>= 2^63`), or invalid-hex cursor strings.
pub fn parse_input_cursor(raw: &[u8]) -> Result<InputCursor, InvalidCursor> {
    if raw == b"0" {
        return Ok(InputCursor::Start);
    }
    if let Some(hex) = raw.strip_prefix(b"1:") {
        if (hex.len() & 1) != 0 {
            return Err(InvalidCursor);
        }
        let mut out = Vec::with_capacity(hex.len() / 2);
        let mut i = 0;
        while i < hex.len() {
            let hi = hex_nibble(hex[i])?;
            let lo = hex_nibble(hex[i + 1])?;
            out.push((hi << 4) | lo);
            i += 2;
        }
        return Ok(InputCursor::Legacy(out));
    }
    if raw.is_empty() || raw[0] == b'0' {
        return Err(InvalidCursor);
    }
    let mut id: u64 = 0;
    for &b in raw {
        if !b.is_ascii_digit() {
            return Err(InvalidCursor);
        }
        let d = u64::from(b - b'0');
        id = id
            .checked_mul(10)
            .and_then(|v| v.checked_add(d))
            .ok_or(InvalidCursor)?;
        if id > MAX_CURSOR_ID {
            return Err(InvalidCursor);
        }
    }
    if id == 0 {
        return Err(InvalidCursor);
    }
    Ok(InputCursor::Numeric(id))
}

/// Encodes a raw bookmark into the legacy `"1:<hex>"` format (used for the
/// `> 1 MiB` oversized-bookmark fallback).
#[must_use]
pub fn encode_legacy_cursor(bookmark: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut s = String::with_capacity(2 + bookmark.len() * 2);
    s.push_str("1:");
    for &b in bookmark {
        s.push(HEX[(b >> 4) as usize] as char);
        s.push(HEX[(b & 0x0f) as usize] as char);
    }
    s
}

#[inline]
fn hex_nibble(b: u8) -> Result<u8, InvalidCursor> {
    match b {
        b'0'..=b'9' => Ok(b - b'0'),
        b'a'..=b'f' => Ok(b - b'a' + 10),
        b'A'..=b'F' => Ok(b - b'A' + 10),
        _ => Err(InvalidCursor),
    }
}

#[inline]
fn entry_byte_len(ns: &CursorNamespace, bookmark: &[u8]) -> usize {
    ns.key_len().saturating_add(bookmark.len())
}

struct CursorEntry {
    namespace: CursorNamespace,
    bookmark: Vec<u8>,
    parent_id: Option<u64>,
    owner_conn_id: u64,
    byte_len: usize,
    touch_gen: u64,
}

#[derive(Default)]
struct ConnQuotaState {
    entries: usize,
    bytes: usize,
    /// FIFO/LRU order of entry IDs owned by this connection (lazy deletion).
    queue: VecDeque<u64>,
}

/// Bounded server-wide table mapping unguessable 63-bit numeric cursor IDs to
/// immutable ordered key bookmarks.
///
/// Design invariants (Issue `#111`):
/// - Each advancing scan retains at most 2 entries (current and previous, for
///   one-retry idempotency) via grandparent pruning.
/// - Per-connection caps evict that connection's oldest entries first.
/// - Global entry and byte caps evict least-recently-used entries across all
///   connections.
/// - Closing a TCP connection does not delete its entries, allowing pooled
///   connections and reconnects to resume cleanly.
pub struct CursorTable {
    entries: HashMap<u64, CursorEntry>,
    per_conn: HashMap<u64, ConnQuotaState>,
    /// Global LRU queue of `(cursor_id, touch_gen)` pairs (lazy deletion).
    lru: VecDeque<(u64, u64)>,
    total_bytes: usize,
    touch_clock: u64,
    seq: u64,
    random_state: RandomState,
    max_entries: usize,
    max_bytes: usize,
    max_entries_per_conn: usize,
    max_bytes_per_conn: usize,
    max_entry_bytes: usize,
}

impl Default for CursorTable {
    fn default() -> Self {
        Self::new()
    }
}

impl CursorTable {
    /// Creates a new [`CursorTable`] with the production limits (`16,384`
    /// entries / `16 MiB` global, `256` entries / `1 MiB` per connection,
    /// `1 MiB` per entry).
    #[must_use]
    pub fn new() -> Self {
        Self::with_limits(
            DEFAULT_MAX_ENTRIES,
            DEFAULT_MAX_BYTES,
            DEFAULT_MAX_ENTRIES_PER_CONN,
            DEFAULT_MAX_BYTES_PER_CONN,
            DEFAULT_MAX_ENTRY_BYTES,
        )
    }

    /// Creates a new [`CursorTable`] with explicit caps (primarily for unit
    /// tests exercising overflow and eviction invariants).
    #[must_use]
    pub fn with_limits(
        max_entries: usize,
        max_bytes: usize,
        max_entries_per_conn: usize,
        max_bytes_per_conn: usize,
        max_entry_bytes: usize,
    ) -> Self {
        Self {
            entries: HashMap::new(),
            per_conn: HashMap::new(),
            lru: VecDeque::new(),
            total_bytes: 0,
            touch_clock: 0,
            seq: 0,
            random_state: RandomState::new(),
            max_entries,
            max_bytes,
            max_entries_per_conn,
            max_bytes_per_conn,
            max_entry_bytes,
        }
    }

    /// Number of live cursor entries currently stored.
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` when no cursor entries are stored.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Total accounted bytes across all live cursor entries.
    #[must_use]
    pub const fn total_bytes(&self) -> usize {
        self.total_bytes
    }

    /// Number of live cursor entries currently owned by `conn_id`.
    #[must_use]
    pub fn conn_entries(&self, conn_id: u64) -> usize {
        self.per_conn.get(&conn_id).map_or(0, |c| c.entries)
    }

    /// Accounted bytes currently owned by `conn_id`.
    #[must_use]
    pub fn conn_bytes(&self, conn_id: u64) -> usize {
        self.per_conn.get(&conn_id).map_or(0, |c| c.bytes)
    }

    /// Number of connections with non-zero cursor quota state.
    #[must_use]
    pub fn tracked_conns(&self) -> usize {
        self.per_conn.len()
    }

    /// Resolves a numeric cursor ID in `expected_ns`, refreshing its LRU
    /// recency and returning a clone of its immutable bookmark.
    ///
    /// # Errors
    /// Returns [`InvalidCursor`] if `id` is unknown, evicted, or belongs to a
    /// different namespace or hash key.
    pub fn resolve(
        &mut self,
        id: u64,
        expected_ns: &CursorNamespace,
    ) -> Result<Vec<u8>, InvalidCursor> {
        let Some(entry) = self.entries.get_mut(&id) else {
            return Err(InvalidCursor);
        };
        if entry.namespace != *expected_ns {
            return Err(InvalidCursor);
        }
        self.touch_clock = self.touch_clock.wrapping_add(1);
        entry.touch_gen = self.touch_clock;
        let bookmark = entry.bookmark.clone();
        self.lru.push_back((id, self.touch_clock));
        self.maybe_compact_lru();
        Ok(bookmark)
    }

    /// Advances a scan after fetching one engine page, returning the wire
    /// cursor string (`"0"`, decimal `u64 < 2^63`, or legacy `"1:<hex>"` on
    /// oversized bookmarks).
    ///
    /// - When `next_bookmark` is `None` (scan complete), removes
    ///   `prev_cursor_id` and its `parent_id` immediately and returns `"0"`.
    ///   Consequently, a lost reply to the final page cannot be retried
    ///   (retrying `prev_cursor_id` returns `-ERR invalid cursor` so the client
    ///   restarts cleanly from `"0"`).
    /// - When `next_bookmark` is `Some(bookmark)`, prunes the grandparent
    ///   (`prev_cursor_id`'s `parent_id`), enforces per-connection then global
    ///   caps, inserts a fresh immutable entry owned by `conn_id`, and returns
    ///   its decimal ID. If the payload (`bookmark.len() + namespace_key.len()`)
    ///   exceeds `max_entry_bytes`, returns `"1:<hex>"` instead; in that
    ///   fallback case `prev_cursor_id` remains in the table until LRU
    ///   eviction (while its grandparent is still pruned).
    /// - `total_bytes` and `conn_bytes` account for variable payload bytes
    ///   (`bookmark.len() + namespace_key.len()`); fixed struct overhead is
    ///   independently bounded by `max_entries` (`16,384` entries).
    pub fn advance(
        &mut self,
        conn_id: u64,
        namespace: CursorNamespace,
        prev_cursor_id: Option<u64>,
        next_bookmark: Option<Vec<u8>>,
    ) -> String {
        let Some(bookmark) = next_bookmark else {
            if let Some(prev_id) = prev_cursor_id {
                let grandparent = self.entries.get(&prev_id).and_then(|e| e.parent_id);
                self.remove_entry(prev_id);
                if let Some(gp) = grandparent {
                    self.remove_entry(gp);
                }
            }
            return "0".to_string();
        };

        // Prune grandparent so an advancing scan keeps at most 2 entries
        // (current + previous, preserving one-retry idempotency).
        if let Some(prev_id) = prev_cursor_id
            && let Some(gp) = self.entries.get(&prev_id).and_then(|e| e.parent_id)
        {
            self.remove_entry(gp);
        }

        let new_bytes = entry_byte_len(&namespace, &bookmark);
        if new_bytes > self.max_entry_bytes
            || new_bytes > self.max_bytes_per_conn
            || new_bytes > self.max_bytes
            || self.max_entries == 0
            || self.max_entries_per_conn == 0
        {
            return encode_legacy_cursor(&bookmark);
        }

        // Enforce per-connection quota first, evicting only this connection's
        // oldest entries before touching the global LRU.
        while self.conn_would_exceed(conn_id, new_bytes) {
            if !self.evict_oldest_for_conn(conn_id) {
                break;
            }
        }

        // Enforce global entry and byte caps via global LRU.
        while self.entries.len() + 1 > self.max_entries
            || self.total_bytes.saturating_add(new_bytes) > self.max_bytes
        {
            if !self.evict_global_lru() {
                break;
            }
        }

        let next_id = self.allocate_id();
        self.touch_clock = self.touch_clock.wrapping_add(1);
        let gen_now = self.touch_clock;

        self.entries.insert(
            next_id,
            CursorEntry {
                namespace,
                bookmark,
                parent_id: prev_cursor_id,
                owner_conn_id: conn_id,
                byte_len: new_bytes,
                touch_gen: gen_now,
            },
        );
        self.total_bytes += new_bytes;
        self.lru.push_back((next_id, gen_now));

        let cstate = self.per_conn.entry(conn_id).or_default();
        cstate.entries += 1;
        cstate.bytes += new_bytes;
        cstate.queue.push_back(next_id);
        if cstate.queue.len() > cstate.entries.saturating_mul(4).max(64) {
            let entries = &self.entries;
            cstate
                .queue
                .retain(|id| entries.get(id).is_some_and(|e| e.owner_conn_id == conn_id));
        }

        self.maybe_compact_lru();
        next_id.to_string()
    }

    #[inline]
    fn conn_would_exceed(&self, conn_id: u64, add_bytes: usize) -> bool {
        self.per_conn.get(&conn_id).is_some_and(|c| {
            c.entries + 1 > self.max_entries_per_conn
                || c.bytes.saturating_add(add_bytes) > self.max_bytes_per_conn
        })
    }

    fn evict_oldest_for_conn(&mut self, conn_id: u64) -> bool {
        loop {
            let Some(cid) = self
                .per_conn
                .get_mut(&conn_id)
                .and_then(|c| c.queue.pop_front())
            else {
                return false;
            };
            if self
                .entries
                .get(&cid)
                .is_some_and(|e| e.owner_conn_id == conn_id)
            {
                self.remove_entry(cid);
                return true;
            }
        }
    }

    fn evict_global_lru(&mut self) -> bool {
        while let Some((id, gen_recorded)) = self.lru.pop_front() {
            if self
                .entries
                .get(&id)
                .is_some_and(|e| e.touch_gen == gen_recorded)
            {
                self.remove_entry(id);
                return true;
            }
        }
        false
    }

    fn remove_entry(&mut self, id: u64) {
        let Some(entry) = self.entries.remove(&id) else {
            return;
        };
        self.total_bytes = self.total_bytes.saturating_sub(entry.byte_len);
        if let Some(cstate) = self.per_conn.get_mut(&entry.owner_conn_id) {
            cstate.entries = cstate.entries.saturating_sub(1);
            cstate.bytes = cstate.bytes.saturating_sub(entry.byte_len);
            if cstate.entries == 0 {
                self.per_conn.remove(&entry.owner_conn_id);
            }
        }
    }

    fn maybe_compact_lru(&mut self) {
        if self.lru.len() > self.entries.len().saturating_mul(4).max(256) {
            let entries = &self.entries;
            self.lru
                .retain(|&(id, g)| entries.get(&id).is_some_and(|e| e.touch_gen == g));
        }
    }

    fn allocate_id(&mut self) -> u64 {
        loop {
            self.seq = self.seq.wrapping_add(1);
            let candidate = self.random_state.hash_one(self.seq) & MAX_CURSOR_ID;
            if candidate != 0 && !self.entries.contains_key(&candidate) {
                return candidate;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fast_client_scanning_20k_pages_never_evicts_other_client_idle_cursor() {
        let mut table = CursorTable::new();
        // Client 1 starts an idle scan.
        let idle_str = table.advance(1, CursorNamespace::Scan, None, Some(b"idle:k0".to_vec()));
        let idle_id: u64 = idle_str.parse().unwrap();

        // Client 2 scans 20,000 pages (> DEFAULT_MAX_ENTRIES = 16,384).
        let mut cur: Option<u64> = None;
        for i in 0..20_000u64 {
            let bm = format!("fast:{i:08}").into_bytes();
            let next_str = table.advance(2, CursorNamespace::Scan, cur, Some(bm));
            let next_id: u64 = next_str.parse().unwrap();
            assert!(next_id > 0 && next_id <= MAX_CURSOR_ID);
            // Advancing scan keeps at most 2 entries (current + previous).
            assert!(
                table.conn_entries(2) <= 2,
                "advancing scan held {} entries at page {i}",
                table.conn_entries(2)
            );
            cur = Some(next_id);
        }

        // Client 1's idle cursor must still resolve intact.
        assert_eq!(
            table.resolve(idle_id, &CursorNamespace::Scan),
            Ok(b"idle:k0".to_vec())
        );

        // Finishing both scans returns all accounting to zero (no leak).
        assert_eq!(table.advance(2, CursorNamespace::Scan, cur, None), "0");
        assert_eq!(
            table.advance(1, CursorNamespace::Scan, Some(idle_id), None),
            "0"
        );
        assert_eq!(table.len(), 0);
        assert_eq!(table.total_bytes(), 0);
        assert_eq!(table.tracked_conns(), 0);
    }

    #[test]
    fn per_connection_entry_and_byte_caps_evict_only_that_connection() {
        // Entry cap test: max 3 entries per conn, 100 global.
        let mut table = CursorTable::with_limits(100, 1024 * 1024, 3, 1024 * 1024, 1024);
        let other: u64 = table
            .advance(99, CursorNamespace::Scan, None, Some(b"other".to_vec()))
            .parse()
            .unwrap();

        let mut c1_ids = Vec::new();
        for i in 0..6u8 {
            let id: u64 = table
                .advance(1, CursorNamespace::Scan, None, Some(vec![b'a' + i; 8]))
                .parse()
                .unwrap();
            c1_ids.push(id);
        }
        assert_eq!(table.conn_entries(1), 3);
        // Oldest 3 of conn 1 evicted; newest 3 survive; conn 99 untouched.
        for &evicted in &c1_ids[..3] {
            assert_eq!(
                table.resolve(evicted, &CursorNamespace::Scan),
                Err(InvalidCursor)
            );
        }
        for &live in &c1_ids[3..] {
            assert!(table.resolve(live, &CursorNamespace::Scan).is_ok());
        }
        assert_eq!(
            table.resolve(other, &CursorNamespace::Scan),
            Ok(b"other".to_vec())
        );

        // Byte cap test: max 32 bytes per conn, 100 entries.
        let mut btable = CursorTable::with_limits(100, 1024, 100, 32, 32);
        let b_other: u64 = btable
            .advance(99, CursorNamespace::Scan, None, Some(vec![b'z'; 16]))
            .parse()
            .unwrap();
        let b1: u64 = btable
            .advance(1, CursorNamespace::Scan, None, Some(vec![b'1'; 16]))
            .parse()
            .unwrap();
        let b2: u64 = btable
            .advance(1, CursorNamespace::Scan, None, Some(vec![b'2'; 16]))
            .parse()
            .unwrap();
        let b3: u64 = btable
            .advance(1, CursorNamespace::Scan, None, Some(vec![b'3'; 16]))
            .parse()
            .unwrap();
        assert!(btable.conn_bytes(1) <= 32);
        assert_eq!(
            btable.resolve(b1, &CursorNamespace::Scan),
            Err(InvalidCursor)
        );
        assert!(btable.resolve(b2, &CursorNamespace::Scan).is_ok());
        assert!(btable.resolve(b3, &CursorNamespace::Scan).is_ok());
        assert!(btable.resolve(b_other, &CursorNamespace::Scan).is_ok());
    }

    #[test]
    fn global_entry_and_byte_caps_evict_lru() {
        // Global entry cap = 3, per-conn = 10.
        let mut table = CursorTable::with_limits(3, 1024, 10, 1024, 1024);
        let id1: u64 = table
            .advance(1, CursorNamespace::Scan, None, Some(b"k1".to_vec()))
            .parse()
            .unwrap();
        let id2: u64 = table
            .advance(2, CursorNamespace::Scan, None, Some(b"k2".to_vec()))
            .parse()
            .unwrap();
        let id3: u64 = table
            .advance(3, CursorNamespace::Scan, None, Some(b"k3".to_vec()))
            .parse()
            .unwrap();
        // Touch id1 so id2 becomes LRU.
        assert_eq!(
            table.resolve(id1, &CursorNamespace::Scan),
            Ok(b"k1".to_vec())
        );
        let id4: u64 = table
            .advance(4, CursorNamespace::Scan, None, Some(b"k4".to_vec()))
            .parse()
            .unwrap();
        assert_eq!(table.len(), 3);
        assert_eq!(
            table.resolve(id2, &CursorNamespace::Scan),
            Err(InvalidCursor)
        );
        assert!(table.resolve(id1, &CursorNamespace::Scan).is_ok());
        assert!(table.resolve(id3, &CursorNamespace::Scan).is_ok());
        assert!(table.resolve(id4, &CursorNamespace::Scan).is_ok());

        // Global byte cap = 20 bytes.
        let mut btable = CursorTable::with_limits(100, 20, 100, 20, 20);
        let g1: u64 = btable
            .advance(1, CursorNamespace::Scan, None, Some(vec![b'a'; 10]))
            .parse()
            .unwrap();
        let g2: u64 = btable
            .advance(2, CursorNamespace::Scan, None, Some(vec![b'b'; 10]))
            .parse()
            .unwrap();
        let g3: u64 = btable
            .advance(3, CursorNamespace::Scan, None, Some(vec![b'c'; 10]))
            .parse()
            .unwrap();
        assert!(btable.total_bytes() <= 20);
        assert_eq!(
            btable.resolve(g1, &CursorNamespace::Scan),
            Err(InvalidCursor)
        );
        assert!(btable.resolve(g2, &CursorNamespace::Scan).is_ok());
        assert!(btable.resolve(g3, &CursorNamespace::Scan).is_ok());
    }

    #[test]
    fn fork_and_previous_cursor_retry_semantics() {
        let mut table = CursorTable::new();
        let c0: u64 = table
            .advance(1, CursorNamespace::Scan, None, Some(b"k0".to_vec()))
            .parse()
            .unwrap();
        // Fork c0 into c1 and c2.
        let c1: u64 = table
            .advance(1, CursorNamespace::Scan, Some(c0), Some(b"k1".to_vec()))
            .parse()
            .unwrap();
        let c2: u64 = table
            .advance(1, CursorNamespace::Scan, Some(c0), Some(b"k1".to_vec()))
            .parse()
            .unwrap();
        assert_ne!(c1, c2);

        // Retry of c0 before advancing c1/c2 succeeds idempotently.
        assert_eq!(
            table.resolve(c0, &CursorNamespace::Scan),
            Ok(b"k0".to_vec())
        );

        // Advance c1 -> c1a drops c0 (grandparent), while c1 (previous) and c2 (fork) stay valid.
        let c1a: u64 = table
            .advance(1, CursorNamespace::Scan, Some(c1), Some(b"k2".to_vec()))
            .parse()
            .unwrap();
        assert_eq!(
            table.resolve(c0, &CursorNamespace::Scan),
            Err(InvalidCursor)
        );
        assert_eq!(
            table.resolve(c1, &CursorNamespace::Scan),
            Ok(b"k1".to_vec())
        );
        assert_eq!(
            table.resolve(c2, &CursorNamespace::Scan),
            Ok(b"k1".to_vec())
        );

        // Advancing fork c2 -> c2a succeeds cleanly despite c0 already being dropped.
        let c2a: u64 = table
            .advance(1, CursorNamespace::Scan, Some(c2), Some(b"k2b".to_vec()))
            .parse()
            .unwrap();
        assert_eq!(
            table.resolve(c2a, &CursorNamespace::Scan),
            Ok(b"k2b".to_vec())
        );
        assert_eq!(
            table.resolve(c1a, &CursorNamespace::Scan),
            Ok(b"k2".to_vec())
        );
    }

    #[test]
    fn namespace_key_unknown_and_input_parsing_validation() {
        let mut table = CursorTable::new();
        let scan_id: u64 = table
            .advance(1, CursorNamespace::Scan, None, Some(b"sk".to_vec()))
            .parse()
            .unwrap();
        let hscan_a: u64 = table
            .advance(
                1,
                CursorNamespace::HScan {
                    key: b"hashA".to_vec(),
                },
                None,
                Some(b"f1".to_vec()),
            )
            .parse()
            .unwrap();

        // Wrong namespace or wrong hash key must fail.
        assert_eq!(
            table.resolve(
                scan_id,
                &CursorNamespace::HScan {
                    key: b"hashA".to_vec()
                }
            ),
            Err(InvalidCursor)
        );
        assert_eq!(
            table.resolve(hscan_a, &CursorNamespace::Scan),
            Err(InvalidCursor)
        );
        assert_eq!(
            table.resolve(
                hscan_a,
                &CursorNamespace::HScan {
                    key: b"hashB".to_vec()
                }
            ),
            Err(InvalidCursor)
        );
        // Unknown ID fails.
        assert_eq!(
            table.resolve(scan_id ^ 0x1234, &CursorNamespace::Scan),
            Err(InvalidCursor)
        );

        // Wire parsing validation.
        assert_eq!(parse_input_cursor(b"0"), Ok(InputCursor::Start));
        assert_eq!(parse_input_cursor(b"42"), Ok(InputCursor::Numeric(42)));
        assert_eq!(
            parse_input_cursor(MAX_CURSOR_ID.to_string().as_bytes()),
            Ok(InputCursor::Numeric(MAX_CURSOR_ID))
        );
        // 2^63 must be rejected.
        assert_eq!(
            parse_input_cursor((MAX_CURSOR_ID + 1).to_string().as_bytes()),
            Err(InvalidCursor)
        );
        assert_eq!(parse_input_cursor(b""), Err(InvalidCursor));
        assert_eq!(parse_input_cursor(b"00"), Err(InvalidCursor));
        assert_eq!(parse_input_cursor(b"-1"), Err(InvalidCursor));
        assert_eq!(parse_input_cursor(b"abc"), Err(InvalidCursor));
        assert_eq!(
            parse_input_cursor(b"1:616263"),
            Ok(InputCursor::Legacy(b"abc".to_vec()))
        );
        assert_eq!(parse_input_cursor(b"1:616"), Err(InvalidCursor));
        assert_eq!(parse_input_cursor(b"1:zz"), Err(InvalidCursor));
    }

    #[test]
    fn oversized_bookmark_falls_back_to_legacy_text_cursor() {
        let mut table = CursorTable::with_limits(16, 1024, 16, 1024, 64);
        let big = vec![b'x'; 65];
        let wire = table.advance(1, CursorNamespace::Scan, None, Some(big.clone()));
        assert!(
            wire.starts_with("1:"),
            "expected legacy fallback, got {wire}"
        );
        assert_eq!(
            parse_input_cursor(wire.as_bytes()),
            Ok(InputCursor::Legacy(big))
        );
        assert_eq!(table.len(), 0);
        assert_eq!(table.total_bytes(), 0);
    }

    #[test]
    fn cross_connection_resume_attributes_new_entry_to_resuming_conn() {
        let mut table = CursorTable::new();
        let c1: u64 = table
            .advance(10, CursorNamespace::Scan, None, Some(b"k1".to_vec()))
            .parse()
            .unwrap();
        assert_eq!(table.conn_entries(10), 1);
        assert_eq!(table.conn_entries(20), 0);

        // Connection 20 resumes c1 -> c2 owned by 20, c1 remains owned by 10.
        let c2: u64 = table
            .advance(20, CursorNamespace::Scan, Some(c1), Some(b"k2".to_vec()))
            .parse()
            .unwrap();
        assert_eq!(table.conn_entries(10), 1);
        assert_eq!(table.conn_entries(20), 1);

        // Connection 20 advances c2 -> c3, dropping grandparent c1 (freeing conn 10).
        let c3: u64 = table
            .advance(20, CursorNamespace::Scan, Some(c2), Some(b"k3".to_vec()))
            .parse()
            .unwrap();
        assert_eq!(table.conn_entries(10), 0);
        assert_eq!(table.conn_entries(20), 2);
        assert_eq!(table.tracked_conns(), 1);

        // Finish on connection 20 -> everything returns to zero.
        assert_eq!(
            table.advance(20, CursorNamespace::Scan, Some(c3), None),
            "0"
        );
        assert_eq!(table.len(), 0);
        assert_eq!(table.total_bytes(), 0);
        assert_eq!(table.tracked_conns(), 0);
    }

    #[test]
    fn ids_never_zero_and_always_below_2_to_63() {
        let mut table = CursorTable::with_limits(4, 1024, 4, 1024, 1024);
        for i in 0..5_000u32 {
            let s = table.advance(
                1,
                CursorNamespace::Scan,
                None,
                Some(i.to_be_bytes().to_vec()),
            );
            let id: u64 = s.parse().unwrap();
            assert!(id > 0 && id <= MAX_CURSOR_ID);
        }
    }

    #[test]
    fn ids_are_unguessable_across_tables_and_not_sequential() {
        let mut t1 = CursorTable::with_limits(128, 8192, 128, 8192, 1024);
        let mut t2 = CursorTable::with_limits(128, 8192, 128, 8192, 1024);
        let mut seq1 = Vec::with_capacity(64);
        let mut seq2 = Vec::with_capacity(64);
        for i in 0..64u32 {
            let bm = i.to_be_bytes().to_vec();
            seq1.push(
                t1.advance(1, CursorNamespace::Scan, None, Some(bm.clone()))
                    .parse::<u64>()
                    .unwrap(),
            );
            seq2.push(
                t2.advance(1, CursorNamespace::Scan, None, Some(bm))
                    .parse::<u64>()
                    .unwrap(),
            );
        }
        // Independent tables must produce distinct ID sequences (kills plain counter / fixed seed).
        assert_ne!(seq1, seq2);
        // Consecutive IDs must not be a plain +1 counter or strictly monotonic.
        let consecutive_plus_one = seq1
            .windows(2)
            .filter(|w| w[1] == w[0].wrapping_add(1))
            .count();
        assert_eq!(consecutive_plus_one, 0);
        let strictly_increasing = seq1.windows(2).all(|w| w[1] > w[0]);
        assert!(!strictly_increasing);
    }

    #[test]
    fn lru_compaction_preserves_live_entries_and_cap_eviction() {
        let mut table = CursorTable::with_limits(4, 64, 4, 64, 32);
        let id1: u64 = table
            .advance(1, CursorNamespace::Scan, None, Some(vec![b'1'; 16]))
            .parse()
            .unwrap();
        let id2: u64 = table
            .advance(2, CursorNamespace::Scan, None, Some(vec![b'2'; 16]))
            .parse()
            .unwrap();
        let id3: u64 = table
            .advance(3, CursorNamespace::Scan, None, Some(vec![b'3'; 16]))
            .parse()
            .unwrap();
        let id4: u64 = table
            .advance(4, CursorNamespace::Scan, None, Some(vec![b'4'; 16]))
            .parse()
            .unwrap();

        // Drive > 256 resolves on id1, id3, id4 so maybe_compact_lru() runs
        // multiple times while id2 remains the true LRU live entry.
        for _ in 0..120 {
            assert!(table.resolve(id1, &CursorNamespace::Scan).is_ok());
            assert!(table.resolve(id3, &CursorNamespace::Scan).is_ok());
            assert!(table.resolve(id4, &CursorNamespace::Scan).is_ok());
        }

        // Overflow global cap: id2 (true LRU) must be evicted first, and caps
        // must never be exceeded even across repeated post-compaction inserts.
        let id5: u64 = table
            .advance(5, CursorNamespace::Scan, None, Some(vec![b'5'; 16]))
            .parse()
            .unwrap();
        assert!(table.len() <= 4);
        assert!(table.total_bytes() <= 64);
        assert_eq!(
            table.resolve(id2, &CursorNamespace::Scan),
            Err(InvalidCursor)
        );
        assert!(table.resolve(id1, &CursorNamespace::Scan).is_ok());
        assert!(table.resolve(id3, &CursorNamespace::Scan).is_ok());
        assert!(table.resolve(id4, &CursorNamespace::Scan).is_ok());
        assert!(table.resolve(id5, &CursorNamespace::Scan).is_ok());

        for conn_id in 6..14u64 {
            let _ = table.advance(conn_id, CursorNamespace::Scan, None, Some(vec![b'x'; 16]));
            assert!(
                table.len() <= 4,
                "table grew past max_entries after LRU compaction: {}",
                table.len()
            );
            assert!(
                table.total_bytes() <= 64,
                "table grew past max_bytes after LRU compaction: {}",
                table.total_bytes()
            );
        }
    }
}
