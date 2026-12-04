use bytes::Bytes;
use indexmap::{IndexMap, IndexSet};
use ordered_float::OrderedFloat;
use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicU8, Ordering};
use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::sorted_list::SortedList;

/// Hasher of the keyspace and of every collection value.
///
/// foldhash instead of the standard SipHash: several times faster on the
/// short keys a cache holds, and still seeded per map from a random
/// per-process value, so an attacker who does not know the seed cannot
/// precompute colliding keys.
pub type FastHasher = foldhash::fast::RandomState;

/// A hash's fields. Insertion-indexed so `HSCAN` walks it by position and
/// `HRANDFIELD` picks a field in O(1).
pub type HashFields = IndexMap<Bytes, Bytes, FastHasher>;

/// A hash: its fields, and the expiry times of those that have one
/// (`HEXPIRE`, Redis 7.4).
///
/// Reading goes through `Deref` to the field map. Changing does not: there
/// is deliberately no `DerefMut`, so every write goes through a method here
/// that keeps the two in step — overwriting a field clears its expiry, as in
/// Redis, and removing one forgets it. Hashes without field expiry carry a
/// `None` and pay nothing else.
#[derive(Debug, Clone)]
pub struct HashValue {
    fields: HashFields,
    /// Field → absolute expiry, unix ms. Boxed so a hash without field
    /// expiry (nearly all) carries one pointer, not an empty map's worth.
    #[allow(clippy::box_collection)]
    ttl: Option<Box<HashMap<Bytes, u64, FastHasher>>>,
    /// No field expires before this (a lower bound: removals leave it as
    /// it was). Lets a read skip the expiry map until something is due.
    next_expiry: u64,
}

impl Default for HashValue {
    fn default() -> Self {
        Self::from(HashFields::default())
    }
}

impl std::ops::Deref for HashValue {
    type Target = HashFields;
    #[inline]
    fn deref(&self) -> &HashFields {
        &self.fields
    }
}

impl<'a> IntoIterator for &'a HashValue {
    type Item = (&'a Bytes, &'a Bytes);
    type IntoIter = indexmap::map::Iter<'a, Bytes, Bytes>;
    fn into_iter(self) -> Self::IntoIter {
        self.fields.iter()
    }
}

impl FromIterator<(Bytes, Bytes)> for HashValue {
    fn from_iter<I: IntoIterator<Item = (Bytes, Bytes)>>(iter: I) -> Self {
        Self {
            fields: iter.into_iter().collect(),
            ttl: None,
            next_expiry: u64::MAX,
        }
    }
}

impl From<HashFields> for HashValue {
    fn from(fields: HashFields) -> Self {
        Self {
            fields,
            ttl: None,
            next_expiry: u64::MAX,
        }
    }
}

impl HashValue {
    pub fn with_capacity(n: usize) -> Self {
        Self {
            fields: HashFields::with_capacity_and_hasher(n, Default::default()),
            ttl: None,
            next_expiry: u64::MAX,
        }
    }

    /// Set a field; an expiry it had is dropped (Redis: writing a field
    /// makes it persistent). Returns the previous value.
    #[inline]
    pub fn insert(&mut self, field: Bytes, value: Bytes) -> Option<Bytes> {
        if let Some(t) = &mut self.ttl {
            t.remove(&field);
            if t.is_empty() {
                self.ttl = None;
            }
        }
        self.fields.insert(field, value)
    }

    /// Set a field only if it is absent. Whether it was set.
    pub fn insert_if_absent(&mut self, field: Bytes, value: Bytes) -> bool {
        match self.fields.entry(field) {
            indexmap::map::Entry::Vacant(e) => {
                e.insert(value);
                true
            }
            indexmap::map::Entry::Occupied(_) => false,
        }
    }

    /// Remove a field (and its expiry). Moves the last field into its slot.
    pub fn swap_remove(&mut self, field: &[u8]) -> Option<Bytes> {
        let v = self.fields.swap_remove(field)?;
        if let Some(t) = &mut self.ttl {
            t.remove(field);
            if t.is_empty() {
                self.ttl = None;
            }
        }
        Some(v)
    }

    /// Whether any field has an expiry.
    #[inline]
    pub fn has_field_ttls(&self) -> bool {
        self.ttl.is_some()
    }

    /// `field`'s expiry (unix ms), if it has one.
    pub fn field_ttl(&self, field: &[u8]) -> Option<u64> {
        self.ttl.as_ref()?.get(field).copied()
    }

    /// Every field with an expiry, with it.
    pub fn field_ttls(&self) -> impl Iterator<Item = (&Bytes, u64)> {
        self.ttl
            .iter()
            .flat_map(|t| t.iter().map(|(f, at)| (f, *at)))
    }

    /// Give an existing field an expiry (unix ms). False if no such field.
    pub fn set_field_ttl(&mut self, field: &Bytes, at: u64) -> bool {
        if !self.fields.contains_key(field) {
            return false;
        }
        self.ttl
            .get_or_insert_with(Default::default)
            .insert(field.clone(), at);
        self.next_expiry = self.next_expiry.min(at);
        true
    }

    /// Whether a field may be due at `now` (cheap: one compare).
    #[inline]
    pub fn needs_purge(&self, now: u64) -> bool {
        self.ttl.is_some() && now >= self.next_expiry
    }

    /// Drop `field`'s expiry. Whether it had one.
    pub fn persist_field(&mut self, field: &[u8]) -> bool {
        let Some(t) = &mut self.ttl else {
            return false;
        };
        let had = t.remove(field).is_some();
        if t.is_empty() {
            self.ttl = None;
        }
        had
    }

    /// Remove the fields whose expiry is at or before `now`; returns them.
    pub fn purge_expired(&mut self, now: u64) -> Vec<Bytes> {
        let Some(t) = &self.ttl else {
            return Vec::new();
        };
        let gone: Vec<Bytes> = t
            .iter()
            .filter(|(_, at)| **at <= now)
            .map(|(f, _)| f.clone())
            .collect();
        for f in &gone {
            self.swap_remove(f);
        }
        self.next_expiry = self
            .ttl
            .as_ref()
            .and_then(|t| t.values().min().copied())
            .unwrap_or(u64::MAX);
        gone
    }
}

/// A set's members. Insertion-indexed for `SSCAN`, `SPOP` and
/// `SRANDMEMBER` (random member in O(1)).
pub type SetValue = IndexSet<Bytes, FastHasher>;

/// Core Redis value types stored in the database.
///
/// Everything but strings and lists is boxed: a plain string entry then
/// costs 40 bytes of value instead of the size of the largest variant (a
/// stream, 88 bytes), and strings are what most keys hold.
#[derive(Debug, Clone)]
pub enum RedisValue {
    String(Bytes),
    List(VecDeque<Bytes>),
    Hash(Box<HashValue>),
    Set(Box<SetValue>),
    ZSet(Box<ZSetValue>),
    Stream(Box<StreamValue>),
    HyperLogLog(Box<HyperLogLogValue>),
    BloomFilter(Box<BloomFilterValue>),
}

impl RedisValue {
    pub fn new_hash() -> Self {
        RedisValue::Hash(Box::default())
    }

    pub fn new_set() -> Self {
        RedisValue::Set(Box::default())
    }

    pub fn new_zset() -> Self {
        RedisValue::ZSet(Box::default())
    }

    pub fn hash(h: HashValue) -> Self {
        RedisValue::Hash(Box::new(h))
    }

    pub fn set(s: SetValue) -> Self {
        RedisValue::Set(Box::new(s))
    }

    pub fn zset(z: ZSetValue) -> Self {
        RedisValue::ZSet(Box::new(z))
    }

    pub fn stream(s: StreamValue) -> Self {
        RedisValue::Stream(Box::new(s))
    }

    pub fn hll(h: HyperLogLogValue) -> Self {
        RedisValue::HyperLogLog(Box::new(h))
    }

    pub fn bloom(b: BloomFilterValue) -> Self {
        RedisValue::BloomFilter(Box::new(b))
    }
}

/// Sorted set with dual index: an order-statistic list of `(score, member)`
/// (ranks and ranges in O(log n), see [`SortedList`]) and member → score.
#[derive(Debug, Clone, Default)]
pub struct ZSetValue {
    pub scores: SortedList<(OrderedFloat<f64>, Bytes)>,
    pub members: IndexMap<Bytes, OrderedFloat<f64>, FastHasher>,
}

impl ZSetValue {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.members.len()
    }

    pub fn is_empty(&self) -> bool {
        self.members.is_empty()
    }

    /// Insert or update a member. Returns true if the member is new.
    pub fn insert(&mut self, score: f64, member: Bytes) -> bool {
        self.upsert(member, |_| Some(score)).0.is_none()
    }

    /// One hash lookup for `ZADD`'s read-decide-write: `decide` gets the
    /// member's current score (if any) and returns the new one, or `None`
    /// to leave it. Returns `(previous score, whether it changed)`.
    pub fn upsert(
        &mut self,
        member: Bytes,
        decide: impl FnOnce(Option<f64>) -> Option<f64>,
    ) -> (Option<f64>, bool) {
        match self.members.entry(member) {
            indexmap::map::Entry::Occupied(mut e) => {
                let old = *e.get();
                match decide(Some(old.into_inner())) {
                    Some(new) if OrderedFloat(new) != old => {
                        let new = OrderedFloat(new);
                        *e.get_mut() = new;
                        let m = e.key().clone();
                        self.scores.remove(&(old, m.clone()));
                        self.scores.insert((new, m));
                        (Some(old.into_inner()), true)
                    }
                    _ => (Some(old.into_inner()), false),
                }
            }
            indexmap::map::Entry::Vacant(e) => match decide(None) {
                Some(new) => {
                    let new = OrderedFloat(new);
                    let m = e.key().clone();
                    e.insert(new);
                    self.scores.insert((new, m));
                    (None, true)
                }
                None => (None, false),
            },
        }
    }

    /// Remove a member. Returns true if it existed.
    pub fn remove(&mut self, member: &Bytes) -> bool {
        if let Some(score) = self.members.swap_remove(member) {
            self.scores.remove(&(score, member.clone()));
            true
        } else {
            false
        }
    }

    pub fn score(&self, member: &Bytes) -> Option<f64> {
        self.members.get(member).map(|s| s.into_inner())
    }

    /// Rank (0-based, ascending) of `member`.
    pub fn rank(&self, member: &Bytes) -> Option<usize> {
        let score = *self.members.get(member)?;
        self.scores.position(&(score, member.clone()))
    }

    /// Increment a member's score. Returns the new score.
    pub fn incr(&mut self, member: Bytes, delta: f64) -> f64 {
        let old = self
            .members
            .get(&member)
            .copied()
            .unwrap_or(OrderedFloat(0.0));
        let new_score = old.into_inner() + delta;
        self.insert(new_score, member);
        new_score
    }

    /// Remove and return the lowest (`max = false`) or highest member.
    pub fn pop(&mut self, max: bool) -> Option<(Bytes, f64)> {
        let (score, member) = if max {
            self.scores.pop_last()?
        } else {
            self.scores.pop_first()?
        };
        self.members.swap_remove(&member);
        Some((member, score.into_inner()))
    }
}

/// Stream entry ID: millisecond timestamp + sequence number.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId {
    pub ms: u64,
    pub seq: u64,
}

impl StreamId {
    pub const MIN: StreamId = StreamId { ms: 0, seq: 0 };
    pub const MAX: StreamId = StreamId {
        ms: u64::MAX,
        seq: u64::MAX,
    };

    pub fn new(ms: u64, seq: u64) -> Self {
        Self { ms, seq }
    }

    pub fn parse(s: &str) -> Option<StreamIdInput> {
        if s == "*" {
            return Some(StreamIdInput::Auto);
        }
        if s == "-" {
            return Some(StreamIdInput::Min);
        }
        if s == "+" {
            return Some(StreamIdInput::Max);
        }
        if let Some((ms_s, seq_s)) = s.split_once('-') {
            let ms = ms_s.parse::<u64>().ok()?;
            let seq = seq_s.parse::<u64>().ok()?;
            Some(StreamIdInput::Explicit(StreamId { ms, seq }))
        } else {
            let ms = s.parse::<u64>().ok()?;
            Some(StreamIdInput::Partial(ms))
        }
    }
}

impl fmt::Display for StreamId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}-{}", self.ms, self.seq)
    }
}

/// Parsed stream ID input from user commands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamIdInput {
    Auto,
    Min,
    Max,
    Explicit(StreamId),
    Partial(u64),
}

/// What `HGETEX` does to the fields' expiry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldExpiry {
    /// No option: nothing.
    Keep,
    /// `PERSIST`: removed.
    Persist,
    /// A deadline, unix ms.
    At(u64),
}

/// What `HSETEX` does to the fields' expiry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SetExpiry {
    /// No option: the fields lose any expiry, as with `HSET`.
    Discard,
    /// `KEEPTTL`: each field keeps the one it had.
    Keep,
    /// A deadline, unix ms.
    At(u64),
}

/// What `HGETDEL`/`HGETEX`/`HSETEX` changed, for the log and replicas.
#[derive(Debug, Default)]
pub struct FieldChanges {
    pub set: Vec<(Bytes, Bytes)>,
    pub deleted: Vec<Bytes>,
    /// Fields given one deadline.
    pub expire_at: Option<(u64, Vec<Bytes>)>,
    /// `KEEPTTL`: fields whose expiry was kept, each with its own.
    pub kept: Vec<(Bytes, u64)>,
    pub persisted: Vec<Bytes>,
}

/// Trim strategy for streams. Not `exact` (`~`): only whole nodes of
/// [`STREAM_NODE_ENTRIES`] go, so the stream may keep more than asked, and
/// at most `limit` entries per call (0: no limit) — Redis' semantics, which
/// trims its radix tree's listpack nodes whole.
#[derive(Debug, Clone, Copy)]
pub enum StreamTrim {
    MaxLen {
        exact: bool,
        threshold: usize,
        limit: usize,
    },
    MinId {
        exact: bool,
        threshold: StreamId,
        limit: usize,
    },
}

/// Entries per node of a stream, for `~` trimming: Redis'
/// `stream-node-max-entries` default.
pub const STREAM_NODE_ENTRIES: usize = 100;

/// `~` without `LIMIT`: Redis' default, a hundred nodes' worth.
pub const STREAM_DEFAULT_TRIM_LIMIT: usize = 100 * STREAM_NODE_ENTRIES;

/// A pending entry in a consumer group.
#[derive(Debug, Clone)]
pub struct PendingEntry {
    pub id: StreamId,
    pub consumer: Bytes,
    pub delivery_time: u64,
    pub delivery_count: u64,
}

/// A consumer within a consumer group.
#[derive(Debug, Clone)]
pub struct StreamConsumer {
    pub name: Bytes,
    /// Last time the consumer did anything (`XINFO CONSUMERS` idle).
    pub seen_time: u64,
    /// Last time it read or claimed something; 0 = never (`inactive` -1).
    pub active_time: u64,
    pub pending: BTreeMap<StreamId, ()>,
}

impl StreamConsumer {
    pub fn new(name: Bytes, now: u64) -> Self {
        Self {
            name,
            seen_time: now,
            active_time: 0,
            pending: BTreeMap::new(),
        }
    }
}

/// A consumer group on a stream.
#[derive(Debug, Clone)]
pub struct ConsumerGroup {
    pub name: Bytes,
    pub last_delivered_id: StreamId,
    pub pending: BTreeMap<StreamId, PendingEntry>,
    pub consumers: HashMap<Bytes, StreamConsumer>,
    /// Entries the group has read, counted from the stream's first ever
    /// entry (`XINFO GROUPS` entries-read / lag); `None` when unknown.
    pub entries_read: Option<u64>,
}

impl ConsumerGroup {
    pub fn new(name: Bytes, last_delivered_id: StreamId, entries_read: Option<u64>) -> Self {
        Self {
            name,
            last_delivered_id,
            pending: BTreeMap::new(),
            consumers: HashMap::new(),
            entries_read,
        }
    }
}

/// Redis Stream: append-only log of field-value entries.
#[derive(Debug, Clone)]
pub struct StreamValue {
    pub entries: BTreeMap<StreamId, Vec<(Bytes, Bytes)>>,
    pub last_id: StreamId,
    pub groups: HashMap<Bytes, ConsumerGroup>,
    /// Entries ever added (`XINFO STREAM` entries-added, `XSETID`).
    pub entries_added: u64,
    /// Highest ID ever deleted (`XDEL`, trimming), for lag computation.
    pub max_deleted_id: StreamId,
}

impl StreamValue {
    pub fn new() -> Self {
        Self {
            entries: BTreeMap::new(),
            last_id: StreamId::MIN,
            groups: HashMap::new(),
            entries_added: 0,
            max_deleted_id: StreamId::MIN,
        }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

impl Default for StreamValue {
    fn default() -> Self {
        Self::new()
    }
}

/// HyperLogLog — 14-bit precision, 16384 registers.
#[derive(Debug, Clone)]
pub struct HyperLogLogValue {
    pub registers: Vec<u8>, // len = 16384, each stores max leading-zeros + 1
}

const HLL_P: u32 = 14;
const HLL_M: usize = 1 << HLL_P; // 16384

fn siphash_with_seed(data: &[u8], seed: u64) -> u64 {
    let mut hasher = DefaultHasher::new();
    seed.hash(&mut hasher);
    data.hash(&mut hasher);
    hasher.finish()
}

impl HyperLogLogValue {
    pub fn new() -> Self {
        Self {
            registers: vec![0u8; HLL_M],
        }
    }

    pub fn add(&mut self, element: &[u8]) -> bool {
        let hash = siphash_with_seed(element, 0);
        let index = (hash & ((1 << HLL_P) - 1)) as usize;
        let remaining = hash >> HLL_P;
        // Count leading zeros of the remaining 50 bits, +1
        let rho = if remaining == 0 {
            (64 - HLL_P) as u8 + 1
        } else {
            (remaining.leading_zeros() - HLL_P + 1) as u8
        };
        if rho > self.registers[index] {
            self.registers[index] = rho;
            true
        } else {
            false
        }
    }

    pub fn count(&self) -> u64 {
        let m = HLL_M as f64;
        // alpha_m for m=16384
        let alpha_m = 0.7213 / (1.0 + 1.079 / m);

        let mut sum: f64 = 0.0;
        let mut zeros: u32 = 0;
        for &reg in &self.registers {
            sum += 2.0_f64.powi(-(reg as i32));
            if reg == 0 {
                zeros += 1;
            }
        }

        let estimate = alpha_m * m * m / sum;

        // Small range correction (linear counting)
        if estimate <= 2.5 * m && zeros > 0 {
            let lc = m * (m / zeros as f64).ln();
            return lc as u64;
        }

        // No large-range correction: the classic `-2^32 ln(1 - E/2^32)`
        // compensates for collisions of 32-bit hashes, and these are 64-bit
        // (as in HyperLogLog++ and Redis). It inflated counts above ~143M,
        // and past 2^32 took the log of a negative number: NaN, counted as 0.
        estimate as u64
    }

    pub fn merge(&mut self, other: &HyperLogLogValue) {
        for i in 0..HLL_M {
            if other.registers[i] > self.registers[i] {
                self.registers[i] = other.registers[i];
            }
        }
    }
}

impl Default for HyperLogLogValue {
    fn default() -> Self {
        Self::new()
    }
}

/// Largest string value, same as Redis' `proto-max-bulk-len` (512 MB).
pub const MAX_STRING_LEN: usize = 512 * 1024 * 1024;

/// SETBIT/GETBIT offsets must be below this (2^32 bits = a 512 MB string).
pub const MAX_BIT_OFFSET: u64 = 1 << 32;

/// Largest bloom filter bit array (2^32 bits = 512 MB), whatever the
/// requested capacity and error rate work out to.
pub const MAX_BLOOM_BITS: u64 = 1 << 32;

/// Bloom Filter — double hashing, configurable capacity and error rate.
#[derive(Debug, Clone)]
pub struct BloomFilterValue {
    pub bits: Vec<u8>,   // bit array (packed bytes)
    pub num_bits: u64,   // total bits
    pub num_hashes: u32, // number of hash functions
    pub num_items: u64,  // items inserted (for BF.INFO)
    pub capacity: u64,   // original requested capacity
    pub error_rate: f64, // original requested error rate
}

impl BloomFilterValue {
    /// Bits a filter for `capacity` items at `error_rate` needs, or `None`
    /// when the parameters are invalid or it would exceed `MAX_BLOOM_BITS`.
    pub fn required_bits(capacity: u64, error_rate: f64) -> Option<u64> {
        if capacity == 0 || !(error_rate > 0.0 && error_rate < 1.0) {
            return None;
        }
        let bits = (-((capacity as f64) * error_rate.ln()) / (2.0_f64.ln().powi(2))).ceil();
        (bits.is_finite() && bits <= MAX_BLOOM_BITS as f64).then_some((bits as u64).max(8))
    }

    /// Callers pass parameters that [`Self::required_bits`] accepts; anything
    /// else is clamped rather than allocated as asked.
    pub fn with_capacity(capacity: u64, error_rate: f64) -> Self {
        let capacity = capacity.max(1);
        let num_bits = Self::required_bits(capacity, error_rate).unwrap_or(MAX_BLOOM_BITS);
        let num_bits = num_bits.max(8); // minimum 8 bits
        let num_hashes = ((num_bits as f64 / capacity as f64) * 2.0_f64.ln()).ceil() as u32;
        let num_hashes = num_hashes.max(1);
        let byte_len = num_bits.div_ceil(8) as usize;
        Self {
            bits: vec![0u8; byte_len],
            num_bits,
            num_hashes,
            num_items: 0,
            capacity,
            error_rate,
        }
    }

    pub fn add(&mut self, element: &[u8]) -> bool {
        let h1 = siphash_with_seed(element, 0);
        let h2 = siphash_with_seed(element, 1);
        let mut any_new = false;
        for i in 0..self.num_hashes {
            let bit_index = (h1.wrapping_add((i as u64).wrapping_mul(h2))) % self.num_bits;
            let byte_idx = (bit_index / 8) as usize;
            let bit_offset = (bit_index % 8) as u8;
            if self.bits[byte_idx] & (1 << bit_offset) == 0 {
                any_new = true;
                self.bits[byte_idx] |= 1 << bit_offset;
            }
        }
        if any_new {
            self.num_items += 1;
        }
        any_new
    }

    pub fn exists(&self, element: &[u8]) -> bool {
        let h1 = siphash_with_seed(element, 0);
        let h2 = siphash_with_seed(element, 1);
        for i in 0..self.num_hashes {
            let bit_index = (h1.wrapping_add((i as u64).wrapping_mul(h2))) % self.num_bits;
            let byte_idx = (bit_index / 8) as usize;
            let bit_offset = (bit_index % 8) as u8;
            if self.bits[byte_idx] & (1 << bit_offset) == 0 {
                return false;
            }
        }
        true
    }
}

/// A key entry in the store, holding value + optional expiry.
#[derive(Debug, Clone)]
pub struct KeyEntry {
    pub value: RedisValue,
    pub expires_at: Option<u64>, // milliseconds since UNIX epoch
    /// Last access (LRU clock) or access frequency (LFU), as Redis packs
    /// them in 24 bits; see [`access`]. Drives eviction, `OBJECT IDLETIME`
    /// and `OBJECT FREQ`.
    pub access: u32,
    /// Snapshot epoch this entry was last written out in (see
    /// `ShardStore::begin_snapshot`): lets a snapshot that runs in steps
    /// save each key exactly once, as it was when the snapshot began.
    pub snap: u32,
}

impl KeyEntry {
    pub fn new(value: RedisValue) -> Self {
        Self {
            value,
            expires_at: None,
            access: access::initial(),
            snap: 0,
        }
    }

    pub fn with_expiry(value: RedisValue, expires_at: u64) -> Self {
        Self {
            value,
            expires_at: Some(expires_at),
            access: access::initial(),
            snap: 0,
        }
    }

    /// Whether the TTL has passed. Never true while this thread is loading
    /// (see [`LoadingGuard`]).
    #[inline]
    pub fn is_expired(&self) -> bool {
        match self.expires_at {
            Some(exp) => now_millis() >= exp && !is_loading(),
            None => false,
        }
    }

    pub fn type_name(&self) -> &'static str {
        match &self.value {
            RedisValue::String(_) => "string",
            RedisValue::List(_) => "list",
            RedisValue::Hash(_) => "hash",
            RedisValue::Set(_) => "set",
            RedisValue::ZSet(_) => "zset",
            RedisValue::Stream(_) => "stream",
            RedisValue::HyperLogLog(_) => "string",
            RedisValue::BloomFilter(_) => "string",
        }
    }
}

/// Access tracking for eviction: an LRU clock or an LFU counter per key,
/// packed into the entry's 24-bit `access` field the way Redis packs its
/// `robj.lru`.
pub mod access {
    use super::{now_millis, AtomicU8, Ordering};
    use std::cell::Cell;

    /// What `access` holds: set from `maxmemory-policy`.
    static MODE: AtomicU8 = AtomicU8::new(MODE_LRU);
    const MODE_LRU: u8 = 0;
    const MODE_LFU: u8 = 1;

    /// 24-bit clock mask.
    pub const CLOCK_MAX: u32 = (1 << 24) - 1;
    /// LFU: counter a new key starts with (`LFU_INIT_VAL`).
    pub const LFU_INIT: u32 = 5;
    /// LFU tunables, Redis' defaults (`lfu-log-factor`, `lfu-decay-time`).
    const LFU_LOG_FACTOR: f64 = 10.0;
    const LFU_DECAY_MINUTES: u32 = 1;

    /// Track frequency (true) or recency (false).
    pub fn set_lfu(lfu: bool) {
        MODE.store(if lfu { MODE_LFU } else { MODE_LRU }, Ordering::Relaxed);
    }

    #[inline]
    pub fn is_lfu() -> bool {
        MODE.load(Ordering::Relaxed) == MODE_LFU
    }

    /// LRU clock: seconds, 24 bits (wraps every ~194 days, like Redis').
    #[inline]
    pub fn lru_clock() -> u32 {
        ((now_millis() / 1000) as u32) & CLOCK_MAX
    }

    /// LFU time: minutes, 16 bits.
    #[inline]
    fn lfu_minutes() -> u32 {
        ((now_millis() / 60_000) as u32) & 0xFFFF
    }

    /// `access` for a key just created.
    #[inline]
    pub fn initial() -> u32 {
        if is_lfu() {
            (lfu_minutes() << 8) | LFU_INIT
        } else {
            lru_clock()
        }
    }

    thread_local! {
        /// Set while a `CLIENT NO-TOUCH` client's command runs.
        static NO_TOUCH: Cell<bool> = const { Cell::new(false) };
    }

    /// Run the rest of this thread's command with key accesses leaving
    /// LRU/LFU alone (`CLIENT NO-TOUCH`); the previous setting comes back
    /// when the guard drops.
    pub fn no_touch(on: bool) -> NoTouchGuard {
        NoTouchGuard {
            prev: NO_TOUCH.with(|n| n.replace(on)),
        }
    }

    /// Whether accesses refresh LRU/LFU right now.
    #[inline]
    pub fn touching() -> bool {
        !NO_TOUCH.with(|n| n.get())
    }

    /// See [`no_touch`].
    pub struct NoTouchGuard {
        prev: bool,
    }

    impl Drop for NoTouchGuard {
        fn drop(&mut self) {
            let prev = self.prev;
            NO_TOUCH.with(|n| n.set(prev));
        }
    }

    /// `access` after the key was read or written.
    #[inline]
    pub fn touched(prev: u32) -> u32 {
        if is_lfu() {
            let counter = log_incr(decayed(prev));
            (lfu_minutes() << 8) | counter
        } else {
            lru_clock()
        }
    }

    /// `access` for a key last touched `secs` ago (`RESTORE … IDLETIME`).
    pub fn with_idle(secs: u64) -> u32 {
        let now = lru_clock() as u64;
        let span = CLOCK_MAX as u64 + 1;
        ((now + span - secs % span) % span) as u32
    }

    /// `access` for a key with LFU counter `freq` as of now
    /// (`RESTORE … FREQ`).
    pub fn with_freq(freq: u32) -> u32 {
        (lfu_minutes() << 8) | freq.min(255)
    }

    /// Seconds since the last access (`OBJECT IDLETIME`, LRU ranking).
    pub fn idle_secs(access: u32) -> u64 {
        let now = lru_clock();
        let a = access & CLOCK_MAX;
        if now >= a {
            (now - a) as u64
        } else {
            (now + (CLOCK_MAX - a)) as u64
        }
    }

    /// The LFU counter, decayed for the time since the last access
    /// (`OBJECT FREQ`, LFU ranking).
    pub fn decayed(access: u32) -> u32 {
        let counter = access & 0xFF;
        let then = access >> 8;
        let now = lfu_minutes();
        let elapsed = if now >= then {
            now - then
        } else {
            0xFFFF - then + now
        };
        counter.saturating_sub(elapsed / LFU_DECAY_MINUTES)
    }

    thread_local! {
        static RNG: Cell<u64> = const { Cell::new(0x2545_F491_4F6C_DD1D) };
    }

    /// Redis' logarithmic counter increment: the higher the counter, the
    /// less likely an access raises it.
    fn log_incr(counter: u32) -> u32 {
        if counter >= 255 {
            return 255;
        }
        let r = RNG.with(|c| {
            let mut x = c.get();
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            c.set(x);
            (x >> 11) as f64 / (1u64 << 53) as f64
        });
        let base = counter.saturating_sub(LFU_INIT) as f64;
        let p = 1.0 / (base * LFU_LOG_FACTOR + 1.0);
        if r < p {
            counter + 1
        } else {
            counter
        }
    }
}

thread_local! {
    static LOADING: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Whether this thread is replaying persisted data (see [`LoadingGuard`]).
#[inline]
pub fn is_loading() -> bool {
    LOADING.with(|l| l.get())
}

/// Marks this thread as loading persisted data until dropped.
///
/// While loading, no key counts as expired. The append-only log records every
/// expiry the live server acted on as an explicit `DEL`, at the point it
/// happened; replaying with the clock running as well would expire keys at
/// *replay* time instead, and a later logged command would then run against
/// a different state than it did live (`INCR` on a key that had not expired
/// yet, say, recreating it from 0). Redis loads the same way. Keys whose TTL
/// passed while the server was down expire normally once loading ends.
///
/// Thread-local rather than global so loading one dataset (a test, a replay
/// into a scratch store) never changes expiry for another thread.
pub struct LoadingGuard {
    prev: bool,
}

impl LoadingGuard {
    pub fn new() -> Self {
        let prev = LOADING.with(|l| l.replace(true));
        Self { prev }
    }
}

impl Default for LoadingGuard {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for LoadingGuard {
    fn drop(&mut self) {
        let prev = self.prev;
        LOADING.with(|l| l.set(prev));
    }
}

/// Current time in milliseconds since UNIX epoch, from a clock a dedicated
/// thread refreshes every millisecond.
///
/// Every command that looks at a TTL asks for the time, often several times;
/// a cached value is one relaxed load instead of a `clock_gettime`. The
/// refresh thread keeps it within about a millisecond of the real clock, so
/// a key never outlives its TTL by more than that — the granularity Redis
/// works at too (it caches the time once per event-loop iteration). It never
/// goes backwards: a TTL set now and checked just after is measured against
/// the same clock. (A cache refreshed from the command path instead, every
/// 16th call, went arbitrarily stale on a quiet server.)
///
/// When nobody has asked for the time for [`CLOCK_IDLE_TICKS`] milliseconds,
/// the refresher stops: a thousand wake-ups a second on an idle server for a
/// time nobody reads. The cache then reads 0, and the next call reads the
/// real clock and wakes the refresher.
#[inline]
pub fn now_millis() -> u64 {
    // Only the first read after the refresher looked writes: a line every
    // core keeps shared under load.
    if !CLOCK_READ.load(Ordering::Relaxed) {
        CLOCK_READ.store(true, Ordering::Relaxed);
    }
    let t = CLOCK.load(Ordering::Relaxed);
    if t != 0 {
        t
    } else {
        clock_asleep()
    }
}

/// The cached time; 0 while there is no refresher running (not started
/// yet, asleep, or it could not start).
static CLOCK: AtomicU64 = AtomicU64::new(0);
/// The latest time handed out: the floor of every later one.
static CLOCK_LAST: AtomicU64 = AtomicU64::new(0);
/// Someone read the time since the refresher last looked.
static CLOCK_READ: AtomicBool = AtomicBool::new(false);
static CLOCK_THREAD: OnceLock<Option<std::thread::Thread>> = OnceLock::new();
/// Refreshes without a reader before the refresher sleeps.
const CLOCK_IDLE_TICKS: u32 = 100;

fn wall_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// The real clock, never below a time already handed out: a wall clock
/// stepped back must not make a TTL already judged expired come back to
/// life.
fn monotonic_millis() -> u64 {
    let now = wall_millis();
    CLOCK_LAST.fetch_max(now, Ordering::Relaxed).max(now)
}

#[cold]
fn clock_asleep() -> u64 {
    let refresher = CLOCK_THREAD.get_or_init(|| {
        let spawned = std::thread::Builder::new()
            .name("solikv-clock".into())
            .spawn(|| loop {
                CLOCK.store(monotonic_millis(), Ordering::Relaxed);
                for _ in 0..CLOCK_IDLE_TICKS {
                    std::thread::sleep(Duration::from_millis(1));
                    CLOCK.store(monotonic_millis(), Ordering::Relaxed);
                }
                if CLOCK_READ.swap(false, Ordering::Relaxed) {
                    continue;
                }
                // Nobody asked: calls read the real clock until one wakes
                // this thread (an unpark before the park is not lost).
                CLOCK.store(0, Ordering::Relaxed);
                std::thread::park();
            });
        match spawned {
            Ok(handle) => Some(handle.thread().clone()),
            Err(e) => {
                tracing::error!("clock thread: {e}; reading the time per call");
                None
            }
        }
    });
    if let Some(t) = refresher {
        t.unpark();
    }
    monotonic_millis()
}

/// Current time in seconds since UNIX epoch.
#[inline]
pub fn now_secs() -> u64 {
    now_millis() / 1000
}

/// Command response type for all operations.
#[derive(Debug, Clone)]
pub enum CommandResponse {
    Ok,
    Nil,
    /// The null array (`*-1`): what Redis answers for "nothing" where the
    /// reply would otherwise be an array (`BLPOP` timing out, `LMPOP` and
    /// `XREAD` finding nothing).
    NilArray,
    Integer(i64),
    BulkString(Bytes),
    SimpleString(Bytes),
    Array(Vec<CommandResponse>),
    Error(String),
    Queued,
    // RESP3 types. Commands produce the RESP2 shapes above; a connection
    // that said `HELLO 3` gets them re-typed as these (see the engine's
    // `resp3` module), and an encoder for RESP2 flattens them back.
    /// `,1.5` — a bulk string in RESP2.
    Double(f64),
    /// `#t` — `:1`/`:0` in RESP2.
    Bool(bool),
    /// `%n` — a flat array of key, value, … in RESP2.
    Map(Vec<(CommandResponse, CommandResponse)>),
    /// `~n` — an array in RESP2.
    Set(Vec<CommandResponse>),
    /// Member/score pairs (`ZRANGE … WITHSCORES`): an array of 2-element
    /// arrays in RESP3, flat in RESP2.
    Pairs(Vec<(CommandResponse, CommandResponse)>),
    /// `=n\r\ntxt:…` — a bulk string in RESP2.
    Verbatim(&'static str, Bytes),
    /// `>n` — out-of-band data (pub/sub, invalidations); an array in RESP2.
    Push(Vec<CommandResponse>),
}

/// A double as Redis prints it in a reply (`ZSCORE`, `INCRBYFLOAT`, RESP3
/// `,` doubles): whole numbers without a fraction, otherwise the shortest
/// representation that reads back the same.
pub fn format_double(d: f64) -> String {
    if d.is_infinite() {
        return if d > 0.0 { "inf" } else { "-inf" }.to_string();
    }
    if d.is_nan() {
        return "nan".to_string();
    }
    if d == d.trunc() && d.abs() < 1e15 {
        format!("{}", d as i64)
    } else {
        format!("{}", d)
    }
}

impl CommandResponse {
    pub fn ok() -> Self {
        CommandResponse::Ok
    }

    pub fn nil() -> Self {
        CommandResponse::Nil
    }

    pub fn integer(n: i64) -> Self {
        CommandResponse::Integer(n)
    }

    pub fn bulk(data: Bytes) -> Self {
        CommandResponse::BulkString(data)
    }

    pub fn bulk_string(s: &str) -> Self {
        CommandResponse::BulkString(Bytes::from(s.to_string()))
    }

    pub fn simple(s: &str) -> Self {
        CommandResponse::SimpleString(Bytes::from(s.to_string()))
    }

    pub fn error(msg: impl Into<String>) -> Self {
        CommandResponse::Error(msg.into())
    }

    pub fn array(items: Vec<CommandResponse>) -> Self {
        CommandResponse::Array(items)
    }

    pub fn wrong_type() -> Self {
        CommandResponse::Error(
            "WRONGTYPE Operation against a key holding the wrong kind of value".to_string(),
        )
    }

    pub fn wrong_arity(cmd: &str) -> Self {
        CommandResponse::Error(format!(
            "ERR wrong number of arguments for '{}' command",
            cmd
        ))
    }

    pub fn syntax_error() -> Self {
        CommandResponse::Error("ERR syntax error".to_string())
    }

    pub fn is_error(&self) -> bool {
        matches!(self, CommandResponse::Error(_))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A refresher that went to sleep (the cache reads 0) still answers
    /// with the real time, never below what it handed out, and the call
    /// wakes it: the cache is filled again.
    #[test]
    fn an_idle_clock_answers_and_wakes_its_refresher() {
        let before = now_millis();
        CLOCK.store(0, Ordering::Relaxed);
        let now = now_millis();
        assert!(now >= before);
        assert!(now.abs_diff(wall_millis()) < 1_000);
        let start = std::time::Instant::now();
        while CLOCK.load(Ordering::Relaxed) == 0 {
            assert!(start.elapsed() < Duration::from_secs(5), "never woke up");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert!(now_millis() >= now);
    }

    #[test]
    fn test_key_entry_no_expiry() {
        let entry = KeyEntry::new(RedisValue::String(Bytes::from("hello")));
        assert!(!entry.is_expired());
        assert_eq!(entry.type_name(), "string");
    }

    #[test]
    fn test_key_entry_expired() {
        let entry = KeyEntry::with_expiry(RedisValue::String(Bytes::from("hello")), 1);
        assert!(entry.is_expired());
    }

    #[test]
    fn test_key_entry_not_expired() {
        let entry = KeyEntry::with_expiry(
            RedisValue::String(Bytes::from("hello")),
            now_millis() + 100_000,
        );
        assert!(!entry.is_expired());
    }

    #[test]
    fn test_zset_value() {
        let mut zs = ZSetValue::new();
        assert!(zs.insert(1.0, Bytes::from("a")));
        assert!(zs.insert(2.0, Bytes::from("b")));
        assert!(!zs.insert(1.5, Bytes::from("a"))); // update
        assert_eq!(zs.len(), 2);
        assert_eq!(zs.score(&Bytes::from("a")), Some(1.5));
        assert!(zs.remove(&Bytes::from("a")));
        assert_eq!(zs.len(), 1);
    }

    #[test]
    fn test_type_names() {
        assert_eq!(
            KeyEntry::new(RedisValue::String(Bytes::from(""))).type_name(),
            "string"
        );
        assert_eq!(
            KeyEntry::new(RedisValue::List(VecDeque::new())).type_name(),
            "list"
        );
        assert_eq!(KeyEntry::new(RedisValue::new_hash()).type_name(), "hash");
        assert_eq!(KeyEntry::new(RedisValue::new_set()).type_name(), "set");
        assert_eq!(KeyEntry::new(RedisValue::new_zset()).type_name(), "zset");
        assert_eq!(
            KeyEntry::new(RedisValue::stream(StreamValue::new())).type_name(),
            "stream"
        );
        assert_eq!(
            KeyEntry::new(RedisValue::hll(HyperLogLogValue::new())).type_name(),
            "string"
        );
        assert_eq!(
            KeyEntry::new(RedisValue::bloom(BloomFilterValue::with_capacity(
                100, 0.01
            )))
            .type_name(),
            "string"
        );
    }
}
