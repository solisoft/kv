//! Coverage of `ShardStore`'s keyspace management (expiry, eviction,
//! databases, cluster slots, stepped snapshots) and of the plain value types,
//! through the crate's public API.

use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use solikv_core::extra_ops::object_encoding;
use solikv_core::incmap::{IncMap, IncSet};
use solikv_core::keyspace::hash_slot;
use solikv_core::store::{
    glob_match_pub, EvictionPolicy, ExpireCond, SnapshotEncoders, ValueWriter,
};
use solikv_core::*;

/// `access::set_lfu` is process-wide: tests that switch it, or that rank
/// keys by LRU idle time, hold this.
static ACCESS_MODE: Mutex<()> = Mutex::new(());

/// `CommandResponse` has no `PartialEq` (it holds doubles): compare the
/// debug forms.
macro_rules! assert_resp {
    ($a:expr, $b:expr $(,)?) => {
        assert_eq!(format!("{:?}", $a), format!("{:?}", $b))
    };
}

fn mode_lock() -> std::sync::MutexGuard<'static, ()> {
    ACCESS_MODE.lock().unwrap_or_else(|e| e.into_inner())
}

fn b(v: &str) -> Bytes {
    Bytes::from(v.to_string())
}

fn s(v: &str) -> RedisValue {
    RedisValue::String(b(v))
}

fn past() -> u64 {
    now_millis() - 1_000
}

fn string_of(store: &mut ShardStore, key: &str) -> Option<Bytes> {
    match &store.get(&b(key))?.value {
        RedisValue::String(v) => Some(v.clone()),
        other => panic!("{key}: not a string: {other:?}"),
    }
}

fn bulk(r: &CommandResponse) -> Bytes {
    match r {
        CommandResponse::BulkString(v) => v.clone(),
        other => panic!("not a bulk string: {other:?}"),
    }
}

fn array(r: CommandResponse) -> Vec<CommandResponse> {
    match r {
        CommandResponse::Array(v) => v,
        other => panic!("not an array: {other:?}"),
    }
}

fn is_wrongtype(r: &CommandResponse) -> bool {
    matches!(r, CommandResponse::Error(e) if e.starts_with("WRONGTYPE"))
}

// ---- Snapshot test encoders: `db/key=value;`, lists as `a,b,c` ----

fn enc(out: &mut Vec<u8>, cur_db: &mut u32, db: u32, key: &[u8], e: &KeyEntry) {
    *cur_db = db;
    out.extend_from_slice(format!("{db}/").as_bytes());
    out.extend_from_slice(key);
    out.push(b'=');
    match &e.value {
        RedisValue::String(v) => out.extend_from_slice(v),
        RedisValue::List(l) => {
            let items: Vec<&[u8]> = l.iter().map(|x| x.as_ref()).collect();
            out.extend_from_slice(&items.join(&b","[..]));
        }
        other => out.extend_from_slice(format!("<{}>", other_type(other)).as_bytes()),
    }
    out.push(b';');
}

fn other_type(v: &RedisValue) -> &'static str {
    KeyEntry::new(v.clone()).type_name()
}

struct ListSlices {
    pos: usize,
}

impl ValueWriter for ListSlices {
    fn step(&mut self, out: &mut Vec<u8>, value: &RedisValue, budget: usize) -> (usize, bool) {
        let RedisValue::List(l) = value else {
            return (0, true);
        };
        let end = l.len().min(self.pos.saturating_add(budget.max(1)));
        for (i, item) in l.range(self.pos..end).enumerate() {
            if self.pos + i > 0 {
                out.push(b',');
            }
            out.extend_from_slice(item);
        }
        let n = end - self.pos;
        self.pos = end;
        if end == l.len() {
            out.push(b';');
        }
        (n, end == l.len())
    }
}

fn large_lists(db: u32, key: &[u8], e: &KeyEntry) -> Option<(Vec<u8>, Box<dyn ValueWriter>)> {
    match &e.value {
        RedisValue::List(l) if l.len() >= 10 => {
            let mut head = format!("{db}/").into_bytes();
            head.extend_from_slice(key);
            head.push(b'=');
            Some((head, Box::new(ListSlices { pos: 0 })))
        }
        _ => None,
    }
}

const ENCODERS: SnapshotEncoders = SnapshotEncoders {
    whole: enc,
    large: Some(large_lists),
};

/// `db/key` → value; panics if an entry appears twice.
fn parse_snapshot(out: &[u8]) -> BTreeMap<String, String> {
    let text = String::from_utf8(out.to_vec()).unwrap();
    let mut m = BTreeMap::new();
    for rec in text.split(';').filter(|r| !r.is_empty()) {
        let (k, v) = rec.split_once('=').unwrap();
        assert!(
            m.insert(k.to_string(), v.to_string()).is_none(),
            "{k} twice"
        );
    }
    m
}

fn run_snapshot(store: &mut ShardStore, budget: usize) -> Vec<u8> {
    let mut out = Vec::new();
    loop {
        let (chunk, done) = store.snapshot_step(budget);
        out.extend(chunk);
        if done {
            return out;
        }
    }
}

fn big_list(n: usize) -> RedisValue {
    RedisValue::List((0..n).map(|i| b(&format!("e{i}"))).collect())
}

fn joined(n: usize) -> String {
    (0..n)
        .map(|i| format!("e{i}"))
        .collect::<Vec<_>>()
        .join(",")
}

// ---- Eviction policies ----

#[test]
fn eviction_policy_names_round_trip() {
    let names = [
        "noeviction",
        "allkeys-lru",
        "volatile-lru",
        "allkeys-lfu",
        "volatile-lfu",
        "allkeys-random",
        "volatile-random",
        "volatile-ttl",
    ];
    for n in names {
        let p = EvictionPolicy::parse(n).unwrap();
        assert_eq!(p.name(), n);
        assert_eq!(EvictionPolicy::parse(&n.to_uppercase()), Some(p));
        assert_eq!(p.is_lfu(), n.ends_with("-lfu"));
    }
    assert_eq!(EvictionPolicy::parse("allkeys-sometimes"), None);
    assert_eq!(EvictionPolicy::default(), EvictionPolicy::NoEviction);
}

#[test]
fn evictable_and_ttl_random_eviction() {
    let mut store = ShardStore::new();
    store.set(b("a"), s("1"), None);
    store.set(b("b"), s("2"), None);
    store.set(b("soon"), s("3"), Some(10_000));
    store.select(1);
    store.set(b("late"), s("4"), Some(1_000_000));
    store.set(b("e"), s("5"), None);
    store.select(0);

    assert_eq!(store.evictable(EvictionPolicy::AllKeysLru), 5);
    assert_eq!(store.evictable(EvictionPolicy::VolatileTtl), 2);
    assert_eq!(store.evict_one(EvictionPolicy::NoEviction, 5), None);

    // Nearest to expiring first; 200 samples over two databases cannot
    // all miss it (probability 2^-200).
    assert_eq!(
        store.evict_one(EvictionPolicy::VolatileTtl, 200),
        Some((0, b("soon")))
    );
    assert!(store.get(&b("soon")).is_none());
    assert_eq!(store.expires_of(0), 0);
    // The only volatile key left, wherever it is.
    assert_eq!(
        store.evict_one(EvictionPolicy::VolatileRandom, 5),
        Some((1, b("late")))
    );
    assert_eq!(store.evictable(EvictionPolicy::VolatileLru), 0);
    assert_eq!(store.evict_one(EvictionPolicy::VolatileLru, 5), None);

    // allkeys-random takes any key.
    let (db, key) = store.evict_one(EvictionPolicy::AllKeysRandom, 5).unwrap();
    assert!(store.peek_in(db, &key).is_none());
    assert_eq!(store.evictable(EvictionPolicy::AllKeysRandom), 2);
    store.evict_one(EvictionPolicy::AllKeysRandom, 5).unwrap();
    store.evict_one(EvictionPolicy::AllKeysRandom, 5).unwrap();
    assert_eq!(store.evict_one(EvictionPolicy::AllKeysRandom, 5), None);
}

#[test]
fn lru_and_lfu_eviction_pick_the_coldest_key() {
    let _g = mode_lock();
    access::set_lfu(false);
    let mut store = ShardStore::new();
    let mut idle = KeyEntry::new(s("x"));
    idle.access = access::with_idle(10_000);
    store.insert_entry(b("idle"), idle);
    store.set(b("fresh1"), s("y"), None);
    store.set(b("fresh2"), s("z"), None);
    assert_eq!(
        store.evict_one(EvictionPolicy::AllKeysLru, 300),
        Some((0, b("idle")))
    );

    access::set_lfu(true);
    let result = std::panic::catch_unwind(|| {
        assert!(access::is_lfu());
        let mut store = ShardStore::new();
        for (k, freq) in [("hot", 200), ("warm", 100), ("cold", 0)] {
            let mut e = KeyEntry::with_expiry(s(k), now_millis() + 100_000);
            e.access = access::with_freq(freq);
            store.insert_entry(b(k), e);
        }
        assert_eq!(
            store.evict_one(EvictionPolicy::VolatileLfu, 300),
            Some((0, b("cold")))
        );
        assert_eq!(
            store.evict_one(EvictionPolicy::AllKeysLfu, 300),
            Some((0, b("warm")))
        );
        // A saturated counter stays saturated.
        assert_eq!(access::touched(access::with_freq(255)) & 0xFF, 255);
        assert_eq!(access::with_freq(1000) & 0xFF, 255);
    });
    access::set_lfu(false);
    result.unwrap();
}

#[test]
fn access_clock_wraparound() {
    // An access stamped "after" now (the 24-bit clock wrapped since):
    // counted across the wrap rather than going negative.
    let now = access::lru_clock();
    let idle = access::idle_secs(access::CLOCK_MAX);
    assert!(
        idle >= now as u64 && idle <= now as u64 + 2,
        "{idle} vs {now}"
    );

    // LFU minutes wrap at 16 bits: a stamp one minute "ahead" is ~45 days
    // old, so the counter has decayed to nothing.
    for _ in 0..5 {
        let before = (now_millis() / 60_000) as u32 & 0xFFFF;
        let ahead = (before + 1) & 0xFFFF;
        let d = access::decayed((ahead << 8) | 200);
        let after = (now_millis() / 60_000) as u32 & 0xFFFF;
        if before == after {
            assert_eq!(d, 0);
            return;
        }
    }
    panic!("minute kept changing");
}

// ---- Cluster slots ----

#[test]
fn slot_counts_with_and_without_the_index() {
    let mut store = ShardStore::new();
    for k in ["{tag}a", "{tag}b", "{tag}c", "other"] {
        store.set(b(k), s("v"), None);
    }
    let slot = hash_slot(b"tag");
    let check = |store: &ShardStore| {
        assert_eq!(store.count_in_slot(slot), 3);
        let mut keys = store.keys_in_slot(slot, 10);
        keys.sort();
        assert_eq!(keys, vec![b("{tag}a"), b("{tag}b"), b("{tag}c")]);
        assert_eq!(store.keys_in_slot(slot, 2).len(), 2);
        assert_eq!(store.count_in_slot(hash_slot(b"other")), 1);
    };
    // Without the index: a scan of database 0.
    check(&store);
    store.enable_slot_index();
    store.enable_slot_index(); // idempotent
    check(&store);
    store.del(&b("{tag}a"));
    assert_eq!(store.count_in_slot(slot), 2);
    store.del(&b("other"));
    assert_eq!(store.count_in_slot(hash_slot(b"other")), 0);
    assert!(store.keys_in_slot(hash_slot(b"other"), 5).is_empty());
}

// ---- Databases ----

#[test]
fn swapdb_with_itself_and_move_key_cases() {
    let mut store = ShardStore::new();
    store.set(b("k"), s("zero"), None);
    store.swap_db(0, 0);
    assert_eq!(string_of(&mut store, "k"), Some(b("zero")));

    // To the selected database, or of a missing key: no.
    assert!(!store.move_key(&b("k"), 0));
    assert!(!store.move_key(&b("missing"), 1));

    // Target holds a live key of that name: refused, nothing moves.
    store.insert_entry_in(1, b("k"), KeyEntry::new(s("one")));
    store.select(0);
    assert!(!store.move_key(&b("k"), 1));
    assert_eq!(string_of(&mut store, "k"), Some(b("zero")));

    // Target holds an expired one: it is replaced.
    store.insert_entry_in(2, b("k"), KeyEntry::with_expiry(s("stale"), past()));
    store.select(0);
    assert!(store.move_key(&b("k"), 2));
    assert!(store.get(&b("k")).is_none());
    store.select(2);
    assert_eq!(string_of(&mut store, "k"), Some(b("zero")));
    assert_eq!(store.pttl(&b("k")), -1);
    assert_eq!(store.db_span(), 3);
}

#[test]
fn move_over_an_expired_key_during_a_snapshot_keeps_both_old_values() {
    let mut store = ShardStore::new();
    store.set(b("k"), s("src"), None);
    store.insert_entry_in(1, b("k"), KeyEntry::with_expiry(s("stale"), past()));
    store.select(0);
    assert!(store.begin_snapshot(enc));
    assert!(store.move_key(&b("k"), 1));
    let snap = parse_snapshot(&run_snapshot(&mut store, 100));
    assert_eq!(snap.get("0/k").map(String::as_str), Some("src"));
    assert_eq!(snap.get("1/k").map(String::as_str), Some("stale"));
    assert_eq!(snap.len(), 2);
    assert!(store.peek_in(0, b"k").is_none());
    assert_eq!(
        store.peek_in(1, b"k").map(|e| e.type_name()),
        Some("string")
    );
}

#[test]
fn whole_store_accessors() {
    let mut store = ShardStore::default();
    assert_eq!(store.random_key(), None);
    store.set(b("a"), s("1"), Some(100_000));
    store.set(b("b"), s("2"), None);
    store.insert_entry_in(3, b("c"), KeyEntry::new(s("3")));
    store.select(0);
    assert_eq!(store.dbsize_of(0), 2);
    assert_eq!(store.dbsize_of(3), 1);
    assert_eq!(store.dbsize_of(9), 0);
    assert_eq!(store.expires_of(0), 1);
    assert_eq!(store.expires_of(9), 0);

    let mut here: Vec<_> = store.iter().map(|(k, _)| k.clone()).collect();
    here.sort();
    assert_eq!(here, vec![b("a"), b("b")]);
    let mut all: Vec<_> = store.iter_all().map(|(db, k, _)| (db, k.clone())).collect();
    all.sort();
    assert_eq!(all, vec![(0, b("a")), (0, b("b")), (3, b("c"))]);
    assert!(store.peek(b"a").is_some());
    assert!(store.peek(b"c").is_none());
    let rk = store.random_key().unwrap();
    assert!(rk == b("a") || rk == b("b"));

    let mut drained: Vec<_> = store
        .drain_entries()
        .into_iter()
        .map(|(db, k, _)| (db, k))
        .collect();
    drained.sort();
    assert_eq!(drained, vec![(0, b("a")), (0, b("b")), (3, b("c"))]);
    assert_eq!(store.dbsize(), 0);
    assert_eq!(store.iter_all().count(), 0);

    assert!(glob_match_pub("user:*:name", "user:42:name"));
    assert!(glob_match_pub("h?llo", "hello"));
    assert!(!glob_match_pub("h?llo", "heello"));
}

// ---- Expiry ----

#[test]
fn lazy_expiry_through_every_entry_point() {
    let mut store = ShardStore::new();
    for k in ["g", "e", "p", "a", "r", "x"] {
        store.set_with_absolute_expiry(b(k), s(k), past());
    }
    assert!(store.get_mut(&b("g")).is_none());
    assert!(!store.expire(&b("e"), 10_000));
    assert!(!store.persist(&b("p")));
    assert_eq!(store.access_of(&b("a")), None);
    assert!(store.remove_live(&b("r")).is_none());
    assert!(!store.expire_at(&b("x"), now_millis() + 10_000));
    let mut expired = std::mem::take(&mut store.expired_buffer);
    expired.sort();
    let want: Vec<(u32, Bytes)> = ["a", "e", "g", "p", "r", "x"]
        .iter()
        .map(|k| (0, b(k)))
        .collect();
    assert_eq!(expired, want);
    assert_eq!(store.dbsize(), 0);

    // Missing keys.
    assert!(!store.expire(&b("nope"), 1));
    assert!(!store.persist(&b("nope")));
    assert_eq!(store.pttl(&b("nope")), -2);
    assert_eq!(store.ttl(&b("nope")), -2);
    assert_eq!(store.access_of(&b("nope")), None);
    assert!(store.remove_live(&b("nope")).is_none());

    // Live ones.
    store.set(b("live"), s("v"), None);
    assert!(!store.persist(&b("live")), "no TTL to remove");
    assert!(store.access_of(&b("live")).is_some());
    assert!(store.touch_key(&b("live")));
    assert!(!store.touch_key(&b("nope")));
    assert!(matches!(
        store.remove_live(&b("live")).map(|e| e.value),
        Some(RedisValue::String(v)) if v == b("v")
    ));
}

#[test]
fn expire_conditions() {
    let mut store = ShardStore::new();
    let none = ExpireCond::default();
    let now = now_millis();
    assert!(!store.expire_cond(&b("missing"), now + 1000, none));

    store.set(b("k"), s("v"), None);
    // GT: no TTL counts as infinite, nothing is greater. XX: needs a TTL.
    let gt = ExpireCond { gt: true, ..none };
    let lt = ExpireCond { lt: true, ..none };
    let nx = ExpireCond { nx: true, ..none };
    let xx = ExpireCond { xx: true, ..none };
    assert!(!store.expire_cond(&b("k"), now + 10_000, gt));
    assert!(!store.expire_cond(&b("k"), now + 10_000, xx));
    assert!(store.expire_cond(&b("k"), now + 10_000, nx));
    assert!(!store.expire_cond(&b("k"), now + 5_000, nx));
    // LT: only an earlier deadline.
    assert!(!store.expire_cond(&b("k"), now + 20_000, lt));
    assert!(store.expire_cond(&b("k"), now + 5_000, lt));
    let pttl = store.pttl(&b("k"));
    assert!(pttl > 0 && pttl <= 5_000, "{pttl}");
    assert!(store.expire_cond(&b("k"), now + 50_000, gt));
    assert!(store.ttl(&b("k")) > 45);
    assert!(store.persist(&b("k")));
    assert_eq!(store.ttl(&b("k")), -1);
    // A deadline already passed deletes the key.
    assert!(store.expire_cond(&b("k"), 1, none));
    assert!(!store.exists(&b("k")));
}

#[test]
fn loading_freezes_expiry() {
    let mut store = ShardStore::new();
    store.set_with_absolute_expiry(b("k"), s("v"), past());
    {
        let _g = LoadingGuard::default();
        assert!(is_loading());
        // Present while loading, but its deadline has passed.
        assert!(store.get(&b("k")).is_some());
        assert_eq!(store.pttl(&b("k")), -2);
        assert!(store.run_active_expiry().is_empty());
    }
    assert!(!is_loading());
    assert!(store.get(&b("k")).is_none());
}

#[test]
fn keys_and_scan_skip_expired_keys() {
    let mut store = ShardStore::new();
    store.set(b("live1"), s("v"), None);
    store.set_with_absolute_expiry(b("dead1"), s("v"), past());
    store.set(b("live2"), RedisValue::new_set(), None);
    store.set_with_absolute_expiry(b("dead2"), s("v"), past());

    let mut keys = store.keys("*");
    keys.sort();
    assert_eq!(keys, vec![b("live1"), b("live2")]);
    assert_eq!(store.keys("live?"), store.keys("live*"));
    assert_eq!(store.dbsize(), 4, "KEYS does not reclaim");

    // A replica keeps expired keys (reads as missing) until its master's DEL.
    store.set_replica_expiry(true);
    let (cursor, mut got) = store.scan(0, None, 100);
    assert_eq!(cursor, 0);
    got.sort();
    assert_eq!(got, vec![b("live1"), b("live2")]);
    assert_eq!(store.dbsize(), 4);
    assert!(store.get(&b("dead1")).is_none());
    assert_eq!(store.dbsize(), 4);
    assert!(store.run_active_expiry().is_empty());

    store.set_replica_expiry(false);
    let (_, got) = store.scan_typed(0, Some("*"), Some("SET"), 100);
    assert_eq!(got, vec![b("live2")]);
    assert_eq!(store.dbsize(), 2, "SCAN reclaims what it met");
    let mut expired: Vec<_> = store.expired_buffer.drain(..).map(|(_, k)| k).collect();
    expired.sort();
    assert_eq!(expired, vec![b("dead1"), b("dead2")]);
}

#[test]
fn client_pause_holds_expiry() {
    let mut store = ShardStore::new();
    let hold = Arc::new(AtomicU64::new(now_millis() + 60_000));
    store.set_expiry_hold(hold.clone());
    store.set_with_absolute_expiry(b("k"), s("v"), past());
    assert!(store.get(&b("k")).is_none());
    assert_eq!(store.dbsize(), 1, "kept while paused");
    assert!(store
        .active_expire_cycle(Duration::from_millis(50))
        .is_empty());
    hold.store(0, std::sync::atomic::Ordering::Relaxed);
    assert!(store.get(&b("k")).is_none());
    assert_eq!(store.dbsize(), 0);
}

#[test]
fn active_expiry_reaches_every_database() {
    let mut store = ShardStore::new();
    for i in 0..60 {
        store.set_with_absolute_expiry(b(&format!("d0:{i}")), s("v"), past());
    }
    store.set(b("keep"), s("v"), Some(100_000));
    store.select(2);
    for i in 0..5 {
        store.set_with_absolute_expiry(b(&format!("d2:{i}")), s("v"), past());
    }
    store.select(0);
    let mut removed = Vec::new();
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    while store.dbsize_of(0) > 1 || store.dbsize_of(2) > 0 {
        assert!(std::time::Instant::now() < deadline);
        removed.extend(store.active_expire_cycle(Duration::from_secs(1)));
    }
    assert_eq!(removed.len(), 65);
    assert_eq!(removed.iter().filter(|(db, _)| *db == 2).count(), 5);
    assert!(store.exists(&b("keep")));
    // Nothing left to do.
    assert!(store.run_active_expiry().is_empty());
}

// ---- Hash field expiry, at the keyspace level ----

fn hash_with(fields: &[(&str, &str)]) -> HashValue {
    fields.iter().map(|(f, v)| (b(f), b(v))).collect()
}

#[test]
fn a_hash_write_drops_due_fields_first() {
    let mut store = ShardStore::new();
    let mut h = hash_with(&[("old", "1"), ("keep", "2")]);
    assert!(h.set_field_ttl(&b("old"), past()));
    store.set(b("h"), RedisValue::hash(h), None);
    assert_resp!(
        store.hash_hset(&b("h"), vec![(b("new"), b("3"))]),
        CommandResponse::Integer(1)
    );
    assert_eq!(store.expired_fields, vec![(0, b("h"), vec![b("old")])]);
    let mut fields: Vec<Bytes> = array(store.hash_hkeys(&b("h"))).iter().map(bulk).collect();
    fields.sort();
    assert_eq!(fields, vec![b("keep"), b("new")]);
}

#[test]
fn active_field_expiry_skips_stale_and_not_yet_due_hashes() {
    let mut store = ShardStore::new();
    // Field due in a minute: the cycle looks and leaves it.
    let mut h = hash_with(&[("f", "1")]);
    h.set_field_ttl(&b("f"), now_millis() + 60_000);
    store.set(b("later"), RedisValue::hash(h), None);
    // Registered for field expiry, then overwritten by a string.
    let mut h = hash_with(&[("f", "1")]);
    h.set_field_ttl(&b("f"), now_millis() + 60_000);
    store.set(b("was_hash"), RedisValue::hash(h), None);
    store.set(b("was_hash"), s("now a string"), None);
    // Due: removed, and the empty hash with it.
    let mut h = hash_with(&[("f", "1")]);
    h.set_field_ttl(&b("f"), past());
    store.set(b("due"), RedisValue::hash(h), None);

    // Sampling is random: enough cycles that every hash is met (a miss
    // in all of them has probability (2/3)^600).
    for _ in 0..200 {
        store.active_expire_cycle(Duration::from_secs(1));
    }
    assert_eq!(store.expired_fields, vec![(0, b("due"), vec![b("f")])]);
    assert!(!store.exists(&b("due")));
    assert_eq!(string_of(&mut store, "was_hash"), Some(b("now a string")));
    assert_resp!(
        store.hash_hget(&b("later"), &b("f")),
        CommandResponse::BulkString(b("1"))
    );
}

// ---- Stepped snapshots ----

#[test]
fn snapshot_lifecycle() {
    let mut store = ShardStore::new();
    assert_eq!(store.snapshot_step(10), (Vec::new(), true));
    for i in 0..10 {
        store.set(b(&format!("k{i}")), s(&format!("v{i}")), None);
    }
    assert!(store.begin_snapshot(enc));
    assert!(!store.begin_snapshot(enc), "one at a time");
    let dbg = format!("{store:?}");
    assert!(dbg.contains("Snapshot") && dbg.contains("epoch"), "{dbg}");
    assert!(dbg.contains("IncMap"), "{dbg}");
    let (chunk, done) = store.snapshot_step(3);
    assert!(!done);
    assert_eq!(parse_snapshot(&chunk).len(), 3);
    store.abort_snapshot();
    assert!(!store.snapshot_running());
    assert_eq!(store.snapshot_step(3), (Vec::new(), true));

    // A fresh snapshot after the abort sees everything once.
    assert!(store.begin_snapshot(enc));
    // Written before the walk reaches it: saved as it was, then skipped by
    // the walk.
    if let Some(e) = store.get_mut(&b("k0")) {
        e.value = s("changed");
    }
    let snap = parse_snapshot(&run_snapshot(&mut store, 2));
    assert_eq!(snap.len(), 10);
    assert_eq!(snap.get("0/k0").map(String::as_str), Some("v0"));
    assert_eq!(string_of(&mut store, "k0"), Some(b("changed")));
}

#[test]
fn large_value_in_another_database_is_sliced() {
    let mut store = ShardStore::new();
    store.set(b("small"), s("v"), None);
    store.select(1);
    store.set(b("big"), big_list(500), None);
    store.set(b("other"), s("o"), None);
    store.select(0);
    assert!(store.begin_snapshot_with(ENCODERS));

    let mut out = Vec::new();
    let mut steps = 0;
    let mut saw_pending = false;
    loop {
        let (chunk, done) = store.snapshot_step(1);
        out.extend(chunk);
        steps += 1;
        if done {
            break;
        }
        let dbg = format!("{store:?}");
        saw_pending |= dbg.contains("\"big\"") || dbg.contains("b\"big\"");
    }
    assert!(saw_pending, "the large entry never showed as pending");
    assert!(steps > 500 / 16, "not sliced: {steps} steps");
    let snap = parse_snapshot(&out);
    assert_eq!(snap.get("1/big"), Some(&joined(500)));
    assert_eq!(snap.get("1/other").map(String::as_str), Some("o"));
    assert_eq!(snap.get("0/small").map(String::as_str), Some("v"));
}

#[test]
fn eviction_and_expiry_in_a_parked_database_during_a_snapshot() {
    let mut store = ShardStore::new();
    store.set(b("a"), s("0"), None);
    store.select(1);
    store.set(b("victim"), s("1"), None);
    store.set_with_absolute_expiry(b("dying"), s("2"), past());
    store.select(0);
    store.del(&b("a"));
    assert!(store.begin_snapshot(enc));
    // Database 0 is empty: the only volatile key is in database 1.
    let removed = store.active_expire_cycle(Duration::from_secs(1));
    assert_eq!(removed, vec![(1, b("dying"))]);
    assert_eq!(
        store.evict_one(EvictionPolicy::AllKeysRandom, 1),
        Some((1, b("victim")))
    );
    let snap = parse_snapshot(&run_snapshot(&mut store, 100));
    assert_eq!(snap.get("1/victim").map(String::as_str), Some("1"));
    assert_eq!(snap.get("1/dying").map(String::as_str), Some("2"));
    assert_eq!(snap.len(), 2);
}

// ---- Value types ----

#[test]
fn hash_value_field_ttls() {
    let mut h = hash_with(&[("a", "1"), ("b", "2")]);
    assert_eq!(h.len(), 2);
    assert!(!h.set_field_ttl(&b("zz"), 5), "no such field");
    assert!(h.purge_expired(now_millis()).is_empty(), "no TTLs");
    assert!(!h.persist_field(b"a"));
    assert!(h.set_field_ttl(&b("a"), 100));
    assert!(h.set_field_ttl(&b("b"), 200));
    assert_eq!(h.field_ttl(b"a"), Some(100));
    assert_eq!(h.field_ttls().count(), 2);
    assert!(!h.needs_purge(50));
    assert!(h.needs_purge(150));
    assert!(h.persist_field(b"b"));
    assert!(!h.persist_field(b"b"));
    assert_eq!(h.purge_expired(150), vec![b("a")]);
    assert!(!h.has_field_ttls());
    assert_eq!(h.len(), 1);
    // Overwriting a field drops its TTL.
    h.set_field_ttl(&b("b"), 300);
    h.insert(b("b"), b("x"));
    assert_eq!(h.field_ttl(b"b"), None);
    assert!(!h.insert_if_absent(b("b"), b("y")));
    assert!(h.insert_if_absent(b("c"), b("z")));
    assert_eq!(h.swap_remove(b"nope"), None);
}

#[test]
fn zset_value_basics() {
    let mut z = ZSetValue::new();
    assert!(z.is_empty());
    assert!(z.insert(1.0, b("a")));
    assert!(!z.remove(&b("missing")));
    assert!(z.remove(&b("a")));
    assert!(z.is_empty());
}

#[test]
fn defaults_and_small_helpers() {
    let st = StreamValue::default();
    assert!(st.is_empty());
    assert_eq!(st.len(), 0);
    assert_eq!(HyperLogLogValue::default().count(), 0);

    let secs = now_secs();
    let ms = now_millis();
    assert!(ms / 1000 >= secs && ms / 1000 <= secs + 1);

    assert_eq!(format_double(f64::INFINITY), "inf");
    assert_eq!(format_double(f64::NEG_INFINITY), "-inf");
    assert_eq!(format_double(f64::NAN), "nan");
    assert_eq!(format_double(3.0), "3");
    assert_eq!(format_double(-2.0), "-2");
    assert_eq!(format_double(1.5), "1.5");
    assert_eq!(format_double(1e20), "100000000000000000000");

    assert_eq!(BloomFilterValue::required_bits(0, 0.01), None);
    assert_eq!(BloomFilterValue::required_bits(10, 1.0), None);
    assert_eq!(BloomFilterValue::required_bits(10, 0.0), None);
    assert_eq!(BloomFilterValue::required_bits(u64::MAX, 1e-9), None);
    assert_eq!(BloomFilterValue::required_bits(1, 0.5), Some(8));
    let bits = BloomFilterValue::required_bits(1000, 0.01).unwrap();
    assert!((9500..9700).contains(&bits), "{bits}");

    assert!(CommandResponse::syntax_error().is_error());
    assert!(!CommandResponse::ok().is_error());
    assert_resp!(
        CommandResponse::wrong_arity("get"),
        CommandResponse::Error("ERR wrong number of arguments for 'get' command".into())
    );
}

#[test]
fn hll_large_range_correction() {
    // Every register at 14: the raw estimate (~1.94e8) is past 2^32/30, so
    // the large-range correction applies and raises it slightly.
    let mut h = HyperLogLogValue::new();
    h.registers.iter_mut().for_each(|r| *r = 14);
    let raw = 0.7213 / (1.0 + 1.079 / 16384.0) * 16384.0 * 16384.0;
    let n = h.count() as f64;
    assert!(n > raw && n < raw * 1.1, "{n} vs raw {raw}");
}

#[test]
fn loading_guard_nests() {
    assert!(!is_loading());
    {
        let _outer = LoadingGuard::new();
        {
            let _inner = LoadingGuard::default();
            assert!(is_loading());
        }
        assert!(is_loading(), "inner restores the outer state");
    }
    assert!(!is_loading());
}

// ---- IncMap / IncSet ----

#[test]
fn incmap_edges() {
    let mut m: IncMap<u32> = IncMap::default();
    assert!(m.get_index(0).is_none());
    assert!(m.get_index_mut(0).is_none());
    assert!(m.get_mut(b"x").is_none());
    assert!(m.swap_remove_index(0).is_none());
    for i in 0..100u32 {
        m.insert_full(b(&format!("k{i}")), i);
    }
    assert!(m.get_index(100).is_none());
    assert!(m.get_index_mut(100).is_none());
    *m.get_mut(b"k7").unwrap() += 1000;
    assert_eq!(m.get(b"k7"), Some(&1007));
    let dbg = format!("{m:?}");
    assert!(dbg.contains("IncMap") && dbg.contains("len: 100"), "{dbg}");
    // Drive any migration to its end.
    while m.rehash(64) {}
    assert!(!m.is_rehashing());
    assert_eq!(m.len(), 100);

    let mut set = IncSet::default();
    assert!(set.insert(b("x")));
    assert!(!set.insert(b("x")));
    assert!(set.insert(b("y")));
    let mut members: Vec<_> = set.iter().cloned().collect();
    members.sort();
    assert_eq!(members, vec![b("x"), b("y")]);
    assert!(set.swap_remove(b"x"));
    assert!(!set.contains(b"x"));
    assert_eq!(set.len(), 1);
}

// ---- Redis 7 read commands (extra_ops) ----

#[test]
fn extra_read_commands_on_missing_wrong_and_empty_values() {
    let mut store = ShardStore::new();
    store.set(b("str"), s("v"), None);
    let k = b("str");
    let m = [b("a")];
    assert!(is_wrongtype(&store.zset_zmscore(&k, &m)));
    assert!(is_wrongtype(&store.zset_zrandmember(&k, None, false)));
    assert!(is_wrongtype(&store.set_smismember(&k, &m)));
    assert!(is_wrongtype(&store.hash_hstrlen(&k, &m[0])));
    assert!(is_wrongtype(&store.hash_hrandfield(&k, Some(1), false)));

    let nope = b("nope");
    assert_resp!(
        array(store.zset_zmscore(&nope, &m)),
        vec![CommandResponse::Nil]
    );
    assert_resp!(
        store.zset_zrandmember(&nope, None, false),
        CommandResponse::Nil
    );
    assert!(array(store.zset_zrandmember(&nope, Some(3), true)).is_empty());
    assert_resp!(
        array(store.set_smismember(&nope, &[b("a"), b("b")])),
        vec![CommandResponse::Integer(0), CommandResponse::Integer(0)]
    );
    assert_resp!(
        store.hash_hstrlen(&nope, &m[0]),
        CommandResponse::Integer(0)
    );
    assert_resp!(
        store.hash_hrandfield(&nope, None, false),
        CommandResponse::Nil
    );
    assert!(array(store.hash_hrandfield(&nope, Some(-2), true)).is_empty());
    assert_resp!(store.object_encoding_of(&nope), CommandResponse::Nil);

    // Empty collections (only constructible directly): nothing to pick.
    store.set(b("ez"), RedisValue::new_zset(), None);
    store.set(b("eh"), RedisValue::new_hash(), None);
    assert_resp!(
        store.zset_zrandmember(&b("ez"), None, false),
        CommandResponse::Nil
    );
    assert!(array(store.zset_zrandmember(&b("ez"), Some(-3), false)).is_empty());
    assert_resp!(
        store.hash_hrandfield(&b("eh"), None, false),
        CommandResponse::Nil
    );
    assert!(array(store.hash_hrandfield(&b("eh"), Some(2), false)).is_empty());
}

#[test]
fn extra_read_commands_on_values() {
    let mut store = ShardStore::new();
    let mut z = ZSetValue::new();
    z.insert(1.5, b("a"));
    z.insert(2.0, b("b"));
    store.set(b("z"), RedisValue::zset(z), None);
    assert_resp!(
        array(store.zset_zmscore(&b("z"), &[b("a"), b("x"), b("b")])),
        vec![
            CommandResponse::BulkString(b("1.5")),
            CommandResponse::Nil,
            CommandResponse::BulkString(b("2")),
        ]
    );
    // Negative count: that many picks, repeats allowed, each with its score.
    let picks = array(store.zset_zrandmember(&b("z"), Some(-5), true));
    assert_eq!(picks.len(), 10);
    for pair in picks.chunks(2) {
        let (m, sc) = (bulk(&pair[0]), bulk(&pair[1]));
        assert!(
            (m == b("a") && sc == b("1.5")) || (m == b("b") && sc == b("2")),
            "{m:?} {sc:?}"
        );
    }
    // Positive count: distinct, at most the size.
    let picks = array(store.zset_zrandmember(&b("z"), Some(10), false));
    let mut names: Vec<Bytes> = picks.iter().map(bulk).collect();
    names.sort();
    assert_eq!(names, vec![b("a"), b("b")]);
    let one = bulk(&store.zset_zrandmember(&b("z"), None, false));
    assert!(one == b("a") || one == b("b"));

    store.set(
        b("h"),
        RedisValue::hash(hash_with(&[("f", "hello"), ("g", "")])),
        None,
    );
    assert_resp!(
        store.hash_hstrlen(&b("h"), &b("f")),
        CommandResponse::Integer(5)
    );
    assert_resp!(
        store.hash_hstrlen(&b("h"), &b("zz")),
        CommandResponse::Integer(0)
    );
    let picks = array(store.hash_hrandfield(&b("h"), Some(-3), true));
    assert_eq!(picks.len(), 6);
    for pair in picks.chunks(2) {
        let (f, v) = (bulk(&pair[0]), bulk(&pair[1]));
        assert!(
            (f == b("f") && v == b("hello")) || (f == b("g") && v.is_empty()),
            "{f:?} {v:?}"
        );
    }
    let one = bulk(&store.hash_hrandfield(&b("h"), None, false));
    assert!(one == b("f") || one == b("g"));

    let mut set = SetValue::default();
    set.insert(b("m"));
    store.set(b("s"), RedisValue::set(set), None);
    assert_resp!(
        array(store.set_smismember(&b("s"), &[b("m"), b("n")])),
        vec![CommandResponse::Integer(1), CommandResponse::Integer(0)]
    );
}

#[test]
fn object_encodings_follow_redis_thresholds() {
    let list = |n: usize, w: usize| RedisValue::List((0..n).map(|_| b(&"x".repeat(w))).collect());
    assert_eq!(object_encoding(&list(3, 5)), "listpack");
    assert_eq!(object_encoding(&list(129, 1)), "quicklist");
    assert_eq!(object_encoding(&list(1, 65)), "quicklist");
    assert_eq!(
        object_encoding(&RedisValue::List(Default::default())),
        "listpack"
    );

    let set = |items: Vec<String>| {
        RedisValue::set(items.into_iter().map(|i| b(&i)).collect::<SetValue>())
    };
    assert_eq!(
        object_encoding(&set(vec!["1".into(), "-7".into()])),
        "intset"
    );
    assert_eq!(object_encoding(&set(vec!["01".into()])), "listpack");
    assert_eq!(
        object_encoding(&set(vec!["a".into(), "b".into()])),
        "listpack"
    );
    assert_eq!(
        object_encoding(&set((0..600).map(|i| i.to_string()).collect())),
        "hashtable"
    );
    assert_eq!(object_encoding(&set(vec!["y".repeat(65)])), "hashtable");

    assert_eq!(
        object_encoding(&RedisValue::hash(hash_with(&[("f", "v")]))),
        "listpack"
    );
    let long = "v".repeat(65);
    assert_eq!(
        object_encoding(&RedisValue::hash(hash_with(&[("f", &long)]))),
        "hashtable"
    );
    let many: HashValue = (0..129).map(|i| (b(&format!("f{i}")), b("v"))).collect();
    assert_eq!(object_encoding(&RedisValue::hash(many)), "hashtable");

    let mut z = ZSetValue::new();
    z.insert(1.0, b("m"));
    assert_eq!(object_encoding(&RedisValue::zset(z.clone())), "listpack");
    z.insert(2.0, b(&"m".repeat(65)));
    assert_eq!(object_encoding(&RedisValue::zset(z)), "skiplist");

    assert_eq!(
        object_encoding(&RedisValue::stream(StreamValue::new())),
        "stream"
    );
    assert_eq!(
        object_encoding(&RedisValue::hll(HyperLogLogValue::new())),
        "raw"
    );
    assert_eq!(
        object_encoding(&RedisValue::bloom(BloomFilterValue::with_capacity(
            100, 0.01
        ))),
        "raw"
    );
    assert_eq!(object_encoding(&s("12345")), "int");
    assert_eq!(object_encoding(&s("012")), "embstr");
    assert_eq!(object_encoding(&s(&"r".repeat(45))), "raw");

    let mut store = ShardStore::new();
    store.set(b("l"), list(200, 1), None);
    assert_resp!(
        store.object_encoding_of(&b("l")),
        CommandResponse::BulkString(b("quicklist"))
    );
}
