//! The C ABI, called from Rust as a C program would call it.
//!
//! The store is one process-wide table, so the tests take a lock and start
//! from `solikv_clear()`.
//!
//! The keys of the round-trip tests are chosen to hash to slot 0 (the
//! table's hash is `h = h*31 + byte`, mod 256): on an empty table a new key
//! is put in the first free slot, and lookups start at the key's hash.

use std::sync::{Mutex, MutexGuard};

use solikv_ffi::{
    solikv_clear, solikv_count, solikv_del, solikv_exists, solikv_get, solikv_init, solikv_set,
};

static LOCK: Mutex<()> = Mutex::new(());

fn fresh() -> MutexGuard<'static, ()> {
    let g = LOCK.lock().unwrap_or_else(|e| e.into_inner());
    assert_eq!(solikv_init(), 0);
    assert_eq!(solikv_clear(), 0);
    assert_eq!(solikv_count(), 0);
    g
}

fn set(k: &[u8], v: &[u8]) -> i32 {
    solikv_set(k.as_ptr(), k.len(), v.as_ptr(), v.len())
}

/// `solikv_get` into a `max`-byte buffer: the bytes copied, or the error.
fn get(k: &[u8], max: usize) -> Result<Vec<u8>, i32> {
    let mut buf = vec![0xAAu8; max.max(1)];
    let rc = solikv_get(k.as_ptr(), k.len(), buf.as_mut_ptr(), max);
    if rc < 0 {
        return Err(rc);
    }
    buf.truncate(rc as usize);
    Ok(buf)
}

fn exists(k: &[u8]) -> i32 {
    solikv_exists(k.as_ptr(), k.len())
}

fn del(k: &[u8]) -> i32 {
    solikv_del(k.as_ptr(), k.len())
}

/// Hash to slot 0, as `[0]` does: 31 * 1 + 225 = 256.
const K0: &[u8] = &[0];
const K0_BIS: &[u8] = &[1, 225];

#[test]
fn bad_arguments_are_refused() {
    let _g = fresh();
    let mut out = [0u8; 8];
    let k = b"k";
    let big = vec![b'k'; 4097];
    assert_eq!(solikv_get(std::ptr::null(), 1, out.as_mut_ptr(), 8), -1);
    assert_eq!(solikv_get(k.as_ptr(), 1, std::ptr::null_mut(), 8), -1);
    assert_eq!(solikv_get(big.as_ptr(), big.len(), out.as_mut_ptr(), 8), -1);
    assert_eq!(solikv_del(std::ptr::null(), 1), -1);
    assert_eq!(solikv_del(big.as_ptr(), big.len()), -1);
    assert_eq!(solikv_exists(std::ptr::null(), 1), -1);
    assert_eq!(solikv_exists(big.as_ptr(), big.len()), -1);
    let huge = vec![0u8; 65_537];
    assert_eq!(set(k, &huge), -1);
    // Nothing was stored by any of them.
    assert_eq!(solikv_count(), 0);
}

#[test]
fn missing_keys() {
    let _g = fresh();
    assert_eq!(get(b"nope", 8), Err(-1));
    assert_eq!(exists(b"nope"), 0);
    assert_eq!(del(b"nope"), 0);
}

#[test]
fn set_get_overwrite_delete() {
    let _g = fresh();
    assert_eq!(set(K0, b"hello"), 0);
    assert_eq!(solikv_count(), 1);
    assert_eq!(exists(K0), 1);
    assert_eq!(get(K0, 16).unwrap(), b"hello");
    // A smaller buffer gets the value's prefix.
    assert_eq!(get(K0, 2).unwrap(), b"he");
    assert_eq!(get(K0, 0).unwrap(), b"");

    // Overwriting keeps one entry.
    assert_eq!(set(K0, b"bye"), 0);
    assert_eq!(solikv_count(), 1);
    assert_eq!(get(K0, 16).unwrap(), b"bye");
    // An empty value is a value.
    assert_eq!(set(K0, b""), 0);
    assert_eq!(get(K0, 16).unwrap(), b"");
    assert_eq!(exists(K0), 1);

    assert_eq!(del(K0), 1);
    assert_eq!(del(K0), 0);
    assert_eq!(exists(K0), 0);
    assert_eq!(solikv_count(), 0);
}

#[test]
fn colliding_keys_are_both_found() {
    let _g = fresh();
    assert_eq!(set(K0, b"first"), 0);
    assert_eq!(set(K0_BIS, b"second"), 0);
    assert_eq!(solikv_count(), 2);
    assert_eq!(get(K0, 16).unwrap(), b"first");
    assert_eq!(get(K0_BIS, 16).unwrap(), b"second");
    assert_eq!(exists(K0_BIS), 1);
    assert_eq!(set(K0_BIS, b"again"), 0);
    assert_eq!(solikv_count(), 2);
    assert_eq!(get(K0_BIS, 16).unwrap(), b"again");
}

#[test]
fn a_full_table_finds_every_key_and_clear_empties_it() {
    let _g = fresh();
    let keys: Vec<[u8; 2]> = (0..256u16).map(|i| i.to_be_bytes()).collect();
    for (i, k) in keys.iter().enumerate() {
        assert_eq!(set(k, format!("v{i}").as_bytes()), 0);
    }
    assert_eq!(solikv_count(), 256);
    for (i, k) in keys.iter().enumerate() {
        assert_eq!(get(k, 16).unwrap(), format!("v{i}").as_bytes(), "key {i}");
        assert_eq!(exists(k), 1);
    }
    // The table holds 256 keys: a lookup of another one goes all the way
    // round and finds nothing.
    assert_eq!(exists(b"absent"), 0);
    assert_eq!(get(b"absent", 16), Err(-1));
    let _ = set(b"one-too-many", b"x");
    assert_eq!(solikv_count(), 256);

    assert_eq!(solikv_clear(), 0);
    assert_eq!(solikv_count(), 0);
    assert_eq!(exists(&keys[0]), 0);
    assert_eq!(get(&keys[7], 16), Err(-1));
}
