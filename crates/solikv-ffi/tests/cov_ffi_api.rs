//! The C ABI, called from Rust as a C program would call it.
//!
//! The store is one process-wide table, so the tests take a lock and start
//! from `solikv_clear()`.
//!
//! The table is open-addressed: 256 slots, hash `h = h*31 + byte` mod 256,
//! linear probing. Most tests use ordinary keys. A few pick keys by their
//! hash on purpose: the collision tests need keys sharing a home slot, and
//! some regression tests use keys whose home slot is 0 so that they test one
//! thing only (slot 0 is where the old code put the first key of an empty
//! table, whatever its hash).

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

/// The table's hash, to build keys that collide on purpose.
fn home_slot(key: &[u8]) -> usize {
    key.iter()
        .fold(0usize, |h, &b| h.wrapping_mul(31).wrapping_add(b as usize))
        % 256
}

/// `prefix` plus one byte chosen so that the key's home slot is 0.
fn homed_at_0(prefix: &[u8]) -> Vec<u8> {
    let h = home_slot(prefix);
    let last = (256 - (h * 31) % 256) % 256;
    let mut k = prefix.to_vec();
    k.push(last as u8);
    assert_eq!(home_slot(&k), 0);
    k
}

/// Home slot 0, as `[0]` does: 31 * 1 + 225 = 256.
const K0: &[u8] = &[0];
const K0_BIS: &[u8] = &[1, 225];
/// Home slot 97, as `b"a"` does: 31 * 1 + 66 = 97.
const A_BIS: &[u8] = &[1, 66];
/// Home slot 97 too: 31 * 2 + 35 = 97.
const A_TER: &[u8] = &[2, 35];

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
    let k: &[u8] = b"greeting";
    assert_eq!(set(k, b"hello"), 0);
    assert_eq!(solikv_count(), 1);
    assert_eq!(exists(k), 1);
    assert_eq!(get(k, 16).unwrap(), b"hello");
    // A smaller buffer gets the value's prefix.
    assert_eq!(get(k, 2).unwrap(), b"he");
    assert_eq!(get(k, 0).unwrap(), b"");

    // Overwriting keeps one entry.
    assert_eq!(set(k, b"bye"), 0);
    assert_eq!(solikv_count(), 1);
    assert_eq!(get(k, 16).unwrap(), b"bye");
    // An empty value is a value.
    assert_eq!(set(k, b""), 0);
    assert_eq!(get(k, 16).unwrap(), b"");
    assert_eq!(exists(k), 1);
    // So is an empty key.
    assert_eq!(set(b"", b"nothing"), 0);
    assert_eq!(get(b"", 16).unwrap(), b"nothing");
    assert_eq!(solikv_count(), 2);
    assert_eq!(del(b""), 1);

    assert_eq!(del(k), 1);
    assert_eq!(del(k), 0);
    assert_eq!(exists(k), 0);
    assert_eq!(solikv_count(), 0);
}

#[test]
fn colliding_keys_are_both_found() {
    let _g = fresh();
    assert_eq!(home_slot(b"a"), home_slot(A_BIS));
    assert_eq!(set(b"a", b"first"), 0);
    assert_eq!(set(A_BIS, b"second"), 0);
    assert_eq!(solikv_count(), 2);
    assert_eq!(get(b"a", 16).unwrap(), b"first");
    assert_eq!(get(A_BIS, 16).unwrap(), b"second");
    assert_eq!(exists(A_BIS), 1);
    assert_eq!(set(A_BIS, b"again"), 0);
    assert_eq!(solikv_count(), 2);
    assert_eq!(get(A_BIS, 16).unwrap(), b"again");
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

    assert_eq!(solikv_clear(), 0);
    assert_eq!(solikv_count(), 0);
    assert_eq!(exists(&keys[0]), 0);
    assert_eq!(get(&keys[7], 16), Err(-1));
}

// ---------------------------------------------------------------------------
// Regressions
// ---------------------------------------------------------------------------

/// Bug 1: `set` put a new key in the first free slot, but lookups start at
/// the key's hash, so a key not homed at slot 0 could not be read back.
#[test]
fn regression_a_key_is_found_where_it_was_put() {
    let _g = fresh();
    assert_ne!(home_slot(b"a"), 0);
    assert_eq!(set(b"a", b"1"), 0);
    assert_eq!(solikv_count(), 1);
    assert_eq!(exists(b"a"), 1);
    assert_eq!(get(b"a", 8).unwrap(), b"1");
    // Setting it again overwrites instead of adding a second entry.
    assert_eq!(set(b"a", b"2"), 0);
    assert_eq!(solikv_count(), 1);
    assert_eq!(get(b"a", 8).unwrap(), b"2");
    assert_eq!(del(b"a"), 1);
    assert_eq!(solikv_count(), 0);

    // Many ordinary keys, all readable, overwritable and deletable.
    let keys: Vec<String> = (0..100).map(|i| format!("user:{i}")).collect();
    for k in &keys {
        assert_eq!(set(k.as_bytes(), k.as_bytes()), 0);
    }
    assert_eq!(solikv_count(), 100);
    for k in &keys {
        assert_eq!(get(k.as_bytes(), 32).unwrap(), k.as_bytes(), "{k}");
    }
    for k in &keys {
        assert_eq!(set(k.as_bytes(), b"x"), 0);
    }
    assert_eq!(solikv_count(), 100);
    for k in &keys {
        assert_eq!(del(k.as_bytes()), 1, "{k}");
    }
    assert_eq!(solikv_count(), 0);
}

/// Bug 2 (keys): keys over 63 bytes were stored truncated and never found
/// again. The keys are homed at slot 0 so that bug 1 does not hide this one.
#[test]
fn regression_long_keys_round_trip() {
    let _g = fresh();
    let k64 = homed_at_0(&[b'k'; 63]);
    assert_eq!(set(&k64, b"sixty-four"), 0);
    assert_eq!(exists(&k64), 1);
    assert_eq!(get(&k64, 16).unwrap(), b"sixty-four");
    // Its 63-byte prefix is another key.
    assert_eq!(exists(&k64[..63]), 0);
    assert_eq!(del(&k64), 1);

    // Up to the documented limit, and keys differing only past byte 63.
    let mut long = vec![b'L'; 4095];
    long.push(b'1');
    let mut long_bis = long.clone();
    *long_bis.last_mut().unwrap() = b'2';
    assert_eq!(set(&long, b"one"), 0);
    assert_eq!(set(&long_bis, b"two"), 0);
    assert_eq!(solikv_count(), 2);
    assert_eq!(get(&long, 8).unwrap(), b"one");
    assert_eq!(get(&long_bis, 8).unwrap(), b"two");
    assert_eq!(del(&long), 1);
    assert_eq!(del(&long_bis), 1);
    assert_eq!(solikv_count(), 0);
}

/// Bug 2 (values): values were cut to 127 bytes though the API accepts up to
/// 65,536. `K0` is homed at slot 0 so that bug 1 does not hide this one.
#[test]
fn regression_long_values_round_trip() {
    let _g = fresh();
    let v128: Vec<u8> = (0..128u32).map(|i| i as u8).collect();
    assert_eq!(set(K0, &v128), 0);
    assert_eq!(get(K0, 1024).unwrap(), v128);

    let max: Vec<u8> = (0..65_536u32).map(|i| (i * 7) as u8).collect();
    assert_eq!(set(K0, &max), 0);
    let got = get(K0, 65_536).unwrap();
    assert_eq!(got.len(), 65_536);
    assert_eq!(got, max);
    // A smaller buffer still gets the prefix.
    assert_eq!(get(K0, 300).unwrap(), &max[..300]);
    // And an ordinary key holds a big value too.
    assert_eq!(set(b"blob", &max), 0);
    assert_eq!(get(b"blob", 65_536).unwrap(), max);
}

/// Bug 3: `remove` freed the slot outright, cutting the probe chain of the
/// keys that collided past it. `K0`/`K0_BIS` share slot 0, where the old code
/// also put them, so bug 1 does not hide this one.
#[test]
fn regression_delete_keeps_probe_chains() {
    let _g = fresh();
    assert_eq!(set(K0, b"first"), 0);
    assert_eq!(set(K0_BIS, b"second"), 0);
    assert_eq!(del(K0), 1);
    assert_eq!(exists(K0_BIS), 1);
    assert_eq!(get(K0_BIS, 16).unwrap(), b"second");
    // Setting the survivor again overwrites it, not a second copy in the
    // freed slot.
    assert_eq!(set(K0_BIS, b"again"), 0);
    assert_eq!(solikv_count(), 1);
    assert_eq!(del(K0_BIS), 1);
    assert_eq!(exists(K0_BIS), 0);
    assert_eq!(solikv_count(), 0);

    // A chain of three, deleting from the middle and the front.
    for (k, v) in [(&b"a"[..], &b"1"[..]), (A_BIS, b"2"), (A_TER, b"3")] {
        assert_eq!(set(k, v), 0);
    }
    assert_eq!(del(A_BIS), 1);
    assert_eq!(get(A_TER, 8).unwrap(), b"3");
    assert_eq!(get(b"a", 8).unwrap(), b"1");
    assert_eq!(del(b"a"), 1);
    assert_eq!(get(A_TER, 8).unwrap(), b"3");
    // A freed slot is reused.
    assert_eq!(set(A_BIS, b"back"), 0);
    assert_eq!(get(A_BIS, 8).unwrap(), b"back");
    assert_eq!(solikv_count(), 2);
}

/// Bug 4: a `set` into a full table was dropped yet returned 0.
#[test]
fn regression_set_into_a_full_table_fails() {
    let _g = fresh();
    let keys: Vec<[u8; 2]> = (0..256u16).map(|i| i.to_be_bytes()).collect();
    for k in &keys {
        assert_eq!(set(k, b"v"), 0);
    }
    assert_eq!(set(b"one-too-many", b"x"), -1);
    assert_eq!(solikv_count(), 256);
    assert_eq!(exists(b"one-too-many"), 0);
    // Overwriting a key already there still works.
    assert_eq!(set(&keys[3], b"new"), 0);
    assert_eq!(get(&keys[3], 8).unwrap(), b"new");
    assert_eq!(solikv_count(), 256);
    // Once a key is deleted there is room again.
    assert_eq!(del(&keys[200]), 1);
    assert_eq!(set(b"one-too-many", b"x"), 0);
    assert_eq!(get(b"one-too-many", 8).unwrap(), b"x");
    assert_eq!(set(b"another", b"y"), -1);

    // Emptying the table by deletes alone leaves it fully usable.
    for k in keys.iter().filter(|k| **k != keys[200]) {
        assert_eq!(del(k), 1);
    }
    assert_eq!(del(b"one-too-many"), 1);
    assert_eq!(solikv_count(), 0);
    for i in 0..256u16 {
        let k = format!("k{i}");
        assert_eq!(set(k.as_bytes(), b"w"), 0, "{k}");
    }
    assert_eq!(solikv_count(), 256);
    assert_eq!(exists(b"absent"), 0);
}
