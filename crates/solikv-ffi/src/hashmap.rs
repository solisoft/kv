//! The fixed-capacity map behind the C ABI: open addressing, linear probing.
//!
//! The number of entries is bounded (`CAPACITY`); keys and values are stored
//! on the heap at their exact length, so anything the API accepts round-trips.
//! Deleting leaves a tombstone so that keys stored past it on the same probe
//! chain stay reachable.

const CAPACITY: usize = 256;

enum Slot {
    /// Never used since the last `clear`: ends a probe chain.
    Empty,
    /// Held an entry that was removed: a probe chain goes on past it.
    Deleted,
    Full {
        key: Box<[u8]>,
        value: Box<[u8]>,
    },
}

/// `set` found no room for a new key.
#[derive(Debug, PartialEq, Eq)]
pub struct Full;

pub struct HashMap {
    slots: Vec<Slot>,
    size: usize,
}

impl Default for HashMap {
    fn default() -> Self {
        Self::new()
    }
}

impl HashMap {
    pub fn new() -> Self {
        HashMap {
            slots: (0..CAPACITY).map(|_| Slot::Empty).collect(),
            size: 0,
        }
    }

    fn hash(key: &[u8]) -> usize {
        let mut h: usize = 0;
        for &b in key {
            h = h.wrapping_mul(31).wrapping_add(b as usize);
        }
        h % CAPACITY
    }

    /// The slots of `key`'s probe sequence, from its home slot, once round.
    fn probe(key: &[u8]) -> impl Iterator<Item = usize> {
        let start = Self::hash(key);
        (0..CAPACITY).map(move |i| (start + i) % CAPACITY)
    }

    fn slot_for(&self, key: &[u8]) -> Option<usize> {
        for idx in Self::probe(key) {
            match &self.slots[idx] {
                Slot::Empty => return None,
                Slot::Full { key: k, .. } if **k == *key => return Some(idx),
                _ => {}
            }
        }
        None
    }

    pub fn set(&mut self, key: &[u8], value: &[u8]) -> Result<(), Full> {
        // Walk the whole chain before reusing a tombstone: the key may be
        // further on, and must not end up stored twice.
        let mut free = None;
        for idx in Self::probe(key) {
            match &mut self.slots[idx] {
                Slot::Full { key: k, value: v } => {
                    if **k == *key {
                        *v = value.into();
                        return Ok(());
                    }
                }
                Slot::Deleted => {
                    free.get_or_insert(idx);
                }
                Slot::Empty => {
                    free.get_or_insert(idx);
                    break;
                }
            }
        }
        let idx = free.ok_or(Full)?;
        self.slots[idx] = Slot::Full {
            key: key.into(),
            value: value.into(),
        };
        self.size += 1;
        Ok(())
    }

    pub fn get(&self, key: &[u8]) -> Option<&[u8]> {
        match &self.slots[self.slot_for(key)?] {
            Slot::Full { value, .. } => Some(value),
            _ => None,
        }
    }

    pub fn remove(&mut self, key: &[u8]) -> bool {
        match self.slot_for(key) {
            Some(idx) => {
                self.slots[idx] = Slot::Deleted;
                self.size -= 1;
                true
            }
            None => false,
        }
    }

    pub fn contains_key(&self, key: &[u8]) -> bool {
        self.slot_for(key).is_some()
    }

    pub fn len(&self) -> usize {
        self.size
    }

    pub fn clear(&mut self) {
        self.slots.fill_with(|| Slot::Empty);
        self.size = 0;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_new_key_goes_to_its_home_slot() {
        let mut m = HashMap::new();
        m.set(b"a", b"1").unwrap();
        assert!(matches!(m.slots[HashMap::hash(b"a")], Slot::Full { .. }));
    }

    #[test]
    fn a_tombstone_is_reused_without_duplicating_a_later_key() {
        let mut m = HashMap::new();
        // Both homed at slot 0.
        m.set(&[0], b"x").unwrap();
        m.set(&[1, 225], b"y").unwrap();
        assert!(m.remove(&[0]));
        assert!(matches!(m.slots[0], Slot::Deleted));
        m.set(&[1, 225], b"z").unwrap();
        assert_eq!(m.len(), 1);
        assert!(matches!(m.slots[0], Slot::Deleted));
        m.set(&[0], b"w").unwrap();
        assert!(matches!(m.slots[0], Slot::Full { .. }));
        assert_eq!(m.get(&[0]), Some(&b"w"[..]));
        assert_eq!(m.get(&[1, 225]), Some(&b"z"[..]));
    }

    #[test]
    fn set_into_a_full_table_is_an_error() {
        let mut m = HashMap::new();
        for i in 0..CAPACITY as u16 {
            m.set(&i.to_be_bytes(), b"v").unwrap();
        }
        assert_eq!(m.set(b"more", b"v"), Err(Full));
        assert_eq!(m.len(), CAPACITY);
        assert_eq!(m.set(&7u16.to_be_bytes(), b"w"), Ok(()));
    }
}
