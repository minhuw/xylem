use xylem_common::FastHashMap;

/// Stable opening-order slots. Dense external IDs need only a checked index.
/// An opaque or sparse ID costs an index entry, never space proportional to its value.
pub(crate) struct Slots<T> {
    entries: Vec<(usize, T)>,
    sparse: Option<FastHashMap<usize, usize>>,
}

impl<T> Slots<T> {
    pub fn with_capacity(n: usize) -> Self {
        Self {
            entries: Vec::with_capacity(n),
            sparse: None,
        }
    }

    pub fn insert(&mut self, id: usize, value: T) {
        let slot = self.entries.len();
        if self.sparse.is_none() && id != slot {
            self.sparse =
                Some(self.entries.iter().enumerate().map(|(i, (id, _))| (*id, i)).collect());
        }
        if let Some(index) = &mut self.sparse {
            assert!(index.insert(id, slot).is_none(), "duplicate live ID {id}");
        }
        self.entries.push((id, value));
    }

    pub fn is_dense(&self) -> bool {
        self.sparse.is_none()
    }
    pub fn len(&self) -> usize {
        self.entries.len()
    }
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
    pub fn at(&self, slot: usize) -> &T {
        &self.entries[slot].1
    }
    pub fn at_mut(&mut self, slot: usize) -> &mut T {
        &mut self.entries[slot].1
    }
    fn index(&self, id: usize) -> Option<usize> {
        match &self.sparse {
            None => Some(id),
            Some(index) => index.get(&id).copied(),
        }
    }
    pub fn get(&self, id: &usize) -> Option<&T> {
        self.entries.get(self.index(*id)?).map(|e| &e.1)
    }
    pub fn get_mut(&mut self, id: &usize) -> Option<&mut T> {
        let i = self.index(*id)?;
        self.entries.get_mut(i).map(|e| &mut e.1)
    }
    pub fn iter(&self) -> impl Iterator<Item = (&usize, &T)> {
        self.entries.iter().map(|(id, value)| (id, value))
    }
    pub fn values(&self) -> impl Iterator<Item = &T> {
        self.entries.iter().map(|e| &e.1)
    }
    pub fn values_mut(&mut self) -> impl Iterator<Item = &mut T> {
        self.entries.iter_mut().map(|e| &mut e.1)
    }
}

impl<T> std::ops::Index<&usize> for Slots<T> {
    type Output = T;
    fn index(&self, id: &usize) -> &T {
        self.get(id).expect("unknown ID")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sparse_transport_ids_preserve_slots_and_never_alias_a_dense_index() {
        let mut slots = Slots::with_capacity(3);
        for (id, value) in [(0, "first"), (usize::MAX, "second"), (7, "third")] {
            slots.insert(id, value);
        }
        assert!(!slots.is_dense());
        assert_eq!(slots.at(1), &"second");
        assert_eq!(slots.get(&usize::MAX), Some(&"second"));
        assert_eq!(slots.get(&1), None);
        assert_eq!(slots.get(&2), None);
        assert_eq!(slots.get(&7), Some(&"third"));
    }
}
