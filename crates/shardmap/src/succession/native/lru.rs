//! Variable-payload cache operations on a retained stripe.
//!
//! Table slots, list links, the byte counter, and the free extent head live
//! in the mapping. The active process borrows them under its shard write lock.

use super::*;
use std::hash::BuildHasher;

/// Stable metadata for an occupied index slot, independent of table buckets.
#[derive(Clone, Copy)]
#[repr(C)]
pub(super) struct LruSlot {
    older: u32,
    newer: u32,
    hash: u64,
    payload: Extent,
}

/// The retained allocation head, eviction order, and logical byte charge.
#[repr(C)]
pub(super) struct LruState {
    free_payload: u32,
    oldest: u32,
    newest: u32,
    bytes: usize,
}

const _: () = assert!(size_of::<LruSlot>().is_multiple_of(ALIGN));
const _: () = assert!(size_of::<LruState>().is_multiple_of(ALIGN));

/// Initialize one disjoint, unexposed Format 5 shard block.
pub(super) fn initialize(
    mapping: &Mapping,
    start: usize,
    geometry: LruGeometry,
) -> Result<(), Error> {
    // SAFETY: creation owns the whole zeroed mapping, and the checked geometry
    // reserves aligned state and payload in disjoint ranges of this shard.
    let (state, payload) = unsafe {
        let base = mapping.ptr.as_ptr().add(start);
        let state = base.add(geometry.state_offset).cast::<LruState>();
        state.write(LruState {
            free_payload: NONE,
            oldest: NONE,
            newest: NONE,
            bytes: 0,
        });
        (
            &mut *state,
            std::slice::from_raw_parts_mut(
                base.add(geometry.payload_offset),
                geometry.payload_bytes,
            ),
        )
    };
    Arena::initialize(payload, &mut state.free_payload)
}

/// Exclusive native LRU state borrowed for the lifetime of the stripe writer.
pub(super) struct LruAccess<'a> {
    inner: &'a Inner,
    stripe: &'a mut Stripe,
    state: &'a mut LruState,
    geometry: LruGeometry,
    shard: usize,
}

impl<'a> LruAccess<'a> {
    /// Borrow the extension for the same write-locked stripe as the table.
    pub(super) fn new(
        inner: &'a Inner,
        stripe: &'a mut Stripe,
        shard: usize,
        geometry: LruGeometry,
    ) -> Self {
        assert!(std::ptr::eq(stripe, inner.mapping.stripe(shard)));
        let start = DATA + shard * inner.geometry.block_bytes;
        // SAFETY: this borrow is tied to the exclusive guard on the matching
        // stripe, and the Format 5 geometry places its state outside the table.
        let state = unsafe {
            &mut *inner
                .mapping
                .ptr
                .as_ptr()
                .add(start + geometry.state_offset)
                .cast::<LruState>()
        };
        Self {
            inner,
            stripe,
            state,
            geometry,
            shard,
        }
    }

    /// Insert or update under the write lock and apply the shared byte policy.
    pub(super) fn insert<const ONLY_IF_ABSENT: bool>(
        &mut self,
        hash: u64,
        key: &[u8],
        value: &[u8],
        deadline: Option<u64>,
    ) -> Result<bool, Error> {
        let table_hash = BuildHasher::hash_one(&self.inner.hash, hash);
        let mut existing = self.find(table_hash, hash, key);
        if ONLY_IF_ABSENT
            && existing.is_some_and(|(_, _, expiry)| {
                expiry.is_none_or(|end| end > crate::storage::ttl_now_millis())
            })
        {
            return Ok(false);
        }
        let bytes = key.len() + value.len();
        if bytes > self.geometry.memory_limit {
            return Err(Error::Capacity);
        }
        let payload = match self.reserve_for_write(existing.map(|(slot, _, _)| slot), bytes)? {
            Some(payload) => payload,
            None => {
                // Expired rows may hold all the payload space even with free
                // slots. Recheck the key because expiry can remove its row too.
                self.expire(crate::storage::ttl_now_millis())?;
                existing = self.find(table_hash, hash, key);
                self.reserve_for_write(existing.map(|(slot, _, _)| slot), bytes)?
                    .ok_or(Error::Capacity)?
            }
        };
        let slot = if let Some((slot, old_bytes, _)) = existing {
            let old_payload = self.slot(slot).payload;
            if old_payload != payload {
                self.arena().release(old_payload)?;
            }
            self.unlink(slot);
            self.state.bytes -= old_bytes;
            slot
        } else {
            let slot = self.stripe.free;
            // SAFETY: a valid free-slot head; its first word holds the next link.
            self.stripe.free = unsafe { self.slot_ptr(slot).cast::<u32>().read() };
            slot
        };
        let row = self.write_payload(slot, hash, payload, key, value, deadline);
        if existing.is_some() {
            let previous = self
                .stripe
                .table
                .find_mut(table_hash, |row| row.slot == slot)
                .ok_or(Error::Profile)?;
            *previous = row;
        } else {
            self.stripe.table.insert_unique(table_hash, row, |row| {
                BuildHasher::hash_one(&self.inner.hash, row.hash)
            });
        }
        self.link_newest(slot, hash, payload);
        self.state.bytes += bytes;
        if self.state.bytes > self.geometry.memory_limit {
            let now = crate::storage::ttl_now_millis();
            self.expire(now)?;
            let target = crate::storage::FlatMap::eviction_target_bytes(self.geometry.memory_limit);
            // A live entry that fits the limit must survive its own admission.
            let target = if deadline.is_none_or(|end| end > now) {
                target.max(bytes)
            } else {
                target
            };
            while self.state.bytes > target {
                self.evict(self.state.oldest)?;
            }
        }
        Ok(true)
    }

    /// Snapshot the row's slot, logical byte charge, and expiration under the write lock.
    fn find(&self, table_hash: u64, hash: u64, key: &[u8]) -> Option<(u32, usize, Option<u64>)> {
        self.stripe
            .table
            .find(table_hash, |row| {
                row.hash == hash && self.inner.mapping.bytes(row.key, row.key_len) == key
            })
            .map(|row| (row.slot, row.key_len + row.value_len, row.deadline))
    }

    /// Keep an adequate old extent or reserve a fresh one without retiring live rows.
    /// Returns `None` when a new slot or a contiguous extent is unavailable.
    fn reserve_for_write(
        &mut self,
        slot: Option<u32>,
        bytes: usize,
    ) -> Result<Option<Extent>, Error> {
        if slot.is_none() && self.stripe.free == NONE {
            return Ok(None);
        }
        let old = slot.map(|slot| self.slot(slot).payload);
        if let Some(extent) = old.filter(|extent| extent.len as usize >= bytes) {
            return Ok(Some(extent));
        }
        self.arena().allocate(bytes)
    }

    /// Release the mapped state of a row already removed from the table.
    pub(super) fn release(&mut self, row: Row) -> Result<(), Error> {
        let payload = self.slot(row.slot).payload;
        self.arena().release(payload)?;
        self.unlink(row.slot);
        self.state.bytes -= row.key_len + row.value_len;
        self.inner.release(self.shard, self.stripe, row.slot);
        Ok(())
    }

    /// Remove expired rows before applying resident-byte pressure.
    fn expire(&mut self, now: u64) -> Result<(), Error> {
        let mut id = self.state.oldest;
        while id != NONE {
            let slot = self.slot(id);
            let row = self
                .stripe
                .table
                .find(BuildHasher::hash_one(&self.inner.hash, slot.hash), |row| {
                    row.slot == id
                })
                .ok_or(Error::Profile)?;
            if row.deadline.is_some_and(|deadline| deadline <= now) {
                self.evict(id)?;
            }
            id = slot.newer;
        }
        Ok(())
    }

    /// Remove one live list member by its stable slot and stored hash.
    fn evict(&mut self, slot: u32) -> Result<(), Error> {
        if slot == NONE {
            return Err(Error::Profile);
        }
        let hash = self.slot(slot).hash;
        let entry = self
            .stripe
            .table
            .find_entry(BuildHasher::hash_one(&self.inner.hash, hash), |row| {
                row.slot == slot
            })
            .map_err(|_| Error::Profile)?;
        let (row, _) = entry.remove();
        self.release(row)
    }

    /// Borrow the disjoint payload region and its mapped free head.
    fn arena(&mut self) -> Arena<'_> {
        // SAFETY: the write-locked shard has a checked payload range separate
        // from its table and state, with no concurrent same-shard borrows.
        let bytes = unsafe {
            std::slice::from_raw_parts_mut(self.payload_base(), self.geometry.payload_bytes)
        };
        Arena::new(bytes, &mut self.state.free_payload)
    }

    /// Address of this stripe's first variable payload byte.
    fn payload_base(&self) -> *mut u8 {
        let start = DATA + self.shard * self.inner.geometry.block_bytes;
        // SAFETY: checked geometry keeps the start in the live mapping.
        unsafe {
            self.inner
                .mapping
                .ptr
                .as_ptr()
                .add(start + self.geometry.payload_offset)
        }
    }

    /// Write the encoded entry inside its privately reserved extent.
    fn write_payload(
        &mut self,
        slot: u32,
        hash: u64,
        extent: Extent,
        key: &[u8],
        value: &[u8],
        deadline: Option<u64>,
    ) -> Row {
        // SAFETY: the allocator reserved the whole disjoint extent, sized for
        // both slices; the write guard excludes reads of this shard.
        unsafe {
            let key_ptr = self.payload_base().add(extent.offset as usize);
            let value_ptr = key_ptr.add(key.len());
            std::ptr::copy_nonoverlapping(key.as_ptr(), key_ptr, key.len());
            std::ptr::copy_nonoverlapping(value.as_ptr(), value_ptr, value.len());
            Row {
                hash,
                key: NonNull::new_unchecked(key_ptr),
                value: NonNull::new_unchecked(value_ptr),
                key_len: key.len(),
                value_len: value.len(),
                deadline,
                slot,
            }
        }
    }

    /// Resolve an index slot in the current shard's stable slot directory.
    fn slot_ptr(&self, slot: u32) -> *mut LruSlot {
        assert!(slot < self.stripe.quota);
        // SAFETY: the checked slot is aligned and inside the mapped directory.
        unsafe {
            self.inner
                .mapping
                .ptr
                .as_ptr()
                .add(self.inner.slot_offset(self.shard, slot))
                .cast()
        }
    }

    /// Snapshot metadata that belongs to an occupied slot.
    fn slot(&self, slot: u32) -> LruSlot {
        // SAFETY: list members and table rows refer only to initialized slots.
        unsafe { self.slot_ptr(slot).read() }
    }

    /// Detach one occupied slot from the retained recency list.
    fn unlink(&mut self, slot: u32) {
        let current = self.slot(slot);
        if current.older == NONE {
            self.state.oldest = current.newer;
        } else {
            // SAFETY: the write lock protects the initialized older member.
            unsafe { (*self.slot_ptr(current.older)).newer = current.newer };
        }
        if current.newer == NONE {
            self.state.newest = current.older;
        } else {
            // SAFETY: the write lock protects the initialized newer member.
            unsafe { (*self.slot_ptr(current.newer)).older = current.older };
        }
    }

    /// Publish slot metadata and move its write to the newest end.
    fn link_newest(&mut self, slot: u32, hash: u64, payload: Extent) {
        let older = self.state.newest;
        if older == NONE {
            self.state.oldest = slot;
        } else {
            // SAFETY: the write lock protects the initialized end member.
            unsafe { (*self.slot_ptr(older)).newer = slot };
        }
        // SAFETY: the write lock protects this reserved or detached slot.
        unsafe {
            self.slot_ptr(slot).write(LruSlot {
                older,
                newer: NONE,
                hash,
                payload,
            })
        };
        self.state.newest = slot;
    }
}
