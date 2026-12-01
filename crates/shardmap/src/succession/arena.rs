//! Nonmoving payload allocation inside one retained shard's byte region.
//!
//! Free spans carry their own links, sorted by offset and coalesced on release.
//! All retained allocator state uses region-relative integers. The caller
//! holds the shard write guard whenever it borrows the region and free head.

use super::Error;
use std::mem::size_of;

/// Alignment of block starts and lengths, in bytes.
pub(super) const ALIGN: usize = 8;
/// End of the free list, outside the valid aligned offset range.
pub(super) const NONE: u32 = u32::MAX;

const FIELD_BYTES: usize = size_of::<u32>();
const ALIGN_U32: u32 = ALIGN as u32;
const _: () = assert!(ALIGN == 2 * FIELD_BYTES);

/// A nonmoving reservation in the payload region.
#[repr(C)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub(super) struct Extent {
    /// Byte offset from the start of the payload region.
    pub offset: u32,
    /// Reserved bytes, rounded up to at least one aligned block.
    pub len: u32,
}

/// A validated free span and its next link in the retained list.
#[derive(Copy, Clone)]
struct FreeBlock {
    start: u32,
    end: u32,
    next: u32,
}

/// Exclusive access to a shard's retained payload allocator.
pub(super) struct Arena<'a> {
    bytes: &'a mut [u8],
    free: &'a mut u32,
}

impl<'a> Arena<'a> {
    /// Borrow an initialized region and free head under the shard write guard.
    pub(super) fn new(bytes: &'a mut [u8], free: &'a mut u32) -> Self {
        Self { bytes, free }
    }

    /// Make newly reserved payload bytes one free span.
    ///
    /// Refuses a region shorter than one aligned block or outside the
    /// representable aligned range before changing the region or head.
    pub(super) fn initialize(bytes: &mut [u8], free: &mut u32) -> Result<(), Error> {
        let end = region_len(bytes.len())?;
        let mut arena = Arena::new(bytes, free);
        arena.write_block(FreeBlock {
            start: 0,
            end,
            next: NONE,
        });
        *arena.free = 0;
        Ok(())
    }

    /// Reserve the first free span that fits the rounded payload size.
    ///
    /// An empty payload reserves one aligned block. Exhaustion returns
    /// `Ok(None)` and preserves the free list. Invalid sizes or encountered
    /// malformed links return an error before any mutation.
    pub(super) fn allocate(&mut self, bytes: usize) -> Result<Option<Extent>, Error> {
        let limit = region_len(self.bytes.len())?;
        let len = bytes
            .max(1)
            .checked_next_multiple_of(ALIGN)
            .and_then(|len| u32::try_from(len).ok())
            .ok_or(Error::Limit)?;
        let mut previous = None;
        let mut next = *self.free;
        while next != NONE {
            let block = self.read_block(next, limit)?;
            if block.end - block.start < len {
                previous = Some(block);
                next = block.next;
                continue;
            }

            // The fitting block bounds this addition and leaves either an
            // aligned remainder or an exact fit.
            let end = block.start + len;
            let successor = if end == block.end {
                block.next
            } else {
                self.write_block(FreeBlock {
                    start: end,
                    end: block.end,
                    next: block.next,
                });
                end
            };
            self.link_after(previous, successor);
            return Ok(Some(Extent {
                offset: block.start,
                len,
            }));
        }
        Ok(None)
    }

    /// Return the exact extent previously reserved in this region.
    ///
    /// The caller retires the payload before release. Adjacent free spans
    /// merge without moving any live payload. Invalid ranges, free-space
    /// overlap and encountered malformed links return an error without
    /// changing the free list.
    pub(super) fn release(&mut self, extent: Extent) -> Result<(), Error> {
        let limit = region_len(self.bytes.len())?;
        let mut end = extent_end(extent, limit)?;
        let mut previous = None;
        let mut next = *self.free;
        while next < extent.offset {
            let block = self.read_block(next, limit)?;
            if block.end > extent.offset {
                return Err(Error::Profile);
            }
            previous = Some(block);
            next = block.next;
        }
        if next != NONE {
            let block = self.read_block(next, limit)?;
            if end > block.start {
                return Err(Error::Profile);
            }
            if end == block.start {
                end = block.end;
                next = block.next;
            }
        }
        let start = previous
            .filter(|block| block.end == extent.offset)
            .map_or(extent.offset, |block| block.start);
        self.write_block(FreeBlock { start, end, next });
        if start == extent.offset {
            self.link_after(previous, start);
        }
        Ok(())
    }

    /// Decode a block and check its range and next link before use.
    fn read_block(&self, start: u32, limit: u32) -> Result<FreeBlock, Error> {
        let header_end = extent_end(
            Extent {
                offset: start,
                len: ALIGN_U32,
            },
            limit,
        )?;
        let header = &self.bytes[start as usize..header_end as usize];
        let (len, next) = header.split_at(FIELD_BYTES);
        let len = u32::from_le_bytes(len.try_into().map_err(|_| Error::Profile)?);
        let next = u32::from_le_bytes(next.try_into().map_err(|_| Error::Profile)?);
        let end = extent_end(Extent { offset: start, len }, limit)?;
        if next != NONE {
            // A strictly later, disjoint span rules out cycles. Adjacent
            // spans are folded together by release.
            if next <= end {
                return Err(Error::Profile);
            }
            extent_end(
                Extent {
                    offset: next,
                    len: ALIGN_U32,
                },
                limit,
            )?;
        }
        Ok(FreeBlock { start, end, next })
    }

    /// Write the length and link at the start of an already checked free span.
    fn write_block(&mut self, block: FreeBlock) {
        let start = block.start as usize;
        let (len, next) = self.bytes[start..start + ALIGN].split_at_mut(FIELD_BYTES);
        len.copy_from_slice(&(block.end - block.start).to_le_bytes());
        next.copy_from_slice(&block.next.to_le_bytes());
    }

    /// Replace the validated predecessor's link, or the list head.
    fn link_after(&mut self, previous: Option<FreeBlock>, next: u32) {
        if let Some(previous) = previous {
            self.write_block(FreeBlock { next, ..previous });
        } else {
            *self.free = next;
        }
    }
}

/// Check the initial region size before representing it in retained metadata.
fn region_len(len: usize) -> Result<u32, Error> {
    let len = u32::try_from(len).map_err(|_| Error::Limit)?;
    if len < ALIGN_U32 || !len.is_multiple_of(ALIGN_U32) {
        return Err(Error::Profile);
    }
    Ok(len)
}

/// Validate an aligned, nonempty extent and return its exclusive end.
fn extent_end(extent: Extent, limit: u32) -> Result<u32, Error> {
    if !extent.offset.is_multiple_of(ALIGN_U32)
        || extent.len < ALIGN_U32
        || !extent.len.is_multiple_of(ALIGN_U32)
    {
        return Err(Error::Profile);
    }
    extent
        .offset
        .checked_add(extent.len)
        .filter(|&end| end <= limit)
        .ok_or(Error::Profile)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn released_neighbors_coalesce_without_moving_live_payloads() {
        let mut bytes = [0; 64];
        let mut free = NONE;
        Arena::initialize(&mut bytes, &mut free).expect("initialize");
        let mut arena = Arena::new(&mut bytes, &mut free);
        let first = arena.allocate(16).expect("allocate").expect("space");
        let second = arena.allocate(16).expect("allocate").expect("space");
        let third = arena.allocate(16).expect("allocate").expect("space");
        let live = arena.allocate(16).expect("allocate").expect("space");
        assert_eq!(live.offset, 48);
        arena.bytes[48..64].fill(0xA5);

        arena.release(first).expect("release first");
        arena.release(third).expect("release third");
        arena.release(second).expect("coalesce both sides");
        let merged = arena.allocate(41).expect("allocate").expect("merged span");
        assert_eq!(merged, Extent { offset: 0, len: 48 });
        assert_eq!(&arena.bytes[48..64], &[0xA5; 16]);
        assert!(arena.allocate(1).expect("check exhausted arena").is_none());
    }

    #[test]
    fn reservations_round_empty_payloads_and_survive_a_new_borrow() {
        let mut bytes = [0; 32];
        let mut free = NONE;
        Arena::initialize(&mut bytes, &mut free).expect("initialize");
        let empty = Arena::new(&mut bytes, &mut free)
            .allocate(0)
            .expect("allocate")
            .expect("space");
        assert_eq!(empty, Extent { offset: 0, len: 8 });

        let mut arena = Arena::new(&mut bytes, &mut free);
        let payload = arena.allocate(9).expect("allocate").expect("space");
        assert_eq!(payload, Extent { offset: 8, len: 16 });
        let before = arena.bytes.to_vec();
        let head = *arena.free;
        assert!(arena.allocate(9).expect("check remaining span").is_none());
        assert!(matches!(arena.allocate(usize::MAX), Err(Error::Limit)));
        assert!(matches!(
            arena.release(Extent { offset: 1, len: 8 }),
            Err(Error::Profile)
        ));
        assert!(matches!(
            arena.release(Extent {
                offset: 16,
                len: 24
            }),
            Err(Error::Profile)
        ));
        assert_eq!(*arena.free, head);
        assert_eq!(&*arena.bytes, before.as_slice());

        arena.release(empty).expect("return exact reservation");
        assert!(matches!(arena.release(empty), Err(Error::Profile)));
        assert_eq!(arena.allocate(1).expect("reuse free block"), Some(empty));
    }

    #[test]
    fn malformed_free_link_leaves_the_region_unchanged() {
        let mut bytes = [0; 24];
        let mut free = NONE;
        Arena::initialize(&mut bytes, &mut free).expect("initialize");
        bytes[FIELD_BYTES..ALIGN].copy_from_slice(&0u32.to_le_bytes());
        let before = bytes;
        let mut arena = Arena::new(&mut bytes, &mut free);
        assert!(matches!(arena.allocate(8), Err(Error::Profile)));
        assert_eq!(*arena.free, 0);
        assert_eq!(&*arena.bytes, &before);
    }
}
