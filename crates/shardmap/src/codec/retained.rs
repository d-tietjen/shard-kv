//! Typed, namespaced views over active succession backing.

use super::{
    CodecError, CodecKey, CodecKeyDecode, CodecValue, CodecValueEncode, EncodedBytes,
    decode_namespaced_entry, decode_namespaced_key, encode_namespaced_key, namespace_prefix_bytes,
    visit_decoded,
};
use crate::storage::ttl_now_millis;
use crate::succession::{Cache, Error, Value};
use bytes::Bytes as SharedBytes;
use std::borrow::Borrow;
use std::marker::PhantomData;
use std::mem::size_of;

/// Failure to construct a typed view or access its retained data.
#[derive(Debug, thiserror::Error)]
pub enum RetainedCodecError {
    /// Invalid namespace or typed data.
    #[error(transparent)]
    Codec(#[from] CodecError),
    /// Backing capacity, limits, or lifecycle refused the operation.
    #[error(transparent)]
    Cache(#[from] Error),
}

/// A typed namespace on one active cache generation.
///
/// Views over the same [`Cache`] share its backing, limits, and eviction.
/// Release all borrowed reads and drop all but one cache handle before
/// preparing a handoff. The successor recreates views over the activated
/// cache using the same namespaces and facade-local defaults.
#[derive(Debug)]
pub struct RetainedCodecShardMap<K = SharedBytes, V = SharedBytes> {
    /// Active cache handle that participates in handoff draining.
    raw: Cache,
    /// Length-prefixed namespace used for point lookups and visits.
    namespace_prefix: SharedBytes,
    /// Relative TTL applied by typed writes without an explicit override.
    default_ttl_ms: Option<u64>,
    /// Encoded key and value type identities.
    _marker: PhantomData<fn(K, V)>,
}

impl<K, V> Clone for RetainedCodecShardMap<K, V> {
    fn clone(&self) -> Self {
        Self {
            raw: self.raw.clone(),
            namespace_prefix: self.namespace_prefix.clone(),
            default_ttl_ms: self.default_ttl_ms,
            _marker: PhantomData,
        }
    }
}

impl<K, V> RetainedCodecShardMap<K, V> {
    /// Wrap an active cache with a non-empty namespace and no facade default TTL.
    pub fn from_retained_engine(
        namespace: impl Into<SharedBytes>,
        raw: Cache,
    ) -> Result<Self, RetainedCodecError> {
        Self::from_retained_engine_with_default_ttl(namespace, raw, None)
    }

    /// Wrap an active cache with a non-empty namespace and a relative TTL default.
    ///
    /// The default applies to ordinary typed writes. Explicit TTL arguments
    /// override it, with `None` selecting a value without expiration.
    pub fn from_retained_engine_with_default_ttl(
        namespace: impl Into<SharedBytes>,
        raw: Cache,
        default_ttl_ms: Option<u64>,
    ) -> Result<Self, RetainedCodecError> {
        let namespace = namespace.into();
        if namespace.is_empty() {
            return Err(CodecError::EmptyNamespace.into());
        }
        if namespace.len().saturating_add(size_of::<u32>()) > raw.options().max_key_bytes as usize {
            return Err(Error::Limit.into());
        }
        Ok(Self {
            raw,
            namespace_prefix: namespace_prefix_bytes(&namespace),
            default_ttl_ms,
            _marker: PhantomData,
        })
    }

    /// Borrow the active cache handle shared by other namespaces.
    pub fn retained_engine(&self) -> &Cache {
        &self.raw
    }

    /// Consume this view to recover its cache handle for handoff.
    pub fn into_retained_engine(self) -> Cache {
        self.raw
    }

    /// Return the relative TTL applied when a write omits an override.
    pub const fn default_ttl_ms(&self) -> Option<u64> {
        self.default_ttl_ms
    }

    /// Insert or replace a typed value using the namespace default TTL.
    pub fn insert(&self, key: K, value: V) -> Result<(), RetainedCodecError>
    where
        K: CodecKey,
        V: CodecValueEncode,
    {
        self.insert_ref(&key, &value)
    }

    /// Insert or replace a borrowed value using the namespace default TTL.
    pub fn insert_ref<Q, W>(&self, key: &Q, value: &W) -> Result<(), RetainedCodecError>
    where
        K: Borrow<Q>,
        Q: CodecKey + ?Sized,
        W: CodecValueEncode + ?Sized,
    {
        self.insert_ref_with_ttl(key, value, self.default_ttl_ms)
    }

    /// Insert or replace a typed value with an explicit relative TTL.
    pub fn insert_with_ttl(
        &self,
        key: K,
        value: V,
        ttl_ms: Option<u64>,
    ) -> Result<(), RetainedCodecError>
    where
        K: CodecKey,
        V: CodecValueEncode,
    {
        self.insert_ref_with_ttl(&key, &value, ttl_ms)
    }

    /// Insert or replace a borrowed value with an explicit relative TTL.
    ///
    /// Passing `None` stores the value without expiration.
    pub fn insert_ref_with_ttl<Q, W>(
        &self,
        key: &Q,
        value: &W,
        ttl_ms: Option<u64>,
    ) -> Result<(), RetainedCodecError>
    where
        K: Borrow<Q>,
        Q: CodecKey + ?Sized,
        W: CodecValueEncode + ?Sized,
    {
        let key = self.namespaced_key(key.encode_key())?;
        self.raw.insert_with_deadline(
            key.as_slice(),
            value.encode_value().as_slice(),
            expires_at(ttl_ms),
        )?;
        Ok(())
    }

    /// Insert only when the key is absent or expired, using the namespace default TTL.
    pub fn try_insert_ref<Q, W>(&self, key: &Q, value: &W) -> Result<bool, RetainedCodecError>
    where
        K: Borrow<Q>,
        Q: CodecKey + ?Sized,
        W: CodecValueEncode + ?Sized,
    {
        self.try_insert_ref_with_ttl(key, value, self.default_ttl_ms)
    }

    /// Insert only when the key is absent or expired, using an explicit TTL.
    ///
    /// Passing `None` stores the value without expiration. A live key
    /// retains both its value and its deadline and returns `false`.
    pub fn try_insert_ref_with_ttl<Q, W>(
        &self,
        key: &Q,
        value: &W,
        ttl_ms: Option<u64>,
    ) -> Result<bool, RetainedCodecError>
    where
        K: Borrow<Q>,
        Q: CodecKey + ?Sized,
        W: CodecValueEncode + ?Sized,
    {
        let key = self.namespaced_key(key.encode_key())?;
        self.raw
            .insert_if_absent_with_deadline(
                key.as_slice(),
                value.encode_value().as_slice(),
                expires_at(ttl_ms),
            )
            .map_err(Into::into)
    }

    /// Return whether this namespace contains a live value for the key.
    pub fn contains_key<Q>(&self, key: &Q) -> Result<bool, RetainedCodecError>
    where
        K: Borrow<Q>,
        Q: CodecKey + ?Sized,
    {
        let key = self.namespaced_key(key.encode_key())?;
        Ok(self.raw.get(key.as_slice())?.is_some())
    }

    /// Copy a live value out of the mapping and decode it after releasing the lock.
    pub fn get<Q>(&self, key: &Q) -> Result<Option<V>, RetainedCodecError>
    where
        K: Borrow<Q>,
        Q: CodecKey + ?Sized,
        V: CodecValue,
    {
        let key = self.namespaced_key(key.encode_key())?;
        let bytes = self
            .raw
            .get(key.as_slice())?
            .map(|value| SharedBytes::copy_from_slice(&value));
        bytes.map(V::decode_bytes).transpose().map_err(Into::into)
    }

    /// Borrow a live value in its retained backing under the shard read lock.
    pub fn get_ref<Q>(
        &self,
        key: &Q,
    ) -> Result<Option<RetainedCodecShardMapRef<'_, V>>, RetainedCodecError>
    where
        K: Borrow<Q>,
        Q: CodecKey + ?Sized,
        V: CodecValue,
    {
        let key = self.namespaced_key(key.encode_key())?;
        Ok(self
            .raw
            .get(key.as_slice())?
            .map(|raw| RetainedCodecShardMapRef {
                raw,
                _marker: PhantomData,
            }))
    }

    /// Remove a live value and decode the bytes released by that removal.
    pub fn remove<Q>(&self, key: &Q) -> Result<Option<V>, RetainedCodecError>
    where
        K: Borrow<Q>,
        Q: CodecKey + ?Sized,
        V: CodecValue,
    {
        let key = self.namespaced_key(key.encode_key())?;
        self.raw
            .remove_owned(key.as_slice())?
            .map(V::decode_bytes)
            .transpose()
            .map_err(Into::into)
    }

    /// Remove a key without copying or decoding its value.
    pub fn delete<Q>(&self, key: &Q) -> Result<bool, RetainedCodecError>
    where
        K: Borrow<Q>,
        Q: CodecKey + ?Sized,
    {
        let key = self.namespaced_key(key.encode_key())?;
        self.raw.remove(key.as_slice()).map_err(Into::into)
    }

    /// Visit live decoded keys in this namespace, stopping when asked.
    ///
    /// Keep the callback local to the entry while it holds the shard read lock.
    /// Use application-level quiescence for a stable scan across shards and
    /// apply revocation writes after the visit returns.
    pub fn visit_keys(&self, mut visitor: impl FnMut(K) -> bool) -> Result<(), RetainedCodecError>
    where
        K: CodecKeyDecode,
    {
        let mut result = Ok(());
        self.raw.visit_prefix(&self.namespace_prefix, |key, _, _| {
            visit_decoded(
                decode_namespaced_key::<K>(&self.namespace_prefix, key),
                &mut result,
                &mut visitor,
            )
        });
        result.map_err(Into::into)
    }

    /// Return a sorted collection of visible keys from one namespace scan.
    pub fn keys(&self) -> Result<Vec<K>, RetainedCodecError>
    where
        K: CodecKeyDecode + Ord,
    {
        let mut keys = Vec::new();
        self.visit_keys(|key| {
            keys.push(key);
            true
        })?;
        keys.sort();
        Ok(keys)
    }

    /// Visit live decoded entries in this namespace, stopping when asked.
    ///
    /// Decoding and the callback hold the shard read lock for each entry.
    /// Keep the decoder and callback from reentering the cache.
    pub fn visit_entries(
        &self,
        mut visitor: impl FnMut(K, V) -> bool,
    ) -> Result<(), RetainedCodecError>
    where
        K: CodecKeyDecode,
        V: CodecValue,
    {
        let mut result = Ok(());
        self.raw
            .visit_prefix(&self.namespace_prefix, |key, value, _| {
                visit_decoded(
                    decode_namespaced_entry::<K, V>(&self.namespace_prefix, key, value),
                    &mut result,
                    |(key, value)| visitor(key, value),
                )
            });
        result.map_err(Into::into)
    }

    /// Return visible entries sorted by decoded key.
    pub fn entries(&self) -> Result<Vec<(K, V)>, RetainedCodecError>
    where
        K: CodecKeyDecode + Ord,
        V: CodecValue,
    {
        let mut entries = Vec::new();
        self.visit_entries(|key, value| {
            entries.push((key, value));
            true
        })?;
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(entries)
    }

    /// Check the encoded key limit before allocating its bounded prefix and suffix.
    fn namespaced_key<'a>(
        &self,
        key: EncodedBytes<'a>,
    ) -> Result<EncodedBytes<'a>, RetainedCodecError> {
        if key
            .as_slice()
            .len()
            .saturating_add(self.namespace_prefix.len())
            > self.raw.options().max_key_bytes as usize
        {
            return Err(Error::Limit.into());
        }
        Ok(encode_namespaced_key(&self.namespace_prefix, key))
    }
}

/// Borrowed typed read guard that pins retained bytes for the lifetime of the view.
pub struct RetainedCodecShardMapRef<'a, V: CodecValue> {
    /// Borrow of the active mapped cache under its shard read lock.
    raw: Value<'a>,
    /// Codec used to interpret the pinned bytes.
    _marker: PhantomData<V>,
}

impl<V: CodecValue> RetainedCodecShardMapRef<'_, V> {
    /// Return the stored bytes while their backing remains pinned.
    pub fn raw(&self) -> &[u8] {
        &self.raw
    }

    /// Decode a typed value that may borrow from the pinned bytes.
    pub fn value(&self) -> Result<V::Borrowed<'_>, CodecError> {
        V::decode_borrowed(self.raw())
    }
}

/// Resolve a facade TTL override to an absolute deadline using the cache clock.
fn expires_at(ttl_ms: Option<u64>) -> Option<u64> {
    ttl_ms.map(|ttl| ttl_now_millis().saturating_add(ttl))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::succession::{Options, protect_current_process};

    #[test]
    fn namespaces_share_backing_with_independent_ttl_and_visits() {
        protect_current_process().expect("protect retained mappings");
        let cache = Cache::create(Options {
            capacity: 8,
            max_key_bytes: 64,
            max_value_bytes: 64,
            default_ttl_ms: Some(0),
        })
        .expect("create retained cache");
        let left = RetainedCodecShardMap::<String, String>::from_retained_engine_with_default_ttl(
            SharedBytes::from_static(b"left"),
            cache.clone(),
            Some(0),
        )
        .expect("left namespace");
        let other = RetainedCodecShardMap::<String, String>::from_retained_engine(
            SharedBytes::from_static(b"left-extra"),
            cache,
        )
        .expect("other namespace");

        left.insert_ref("key", "expired")
            .expect("namespace default");
        assert_eq!(left.get("key").expect("expired lookup"), None);
        left.insert_ref_with_ttl("key", "left", None)
            .expect("explicit no expiration");
        assert!(other.try_insert_ref("key", "other").expect("other insert"));
        assert!(
            !other
                .try_insert_ref("key", "replacement")
                .expect("live key")
        );
        assert_eq!(
            left.get_ref("key")
                .expect("borrow lookup")
                .expect("visible value")
                .value()
                .expect("decode value"),
            "left"
        );
        assert_eq!(left.keys().expect("left keys"), ["key"]);
        assert_eq!(
            other.entries().expect("other entries"),
            [("key".to_owned(), "other".to_owned())]
        );
        let mut live_rows = 0;
        left.retained_engine().visit_prefix(b"", |_, _, _| {
            live_rows += 1;
            true
        });
        assert_eq!(live_rows, 2);
        assert_eq!(
            left.remove("key").expect("remove left").as_deref(),
            Some("left")
        );
        assert!(!left.contains_key("key").expect("left absent"));
        assert_eq!(
            other.get("key").expect("other visible").as_deref(),
            Some("other")
        );
    }
}
