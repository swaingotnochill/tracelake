//! Process-wide caches for search: decoded segment summary tables, opened
//! text indexes, and decoded path index entries, each bounded in bytes and
//! evicted least recently used first.
//!
//! Entries are keyed by object path and checksum, so a rewritten file is a
//! new key and never serves stale data. A value is shared through an `Arc`:
//! a search keeps what it is using alive even if the entry is evicted.

use std::collections::HashMap;
use std::hash::Hash;
use std::sync::{Arc, Mutex, MutexGuard};
use tracelake_core::{PathDirectory, PathEntry};

use super::columns::PathValues;
use super::hot::HotTables;
use super::hot_values::HotValues;
use super::layers::{FileKey, LayerIndex, SegmentTable};
use super::merged::MergedTraces;
use super::text::{HotTextIndexes, OpenedText};

/// Default byte budget of the summary table cache.
pub const DEFAULT_TABLE_CACHE_BYTES: usize = 512 * 1024 * 1024;

/// Environment variable that overrides [`DEFAULT_TABLE_CACHE_BYTES`].
pub const TABLE_CACHE_BYTES_ENV: &str = "TRACELAKE_SEARCH_TABLE_CACHE_BYTES";

/// Most opened text indexes kept at once.
pub const DEFAULT_TEXT_INDEX_CACHE_ENTRIES: usize = 1_024;

/// Default byte budget of the decoded attribute value cache.
pub const DEFAULT_PATH_VALUES_CACHE_BYTES: usize = 256 * 1024 * 1024;

/// Environment variable that overrides [`DEFAULT_PATH_VALUES_CACHE_BYTES`].
pub const PATH_VALUES_CACHE_BYTES_ENV: &str = "TRACELAKE_SEARCH_VALUES_CACHE_BYTES";

/// Default byte budget of the path index entry cache.
pub const DEFAULT_PATH_CACHE_BYTES: usize = 64 * 1024 * 1024;

/// A value and its accounting in a [`ByteLru`].
struct Slot<V> {
    value: Arc<V>,
    bytes: usize,
    last_used: u64,
}

struct LruState<K, V> {
    slots: HashMap<K, Slot<V>>,
    used_bytes: usize,
    clock: u64,
}

/// A map bounded by the summed size of its values. Inserting past the budget
/// evicts the least recently used entries; the newest entry always stays,
/// even if it alone is over the budget.
pub struct ByteLru<K, V> {
    budget: usize,
    state: Mutex<LruState<K, V>>,
}

impl<K: Eq + Hash + Clone, V> ByteLru<K, V> {
    /// An empty cache holding at most `budget` bytes.
    pub fn new(budget: usize) -> Self {
        Self {
            budget,
            state: Mutex::new(LruState {
                slots: HashMap::new(),
                used_bytes: 0,
                clock: 0,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, LruState<K, V>> {
        match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// The cached value for `key`, marking it recently used.
    pub fn get(&self, key: &K) -> Option<Arc<V>> {
        let mut state = self.lock();
        state.clock += 1;
        let now = state.clock;
        let slot = state.slots.get_mut(key)?;
        slot.last_used = now;
        Some(Arc::clone(&slot.value))
    }

    /// Stores a value of `bytes` size, evicting older entries as needed.
    pub fn insert(&self, key: K, value: Arc<V>, bytes: usize) {
        let mut state = self.lock();
        if self.budget == 0 {
            state.slots.clear();
            state.used_bytes = 0;
            return;
        }
        state.clock += 1;
        let last_used = state.clock;
        if let Some(old) = state.slots.insert(
            key.clone(),
            Slot {
                value,
                bytes,
                last_used,
            },
        ) {
            state.used_bytes -= old.bytes;
        }
        state.used_bytes += bytes;
        while state.used_bytes > self.budget && state.slots.len() > 1 {
            let oldest = state
                .slots
                .iter()
                .filter(|(candidate, _)| **candidate != key)
                .min_by_key(|(_, slot)| slot.last_used)
                .map(|(candidate, _)| candidate.clone());
            let Some(oldest) = oldest else { break };
            if let Some(evicted) = state.slots.remove(&oldest) {
                state.used_bytes -= evicted.bytes;
            }
        }
    }

    /// Bytes currently accounted to cached values.
    pub fn used_bytes(&self) -> usize {
        self.lock().used_bytes
    }

    /// Number of cached values.
    pub fn len(&self) -> usize {
        self.lock().slots.len()
    }

    /// Whether the cache holds nothing.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// A fixed-size set of bits, one per span or trace ordinal.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Bits {
    words: Vec<u64>,
}

/// Bits per word of a [`Bits`].
const WORD_BITS: usize = 64;

impl Bits {
    /// `len` cleared bits.
    pub fn new(len: usize) -> Self {
        Self {
            words: vec![0; len.div_ceil(WORD_BITS)],
        }
    }

    /// Sets bit `index`; an index past the end is ignored.
    pub fn set(&mut self, index: usize) {
        if let Some(word) = self.words.get_mut(index / WORD_BITS) {
            *word |= 1 << (index % WORD_BITS);
        }
    }

    /// Whether bit `index` is set; past the end is unset.
    pub fn get(&self, index: usize) -> bool {
        self.words
            .get(index / WORD_BITS)
            .is_some_and(|word| word & (1 << (index % WORD_BITS)) != 0)
    }

    /// Heap bytes held.
    pub fn heap_bytes(&self) -> usize {
        self.words.len() * std::mem::size_of::<u64>()
    }
}

/// A (tenant, namespace) pair.
pub type NamespaceKey = (String, String);

/// Most namespaces whose hot text index is kept at once.
pub const MAX_CACHED_NAMESPACES: usize = 64;

/// Byte budget of the layer indexes (trace id to segments) of all namespaces.
pub const LAYER_CACHE_BYTES: usize = 256 * 1024 * 1024;

/// Byte budget of the hot trace tables of all namespaces.
pub const HOT_TABLE_CACHE_BYTES: usize = 512 * 1024 * 1024;

/// Byte budget of the merged tables of layered traces of all namespaces.
pub const MERGED_CACHE_BYTES: usize = 256 * 1024 * 1024;

/// Byte budget of the hot text indexes of all namespaces, counted as the
/// stored bytes of the spans they index.
pub const HOT_TEXT_CACHE_BYTES: usize = 512 * 1024 * 1024;

/// Byte budget of the decoded attribute values of hot spans.
pub const HOT_VALUES_CACHE_BYTES: usize = 128 * 1024 * 1024;

/// Every cache a search uses, shared by all clones of a reader.
pub struct SearchCaches {
    /// Summary tables by table file key.
    pub tables: ByteLru<FileKey, SegmentTable>,
    /// Path directories by `.pathdir` file key.
    pub directories: ByteLru<FileKey, PathDirectory>,
    /// Decoded path entries by `.paths` file key and path.
    pub path_entries: ByteLru<(FileKey, String), PathEntry>,
    /// Attribute values decoded from packs, by pack file key and path.
    pub path_values: ByteLru<(FileKey, String), PathValues>,
    /// Opened segment text indexes by `.text` file key.
    pub texts: ByteLru<FileKey, OpenedText>,
    /// Hot text indexes by namespace.
    pub hot_text: HotTextIndexes,
    /// Decoded attribute values of hot spans, by namespace and path.
    pub hot_values: HotValues,
    layers: ByteLru<NamespaceKey, LayerIndex>,
    hot: ByteLru<NamespaceKey, HotTables>,
    merged: ByteLru<NamespaceKey, MergedTraces>,
}

impl Default for SearchCaches {
    fn default() -> Self {
        Self {
            tables: ByteLru::new(budget_from_env(
                TABLE_CACHE_BYTES_ENV,
                DEFAULT_TABLE_CACHE_BYTES,
            )),
            directories: ByteLru::new(DEFAULT_PATH_CACHE_BYTES),
            path_entries: ByteLru::new(DEFAULT_PATH_CACHE_BYTES),
            texts: ByteLru::new(DEFAULT_TEXT_INDEX_CACHE_ENTRIES),
            path_values: ByteLru::new(budget_from_env(
                PATH_VALUES_CACHE_BYTES_ENV,
                DEFAULT_PATH_VALUES_CACHE_BYTES,
            )),
            hot_text: HotTextIndexes::default(),
            hot_values: HotValues::default(),
            layers: ByteLru::new(LAYER_CACHE_BYTES),
            hot: ByteLru::new(HOT_TABLE_CACHE_BYTES),
            merged: ByteLru::new(MERGED_CACHE_BYTES),
        }
    }
}

impl SearchCaches {
    /// The cached layer index of a namespace.
    pub fn layers(&self, key: &NamespaceKey) -> Option<Arc<LayerIndex>> {
        self.layers.get(key)
    }

    /// Caches a namespace's layer index.
    pub fn store_layers(&self, key: NamespaceKey, index: Arc<LayerIndex>) {
        let bytes = index.heap_bytes();
        self.layers.insert(key, index, bytes);
    }

    /// The cached hot tables of a namespace.
    pub fn hot(&self, key: &NamespaceKey) -> Option<Arc<HotTables>> {
        self.hot.get(key)
    }

    /// The merged tables of a namespace's layered traces from the last search.
    pub(crate) fn merged(&self, key: &NamespaceKey) -> Option<Arc<MergedTraces>> {
        self.merged.get(key)
    }

    /// Replaces a namespace's merged tables with the ones the last search used.
    pub(crate) fn store_merged(&self, key: NamespaceKey, merged: Arc<MergedTraces>) {
        let bytes = merged.heap_bytes();
        self.merged.insert(key, merged, bytes);
    }

    /// Caches a namespace's hot tables.
    pub fn store_hot(&self, key: NamespaceKey, tables: Arc<HotTables>) {
        let bytes = tables.heap_bytes();
        self.hot.insert(key, tables, bytes);
    }
}

/// Reads a byte budget from the environment, or uses `default`.
pub fn budget_from_env(name: &str, default: usize) -> usize {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_least_recently_used_entry_is_evicted_first() {
        let cache: ByteLru<&str, u32> = ByteLru::new(10);
        cache.insert("a", Arc::new(1), 4);
        cache.insert("b", Arc::new(2), 4);
        assert_eq!(cache.get(&"a").as_deref(), Some(&1));
        cache.insert("c", Arc::new(3), 4);
        assert!(cache.get(&"b").is_none(), "b was used least recently");
        assert_eq!(cache.get(&"a").as_deref(), Some(&1));
        assert_eq!(cache.get(&"c").as_deref(), Some(&3));
        assert_eq!(cache.used_bytes(), 8);
        assert_eq!(cache.len(), 2);
    }

    #[test]
    fn an_oversized_entry_stays_alone_and_replacing_a_key_rebalances() {
        let cache: ByteLru<u8, u8> = ByteLru::new(5);
        cache.insert(1, Arc::new(1), 3);
        cache.insert(2, Arc::new(2), 50);
        assert_eq!(cache.len(), 1);
        assert!(cache.get(&2).is_some());
        cache.insert(2, Arc::new(9), 2);
        assert_eq!(cache.used_bytes(), 2);
        assert!(!cache.is_empty());
    }

    #[test]
    fn a_zero_byte_budget_disables_caching() {
        let cache: ByteLru<&str, u32> = ByteLru::new(0);
        cache.insert("a", Arc::new(1), 1);
        assert!(cache.is_empty());
        assert_eq!(cache.used_bytes(), 0);
        assert!(cache.get(&"a").is_none());
    }

    #[test]
    fn bits_set_and_read_back() {
        let mut bits = Bits::new(130);
        bits.set(0);
        bits.set(129);
        bits.set(500);
        assert!(bits.get(0) && bits.get(129));
        assert!(!bits.get(1) && !bits.get(500));
        assert_eq!(bits.heap_bytes(), 24);
    }

    #[test]
    fn budgets_fall_back_to_the_default() {
        assert_eq!(budget_from_env("TRACELAKE_TEST_UNSET_BUDGET", 7), 7);
    }
}
