// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

use msd_request::RequestKey;
use msd_store::MsdStore;
use msd_table::{LazyChunk, Series};
use rustc_hash::FxHashMap;

use crate::{
  errors::DbError, index::IndexItem, schema::TableSchema, worker::agg_state::AggState,
  worker::chan::Chan,
};

#[derive(Debug)]
pub enum LastChunk {
  /// Read-only lazy per-group chunks; `slots.len() == access.len() == schema.group_count`.
  Lazy {
    slots: Vec<Option<LazyChunk>>,
    access: Vec<u64>,
  },
  /// Writable materialized bare column `Series`; length == `schema.column_count()`.
  Materialized(Vec<Series>),
}

#[derive(Debug)]
pub struct CacheValue {
  pub last: LastChunk,
  pub lazy_prev: Option<(u32, Vec<Option<LazyChunk>>)>,
  pub index: Vec<IndexItem>,
  pub state: Vec<(usize, AggState)>,
  pub chan: Option<Vec<Chan>>,
  pub last_changed: i64,
  pub dirty: bool,
  pub last_access: u64,
  pub cached_bytes: usize,
}

impl CacheValue {
  pub fn approx_bytes(&self) -> usize {
    let index_bytes = self.index.capacity() * std::mem::size_of::<IndexItem>();
    let last_bytes = match &self.last {
      LastChunk::Lazy { slots, access } => {
        slots.capacity() * std::mem::size_of::<Option<LazyChunk>>()
          + access.capacity() * std::mem::size_of::<u64>()
          + slots.iter().flatten().map(LazyChunk::approx_bytes).sum::<usize>()
      }
      LastChunk::Materialized(cols) => {
        cols.capacity() * std::mem::size_of::<Series>()
          + cols.iter().map(Series::approx_bytes).sum::<usize>()
      }
    };
    let prev_bytes = match &self.lazy_prev {
      Some((_, slots)) => {
        slots.capacity() * std::mem::size_of::<Option<LazyChunk>>()
          + slots.iter().flatten().map(LazyChunk::approx_bytes).sum::<usize>()
      }
      None => 0,
    };
    let state_bytes = self.state.capacity() * std::mem::size_of::<(usize, AggState)>();

    std::mem::size_of::<CacheValue>() + index_bytes + last_bytes + prev_bytes + state_bytes
  }

  /// Demote a clean `Materialized` buffer back to an unloaded `Lazy` shell.
  /// Preserves `state` and `chan` so active-PK incremental aggregation/forwarding stays accurate.
  pub fn demote_to_lazy(&mut self, group_count: usize) {
    self.last = LastChunk::Lazy {
      slots: vec![None; group_count],
      access: vec![0; group_count],
    };
  }

  pub fn materialize_for_write<S: MsdStore>(
    &mut self,
    store: &S,
    key: &RequestKey,
    schema: &TableSchema,
  ) -> Result<(), DbError> {
    if let LastChunk::Lazy { slots, .. } = &mut self.last {
      let last_item_count = self.index.last().map_or(0, |i| i.count);
      if self.index.is_empty() || last_item_count == 0 {
        self.last = LastChunk::Materialized(schema.new_empty_series());
      } else {
        let last_seq = (self.index.len() - 1) as u32;
        ensure_lazy_groups_loaded(store, schema, key, last_seq, slots, None)?;

        let old_slots = std::mem::replace(slots, Vec::new());
        let mut cols = schema.new_empty_series();
        let expected_rows = last_item_count as usize;

        for (g, slot_opt) in old_slots.into_iter().enumerate() {
          if let Some(lazy) = slot_opt {
            let group_series = lazy.into_all_series()?;
            for (local_idx, &global_idx) in schema.group_global_cols[g].iter().enumerate() {
              if let Some(s) = group_series.get(local_idx) {
                cols[global_idx] = s.clone();
              } else {
                cols[global_idx] = Series::empty_rows(schema.col_types[global_idx], expected_rows);
              }
            }
          } else if schema.is_grouped() && g > 0 {
            for &global_idx in &schema.group_global_cols[g] {
              cols[global_idx] = Series::empty_rows(schema.col_types[global_idx], expected_rows);
            }
          } else {
            return Err(DbError::ChunkMissing(key.clone(), last_seq));
          }
        }
        self.last = LastChunk::Materialized(cols);
      }
    }

    if self.state.is_empty() && !schema.agg_specs.is_empty() {
      self.state = schema.build_agg_states();
    }
    if self.chan.is_none() && schema.chan_templates.is_some() {
      self.chan = schema.clone_chans();
    }
    Ok(())
  }

  pub fn row_count(&self) -> usize {
    match &self.last {
      LastChunk::Materialized(cols) => cols.first().map_or(0, |s| s.len()),
      LastChunk::Lazy { .. } => self.index.last().map_or(0, |i| i.count as usize),
    }
  }

  pub fn first_pk(&self, pk_col: usize) -> i64 {
    match &self.last {
      LastChunk::Materialized(cols) => cols
        .get(pk_col)
        .and_then(|s| s.get_datetime())
        .and_then(|ts| ts.first())
        .copied()
        .unwrap_or(0),
      LastChunk::Lazy { .. } => self.index.last().map_or(0, |i| i.start),
    }
  }

  pub fn last_pk(&self, pk_col: usize) -> i64 {
    match &self.last {
      LastChunk::Materialized(cols) => cols
        .get(pk_col)
        .and_then(|s| s.get_datetime())
        .and_then(|ts| ts.last())
        .copied()
        .unwrap_or(0),
      LastChunk::Lazy { .. } => self.index.last().map_or(0, |i| i.end),
    }
  }
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct EvictionStats {
  pub evicted_prev: usize,
  pub evicted_groups: usize,
  pub demoted_materialized: usize,
  pub evicted_entries: usize,
  pub flushed_dirty: usize,
  pub bytes_before: usize,
  pub bytes_after: usize,
}

#[derive(Debug, Default)]
pub struct WorkerCache {
  map: FxHashMap<RequestKey, CacheValue>,
  clock: u64,
  total_bytes: usize,
  max_bytes: usize,
  target_bytes: usize,
}

impl WorkerCache {
  pub fn new(max_bytes: usize) -> Self {
    Self {
      map: FxHashMap::default(),
      clock: 0,
      total_bytes: 0,
      max_bytes,
      target_bytes: (max_bytes / 100) * 85 + ((max_bytes % 100) * 85) / 100,
    }
  }

  #[inline]
  pub fn total_bytes(&self) -> usize {
    self.total_bytes
  }

  #[inline]
  pub fn max_bytes(&self) -> usize {
    self.max_bytes
  }

  #[inline]
  pub fn len(&self) -> usize {
    self.map.len()
  }

  #[inline]
  pub fn needs_eviction(&self) -> bool {
    self.max_bytes > 0 && self.total_bytes > self.max_bytes
  }

  #[inline]
  pub fn next_tick(&mut self) -> u64 {
    self.clock = self.clock.wrapping_add(1);
    self.clock
  }

  #[inline]
  pub fn contains_key(&self, key: &RequestKey) -> bool {
    self.map.contains_key(key)
  }

  #[inline]
  pub fn get(&self, key: &RequestKey) -> Option<&CacheValue> {
    self.map.get(key)
  }

  #[inline]
  pub fn get_mut(&mut self, key: &RequestKey) -> Option<&mut CacheValue> {
    self.map.get_mut(key)
  }

  pub fn insert(&mut self, key: RequestKey, mut value: CacheValue) -> Option<CacheValue> {
    let bytes = value.approx_bytes();
    value.cached_bytes = bytes;
    value.last_access = self.next_tick();
    self.total_bytes += bytes;
    let old = self.map.insert(key, value);
    if let Some(ref prev) = old {
      self.total_bytes = self.total_bytes.saturating_sub(prev.cached_bytes);
    }
    old
  }

  pub fn remove(&mut self, key: &RequestKey) -> Option<CacheValue> {
    let old = self.map.remove(key);
    if let Some(ref removed) = old {
      self.total_bytes = self.total_bytes.saturating_sub(removed.cached_bytes);
    }
    old
  }

  pub fn retain<F: FnMut(&RequestKey, &mut CacheValue) -> bool>(&mut self, mut f: F) {
    let total = &mut self.total_bytes;
    self.map.retain(|k, v| {
      let keep = f(k, v);
      if !keep {
        *total = total.saturating_sub(v.cached_bytes);
      }
      keep
    });
  }

  pub fn iter_mut(&mut self) -> impl Iterator<Item = (&RequestKey, &mut CacheValue)> {
    self.map.iter_mut()
  }

  pub fn touch_and_refresh(&mut self, key: &RequestKey, accessed_groups: Option<&[u16]>) {
    let tick = self.next_tick();
    if let Some(val) = self.map.get_mut(key) {
      val.last_access = tick;
      if let (Some(groups), LastChunk::Lazy { slots, access }) =
        (accessed_groups, &mut val.last)
      {
        if access.len() < slots.len() {
          access.resize(slots.len(), 0);
        }
        for &g in groups {
          let gi = g as usize;
          if gi < access.len() {
            access[gi] = tick;
          }
        }
      }
      let new_bytes = val.approx_bytes();
      self.total_bytes = self.total_bytes.saturating_sub(val.cached_bytes) + new_bytes;
      val.cached_bytes = new_bytes;
    }
  }

  pub fn recompute_total_bytes(&mut self) {
    let mut total = 0usize;
    for val in self.map.values_mut() {
      let b = val.approx_bytes();
      val.cached_bytes = b;
      total += b;
    }
    self.total_bytes = total;
  }

  /// Evict entries in tiered LRU order down to `target_bytes`:
  /// 1. `lazy_prev`
  /// 2. Cold `Lazy` groups & clean `Materialized` (`dirty == false`)
  /// 3. Clean empty `Lazy` entry shells
  /// 4. Dirty `Materialized` safety valve (flush + demote)
  pub fn evict_to_budget<FGroupCount, FFlush>(
    &mut self,
    pinned: Option<&RequestKey>,
    group_count_fn: FGroupCount,
    mut flush_dirty_fn: FFlush,
  ) -> EvictionStats
  where
    FGroupCount: Fn(&str) -> usize,
    FFlush: FnMut(&RequestKey, &CacheValue) -> Result<bool, DbError>,
  {
    let mut stats = EvictionStats {
      bytes_before: self.total_bytes,
      bytes_after: self.total_bytes,
      ..Default::default()
    };
    if !self.needs_eviction() {
      return stats;
    }

    // Tier 1: Evict `lazy_prev` sorted by entry `last_access` ascending
    let mut prev_candidates: Vec<(u64, RequestKey)> = self
      .map
      .iter()
      .filter(|(k, v)| pinned != Some(*k) && v.lazy_prev.is_some())
      .map(|(k, v)| (v.last_access, k.clone()))
      .collect();
    prev_candidates.sort_unstable_by_key(|(tick, _)| *tick);

    for (_, k) in prev_candidates {
      if self.total_bytes <= self.target_bytes {
        break;
      }
      if let Some(v) = self.map.get_mut(&k)
        && v.lazy_prev.is_some()
      {
        v.lazy_prev = None;
        let new_bytes = v.approx_bytes();
        self.total_bytes = self.total_bytes.saturating_sub(v.cached_bytes) + new_bytes;
        v.cached_bytes = new_bytes;
        stats.evicted_prev += 1;
      }
    }

    if self.total_bytes <= self.target_bytes {
      stats.bytes_after = self.total_bytes;
      return stats;
    }

    // Tier 2: Cold `Lazy` groups & clean `Materialized` (`dirty == false`) in unified LRU order
    #[derive(Clone, Copy)]
    enum Tier2Kind {
      CleanMaterialized,
      LazyGroup(usize),
    }

    let mut tier2: Vec<(u64, u8, RequestKey, Tier2Kind)> = Vec::new();
    for (k, v) in &self.map {
      if pinned == Some(k) {
        continue;
      }
      match &v.last {
        LastChunk::Materialized(_) if !v.dirty => {
          tier2.push((v.last_access, 0u8, k.clone(), Tier2Kind::CleanMaterialized));
        }
        LastChunk::Lazy { slots, access } => {
          for (g, slot) in slots.iter().enumerate() {
            if slot.is_some() {
              let t = access.get(g).copied().unwrap_or(0);
              tier2.push((t, 1u8, k.clone(), Tier2Kind::LazyGroup(g)));
            }
          }
        }
        LastChunk::Materialized(_) => {}
      }
    }
    tier2.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));

    for (_, _, k, kind) in tier2 {
      if self.total_bytes <= self.target_bytes {
        break;
      }
      let Some(v) = self.map.get_mut(&k) else {
        continue;
      };
      match kind {
        Tier2Kind::CleanMaterialized => {
          if matches!(v.last, LastChunk::Materialized(_)) && !v.dirty {
            let gc = group_count_fn(k.table.as_str());
            v.demote_to_lazy(gc);
            let new_bytes = v.approx_bytes();
            self.total_bytes = self.total_bytes.saturating_sub(v.cached_bytes) + new_bytes;
            v.cached_bytes = new_bytes;
            stats.demoted_materialized += 1;
          }
        }
        Tier2Kind::LazyGroup(g) => {
          if let LastChunk::Lazy { slots, access } = &mut v.last
            && slots.get(g).is_some_and(|s| s.is_some())
          {
            slots[g] = None;
            if g < access.len() {
              access[g] = 0;
            }
            let new_bytes = v.approx_bytes();
            self.total_bytes = self.total_bytes.saturating_sub(v.cached_bytes) + new_bytes;
            v.cached_bytes = new_bytes;
            stats.evicted_groups += 1;
          }
        }
      }
    }

    if self.total_bytes <= self.target_bytes {
      stats.bytes_after = self.total_bytes;
      return stats;
    }

    // Tier 3: Evict entire clean empty-shell entries
    let mut shell_candidates: Vec<(u64, RequestKey)> = self
      .map
      .iter()
      .filter(|(k, v)| {
        pinned != Some(*k)
          && !v.dirty
          && v.lazy_prev.is_none()
          && matches!(&v.last, LastChunk::Lazy { slots, .. } if slots.iter().all(|s| s.is_none()))
      })
      .map(|(k, v)| (v.last_access, k.clone()))
      .collect();
    shell_candidates.sort_unstable_by_key(|(tick, _)| *tick);

    for (_, k) in shell_candidates {
      if self.total_bytes <= self.target_bytes {
        break;
      }
      if self.remove(&k).is_some() {
        stats.evicted_entries += 1;
      }
    }

    if self.total_bytes <= self.target_bytes {
      stats.bytes_after = self.total_bytes;
      return stats;
    }

    // Tier 4: Dirty `Materialized` safety valve (flush then demote)
    let mut dirty_candidates: Vec<(u64, RequestKey)> = self
      .map
      .iter()
      .filter(|(k, v)| {
        pinned != Some(*k) && v.dirty && matches!(v.last, LastChunk::Materialized(_))
      })
      .map(|(k, v)| (v.last_access, k.clone()))
      .collect();
    dirty_candidates.sort_unstable_by_key(|(tick, _)| *tick);

    for (_, k) in dirty_candidates {
      if self.total_bytes <= self.target_bytes {
        break;
      }
      let Some(v) = self.map.get_mut(&k) else {
        continue;
      };
      if !v.dirty || !matches!(v.last, LastChunk::Materialized(_)) {
        continue;
      }
      if let Ok(true) = flush_dirty_fn(&k, v) {
        v.dirty = false;
        let gc = group_count_fn(k.table.as_str());
        v.demote_to_lazy(gc);
        let new_bytes = v.approx_bytes();
        self.total_bytes = self.total_bytes.saturating_sub(v.cached_bytes) + new_bytes;
        v.cached_bytes = new_bytes;
        stats.flushed_dirty += 1;
      }
    }

    stats.bytes_after = self.total_bytes;
    stats
  }
}

/// Ensure the specified `needed_groups` (or all groups if `None`) are loaded into `slots`.
pub fn ensure_lazy_groups_loaded<S: MsdStore>(
  store: &S,
  schema: &TableSchema,
  key: &RequestKey,
  seq: u32,
  slots: &mut Vec<Option<LazyChunk>>,
  needed_groups: Option<&[u16]>,
) -> Result<(), DbError> {
  if slots.len() < schema.group_count {
    slots.resize_with(schema.group_count, || None);
  }

  let mut missing: Vec<u16> = Vec::new();
  match needed_groups {
    Some(groups) => {
      for &g in groups {
        let gi = g as usize;
        if gi < slots.len() && slots[gi].is_none() {
          missing.push(g);
        }
      }
    }
    None => {
      for g in 0..schema.group_count {
        if slots[g].is_none() {
          missing.push(g as u16);
        }
      }
    }
  }

  if missing.is_empty() {
    return Ok(());
  }

  if missing.len() == 1 {
    let g = missing[0];
    let data_key = schema.data_key(&key.obj, g, seq);
    if let Some(bytes) = store.get(data_key, &key.table)? {
      slots[g as usize] = Some(LazyChunk::new(bytes.into_boxed_slice()));
    } else if !schema.is_grouped() || g == 0 {
      return Err(DbError::ChunkMissing(key.clone(), seq));
    }
    return Ok(());
  }

  let keys: Vec<Vec<u8>> = missing
    .iter()
    .map(|&g| schema.data_key(&key.obj, g, seq).into_bytes())
    .collect();
  let values = store.multi_get(&keys, &key.table)?;
  for (&g, val_opt) in missing.iter().zip(values.into_iter()) {
    if let Some(bytes) = val_opt {
      slots[g as usize] = Some(LazyChunk::new(bytes.into_boxed_slice()));
    } else if !schema.is_grouped() || g == 0 {
      return Err(DbError::ChunkMissing(key.clone(), seq));
    }
  }

  Ok(())
}

#[cfg(test)]
mod tests {
  use super::*;
  use msd_table::encode_series_chunk_v2;

  fn dummy_key(obj: &str) -> RequestKey {
    RequestKey::new("t", obj)
  }

  fn dummy_lazy_chunk(rows: usize) -> LazyChunk {
    let cols = vec![
      Series::DateTime((0..rows as i64).map(|i| i * 1000).collect()),
      Series::Float64(vec![1.0; rows]),
    ];
    let bytes = encode_series_chunk_v2(&cols).unwrap();
    LazyChunk::new(bytes.into_boxed_slice())
  }

  fn dummy_materialized(rows: usize, dirty: bool) -> CacheValue {
    CacheValue {
      last: LastChunk::Materialized(vec![
        Series::DateTime((0..rows as i64).map(|i| i * 1000).collect()),
        Series::Float64(vec![1.0; rows]),
      ]),
      lazy_prev: None,
      index: vec![IndexItem {
        start: 0,
        end: (rows as i64) * 1000,
        count: rows as u64,
      }],
      state: Vec::new(),
      chan: None,
      last_changed: 0,
      dirty,
      last_access: 0,
      cached_bytes: 0,
    }
  }

  #[test]
  fn test_worker_cache_weight_accounting() {
    let mut cache = WorkerCache::new(1024 * 1024);
    assert_eq!(cache.total_bytes(), 0);

    let k1 = dummy_key("A");
    let k2 = dummy_key("B");
    cache.insert(k1.clone(), dummy_materialized(100, false));
    cache.insert(k2.clone(), dummy_materialized(50, true));

    let manual_sum: usize = cache.map.values().map(CacheValue::approx_bytes).sum();
    assert_eq!(cache.total_bytes(), manual_sum);

    // Demote A and refresh
    cache.get_mut(&k1).unwrap().demote_to_lazy(4);
    cache.touch_and_refresh(&k1, None);
    let manual_sum2: usize = cache.map.values().map(CacheValue::approx_bytes).sum();
    assert_eq!(cache.total_bytes(), manual_sum2);

    // Retain keeps total_bytes exact
    cache.retain(|k, _| k == &k1);
    assert_eq!(
      cache.total_bytes(),
      cache.get(&k1).unwrap().approx_bytes()
    );

    // Remove drops to 0
    cache.remove(&k1);
    assert_eq!(cache.total_bytes(), 0);
  }

  #[test]
  fn test_worker_cache_eviction_priority() {
    let mut cache = WorkerCache::new(1000);

    // Entry 1: clean Lazy with lazy_prev + 2 loaded groups (group 0 older, group 1 newer)
    let k_prev = dummy_key("PREV");
    cache.insert(
      k_prev.clone(),
      CacheValue {
        last: LastChunk::Lazy {
          slots: vec![Some(dummy_lazy_chunk(40)), Some(dummy_lazy_chunk(40))],
          access: vec![1, 100],
        },
        lazy_prev: Some((0, vec![Some(dummy_lazy_chunk(60)), None])),
        index: vec![
          IndexItem {
            start: 0,
            end: 60,
            count: 60,
          },
          IndexItem {
            start: 61,
            end: 100,
            count: 40,
          },
        ],
        state: Vec::new(),
        chan: None,
        last_changed: 0,
        dirty: false,
        last_access: 0,
        cached_bytes: 0,
      },
    );
    // Preserve explicit group access timestamps after insert
    if let LastChunk::Lazy { access, .. } = &mut cache.get_mut(&k_prev).unwrap().last {
      access[0] = 1;
      access[1] = 100;
    }

    // Entry 2: clean Materialized (dirty == false), older last_access
    let k_clean_mat = dummy_key("CLEAN_MAT");
    cache.insert(k_clean_mat.clone(), dummy_materialized(60, false));
    cache.get_mut(&k_clean_mat).unwrap().last_access = 5;

    // Entry 3: dirty Materialized (dirty == true)
    let k_dirty_mat = dummy_key("DIRTY_MAT");
    cache.insert(k_dirty_mat.clone(), dummy_materialized(60, true));
    cache.get_mut(&k_dirty_mat).unwrap().last_access = 2;

    // Entry 4: pinned entry (must never be evicted)
    let k_pinned = dummy_key("PINNED");
    cache.insert(k_pinned.clone(), dummy_materialized(60, false));

    // Phase 1: Tight budget just below total so Tier 1 evicts ONLY `lazy_prev`
    let total_initial = cache.total_bytes();
    cache.max_bytes = total_initial - 10;
    cache.target_bytes = total_initial - 100;

    let stats1 = cache.evict_to_budget(Some(&k_pinned), |_| 2, |_, _| Ok(true));
    assert_eq!(stats1.evicted_prev, 1, "Tier 1 must evict lazy_prev first");
    assert!(cache.get(&k_prev).unwrap().lazy_prev.is_none());
    assert_eq!(stats1.demoted_materialized, 0);
    assert_eq!(stats1.evicted_groups, 0);

    // Phase 2: Budget enough to keep hot group 1 + dirty + pinned, forcing Tier 2 cold group & clean Materialized eviction
    let keep_bytes = cache.get(&k_dirty_mat).unwrap().cached_bytes
      + cache.get(&k_pinned).unwrap().cached_bytes
      + cache.get(&k_prev).unwrap().cached_bytes; // keeps ~1 entry worth of room
    let prev_grp0_bytes = dummy_lazy_chunk(40).approx_bytes();
    cache.max_bytes = keep_bytes - prev_grp0_bytes;
    cache.target_bytes = cache.max_bytes.saturating_sub(50);

    let stats2 = cache.evict_to_budget(Some(&k_pinned), |_| 2, |_, _| Ok(true));
    assert!(stats2.evicted_groups >= 1, "Tier 2 must evict cold group 0 first");
    assert_eq!(stats2.demoted_materialized, 1, "clean Materialized must be demoted");
    assert!(matches!(
      cache.get(&k_clean_mat).unwrap().last,
      LastChunk::Lazy { .. }
    ));
    assert!(
      cache.get(&k_dirty_mat).unwrap().dirty,
      "dirty must not be evicted before clean tiers"
    );
    assert!(matches!(
      cache.get(&k_pinned).unwrap().last,
      LastChunk::Materialized(_)
    ));

    // Phase 3: Tighten budget to trigger Tier 3 (empty clean shells) and Tier 4 (dirty flush + demote)
    cache.max_bytes = 500;
    cache.target_bytes = 425;
    let mut flushed = Vec::new();
    let stats3 = cache.evict_to_budget(
      Some(&k_pinned),
      |_| 2,
      |k, _| {
        flushed.push(k.obj.clone());
        Ok(true)
      },
    );
    assert!(stats3.evicted_entries >= 1);
    assert_eq!(stats3.flushed_dirty, 1);
    assert_eq!(flushed, vec!["DIRTY_MAT"]);
    assert!(!cache.get(&k_dirty_mat).unwrap().dirty);
    assert!(matches!(
      cache.get(&k_dirty_mat).unwrap().last,
      LastChunk::Lazy { .. }
    ));
    assert!(matches!(
      cache.get(&k_pinned).unwrap().last,
      LastChunk::Materialized(_)
    ));
  }
}
