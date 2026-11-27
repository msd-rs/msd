// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

//! Shared immutable table schema with precomputed column and group mappings.

use msd_request::{AggStateId, Key};
use msd_table::{DataType, Series, Table, Variant, parse_unit};
use rustc_hash::FxHashMap;
use smol_str::SmolStr;

use crate::worker::Chan;
use crate::worker::agg_state::AggState;

pub const DEFAULT_CHUNK_SIZE: usize = 200;
pub const AUTO_GROUP_COL_THRESHOLD: usize = 128;
pub const DEFAULT_AUTO_GROUP_SIZE: u32 = 64;

/// Case-insensitive lookup in `table.metadata()`.
pub fn get_table_meta_ci<'a>(table: &'a Table, key: &str) -> Option<&'a Variant> {
  if let Some(v) = table.get_table_meta(key) {
    return Some(v);
  }
  table
    .metadata()
    .and_then(|meta| meta.iter().find(|(k, _)| k.eq_ignore_ascii_case(key)).map(|(_, v)| v))
}

#[derive(Debug)]
pub struct TableSchema {
  pub table: Table,
  pub col_name_to_idx: FxHashMap<SmolStr, usize>,
  pub col_types: Vec<DataType>,
  pub pk_col: usize,
  pub chunk_size: usize,
  pub group_size: usize,
  pub group_count: usize,
  /// Global column index -> (group_id, local_idx_within_group)
  pub col_loc: Vec<(u16, u16)>,
  /// group_id -> global column indices in that group
  pub group_global_cols: Vec<Vec<usize>>,
  pub round_unit: (i64, u8),
  pub is_kv: bool,
  /// Sparse aggregation specs: (global col_idx, AggStateId), sorted ascending by col_idx
  pub agg_specs: Vec<(usize, AggStateId)>,
  pub chan_templates: Option<Vec<Chan>>,
}

impl TableSchema {
  pub fn from_table(table: Table) -> Self {
    let col_count = table.column_count();
    let pk_col = table.pk_column();
    let is_kv = table.is_kv();

    let chunk_size = get_table_meta_ci(&table, "chunkSize")
      .and_then(|v| v.cast(DataType::UInt32).and_then(|v| v.get_u32().copied()))
      .unwrap_or(DEFAULT_CHUNK_SIZE as u32)
      .max(1) as usize;

    let raw_group_size = get_table_meta_ci(&table, "groupSize")
      .and_then(|v| v.cast(DataType::UInt32).and_then(|v| v.get_u32().copied()))
      .unwrap_or(0) as usize;

    let round_unit = get_table_meta_ci(&table, "round")
      .and_then(|v| v.get_str())
      .and_then(|s| parse_unit(s).ok())
      .unwrap_or((1, b's'));

    let mut col_name_to_idx = FxHashMap::with_capacity_and_hasher(col_count, Default::default());
    let mut col_types = Vec::with_capacity(col_count);
    let mut agg_specs = Vec::new();

    for (idx, field) in table.columns().iter().enumerate() {
      col_name_to_idx.insert(SmolStr::from(field.name.to_ascii_lowercase()), idx);
      col_types.push(field.kind);
      if let Ok(agg) = AggState::try_from(field) {
        agg_specs.push((idx, agg.id()));
      }
    }

    let (group_size, group_count, col_loc, group_global_cols) =
      if raw_group_size > 0 && !is_kv && col_count > 1 {
        let group_count = 1 + (col_count - 1).div_ceil(raw_group_size);
        let mut col_loc = vec![(0u16, 0u16); col_count];
        let mut group_global_cols = vec![Vec::new(); group_count];

        col_loc[pk_col] = (0, 0);
        group_global_cols[0].push(pk_col);

        for col_idx in 0..col_count {
          if col_idx == pk_col {
            continue;
          }
          let data_ord = if col_idx < pk_col {
            col_idx
          } else {
            col_idx - 1
          };
          let group_id = 1 + (data_ord / raw_group_size);
          let local_idx = group_global_cols[group_id].len();
          col_loc[col_idx] = (group_id as u16, local_idx as u16);
          group_global_cols[group_id].push(col_idx);
        }

        (raw_group_size, group_count, col_loc, group_global_cols)
      } else {
        let col_loc = (0..col_count).map(|i| (0u16, i as u16)).collect();
        let group_global_cols = vec![(0..col_count).collect()];
        (0, 1, col_loc, group_global_cols)
      };

    let chan_templates = Chan::parse_from_table(&table);

    Self {
      table,
      col_name_to_idx,
      col_types,
      pk_col,
      chunk_size,
      group_size,
      group_count,
      col_loc,
      group_global_cols,
      round_unit,
      is_kv,
      agg_specs,
      chan_templates,
    }
  }

  #[inline]
  pub fn is_grouped(&self) -> bool {
    self.group_size > 0 && self.group_count > 1
  }

  #[inline]
  pub fn column_count(&self) -> usize {
    self.col_types.len()
  }

  #[inline]
  pub fn column_index(&self, name: &str) -> Option<usize> {
    if name.bytes().all(|b| !b.is_ascii_uppercase()) {
      self.col_name_to_idx.get(name).copied()
    } else {
      let lower: SmolStr = name.to_ascii_lowercase().into();
      self.col_name_to_idx.get(&lower).copied()
    }
  }

  #[inline]
  pub fn data_key(&self, obj: &str, group_id: u16, seq: u32) -> Key {
    if self.is_grouped() {
      Key::new_data_group(obj, group_id, seq)
    } else {
      Key::new_data(obj, seq)
    }
  }

  pub fn new_empty_series(&self) -> Vec<Series> {
    self.col_types.iter().map(|&dt| Series::new(dt, 0)).collect()
  }

  pub fn build_agg_states(&self) -> Vec<(usize, AggState)> {
    self
      .agg_specs
      .iter()
      .map(|(idx, id)| (*idx, AggState::from(id.clone())))
      .collect()
  }

  pub fn clone_chans(&self) -> Option<Vec<Chan>> {
    self.chan_templates.clone()
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use msd_table::{Field, v};

  #[test]
  fn test_table_schema_grouping_pk_zero_and_nonzero() {
    // 5 columns, pk_col = 0, groupSize = 2 -> group 0: [0], group 1: [1, 2], group 2: [3, 4]
    let fields: Vec<Field> = (0..5)
      .map(|i| {
        if i == 0 {
          Field::new("ts", DataType::DateTime, 0)
        } else {
          Field::new(format!("f{}", i), DataType::Float64, 0)
        }
      })
      .collect();
    let tbl = Table::from_columns(fields).replace_metadata([("groupSize", v!(2u32))]);
    let s = TableSchema::from_table(tbl);
    assert!(s.is_grouped());
    assert_eq!(s.group_count, 3);
    assert_eq!(s.group_global_cols, vec![vec![0], vec![1, 2], vec![3, 4]]);
    assert_eq!(s.col_loc, vec![(0, 0), (1, 0), (1, 1), (2, 0), (2, 1)]);

    // 5 columns, pk_col = 2, groupSize = 2 -> group 0: [2], group 1: [0, 1], group 2: [3, 4]
    let fields2: Vec<Field> = (0..5)
      .map(|i| {
        let mut f = if i == 2 {
          Field::new("ts", DataType::DateTime, 0)
        } else {
          Field::new(format!("f{}", i), DataType::Float64, 0)
        };
        if i == 2 {
          f.add_metadata("primary_key".to_string(), v!(true));
        }
        f
      })
      .collect();
    let tbl2 = Table::from_columns(fields2).replace_metadata([("groupSize", v!(2u32))]);
    let s2 = TableSchema::from_table(tbl2);
    assert_eq!(s2.pk_col, 2);
    assert_eq!(s2.group_count, 3);
    assert_eq!(s2.group_global_cols, vec![vec![2], vec![0, 1], vec![3, 4]]);
    assert_eq!(s2.col_loc, vec![(1, 0), (1, 1), (0, 0), (2, 0), (2, 1)]);

    // Case-insensitive lookup
    assert_eq!(s2.column_index("TS"), Some(2));
    assert_eq!(s2.column_index("f3"), Some(3));
    assert_eq!(s2.column_index("F4"), Some(4));
  }
}
