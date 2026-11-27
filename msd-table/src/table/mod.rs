// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

mod chunk;
mod datatype;
mod field;
mod rows_table;
mod series;
mod table;
mod table_ref;

pub use chunk::{
  CHUNK_V2_MAGIC, LazyChunk, decode_all_series, decode_chunk_v2_header, decode_projected_series,
  decode_projected_series_with_types, encode_chunk_v2, encode_series_chunk_v2, is_chunk_v2,
};
pub use datatype::DataType;
pub use field::Field;
pub use rows_table::RowsTable;
pub use series::{Series, SeriesMutSlice};
pub(crate) use table::{PosSliceReader, SkipVariant, skip_field_header, skip_series};
pub use table::{
  FillMethod, JoinIndex, JoinPlan, Table, compute_join_plan, compute_joined_indices,
  extend_series_with_fill, fill_series_slice_missing, joined_index, joined_index_into,
  write_series_slice_with_fill,
};
pub use table_ref::{FieldRef, SeriesRef, TableRef};
