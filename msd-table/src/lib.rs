// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

#[macro_use]
mod macros;

mod d64;
mod date;
mod errors;
mod serde;
mod table;
mod table_frame;
mod table_frame_v2;
mod updater;
mod variant;

//pub use csv::*;
pub use d64::{D64, D64_INF, D64_NAN};
pub use date::*;
pub use errors::TableError;
pub use serde::csv::*;
pub use serde::opt;
pub use table::{
  CHUNK_V2_MAGIC, DataType, Field, FieldRef, FillMethod, JoinIndex, JoinPlan, LazyChunk, RowsTable,
  Series, SeriesMutSlice, SeriesRef, Table, TableRef, compute_join_plan, compute_joined_indices,
  decode_all_series, decode_chunk_v2_header, decode_projected_series,
  decode_projected_series_with_types, encode_chunk_v2, encode_series_chunk_v2,
  extend_series_with_fill, fill_series_slice_missing, is_chunk_v2, joined_index,
  joined_index_into, write_series_slice_with_fill,
};
pub use table_frame::*;
pub use table_frame_v2::*;
pub use updater::*;
pub use variant::{Variant, VariantMutRef, VariantRef};

pub use anyhow::{Result, anyhow, bail};
