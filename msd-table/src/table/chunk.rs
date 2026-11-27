// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

//! Chunk V2 binary serialization and unified V1/V2 lazy/projected decoding.
//!
//! Chunk V2 binary layout (little-endian):
//! - `[0..4]`   `magic`: `[0x4d, 0x7c, 0x00, 0x02]`
//! - `[4..6]`   `flags`: `u16` (reserved, 0)
//! - `[6..8]`   `col_count`: `u16`
//! - `[8..12]`  `row_count`: `u32`
//! - `[12..12 + 4 * (col_count + 1)]` `col_offsets`: `u32` absolute offsets into buffer
//! - `payload`: contiguous `Series` encoded with `bincode_next::config::standard()`

use crate::table::{PosSliceReader, skip_field_header, skip_series};
use crate::{DataType, Series, Table, TableError};

pub const CHUNK_V2_MAGIC: [u8; 4] = [0x4d, 0x7c, 0x00, 0x02];
const CHUNK_V2_HEADER_LEN: usize = 12;

#[inline]
pub fn is_chunk_v2(raw: &[u8]) -> bool {
  raw.len() >= CHUNK_V2_HEADER_LEN && raw[..4] == CHUNK_V2_MAGIC
}

#[inline]
fn read_u16_le(buf: &[u8], offset: usize) -> u16 {
  u16::from_le_bytes([buf[offset], buf[offset + 1]])
}

#[inline]
fn read_u32_le(buf: &[u8], offset: usize) -> u32 {
  u32::from_le_bytes([
    buf[offset],
    buf[offset + 1],
    buf[offset + 2],
    buf[offset + 3],
  ])
}

/// Encode an iterator of `&Series` into Chunk V2 binary format.
pub fn encode_chunk_v2<'a>(
  cols: impl ExactSizeIterator<Item = &'a Series>,
  row_count: usize,
) -> Result<Vec<u8>, TableError> {
  use bincode_next::Encode;

  let col_count = cols.len();
  if col_count > u16::MAX as usize {
    return Err(TableError::DecodeError(format!(
      "chunk column count {} exceeds u16::MAX",
      col_count
    )));
  }
  if row_count > u32::MAX as usize {
    return Err(TableError::DecodeError(format!(
      "chunk row count {} exceeds u32::MAX",
      row_count
    )));
  }

  let table_bytes = 4 * (col_count + 1);
  let header_total = CHUNK_V2_HEADER_LEN + table_bytes;
  let mut buf = Vec::with_capacity(header_total + col_count * (row_count.max(1) * 8 + 8));

  buf.extend_from_slice(&CHUNK_V2_MAGIC);
  buf.extend_from_slice(&0u16.to_le_bytes()); // flags
  buf.extend_from_slice(&(col_count as u16).to_le_bytes());
  buf.extend_from_slice(&(row_count as u32).to_le_bytes());
  buf.resize(header_total, 0);

  let cfg = bincode_next::config::standard();
  for (i, series) in cols.enumerate() {
    let start = u32::try_from(buf.len()).map_err(|_| {
      TableError::DecodeError("chunk v2 buffer exceeds u32 offset limit".to_string())
    })?;
    let off_pos = CHUNK_V2_HEADER_LEN + 4 * i;
    buf[off_pos..off_pos + 4].copy_from_slice(&start.to_le_bytes());

    let mut enc = bincode_next::enc::EncoderImpl::new(&mut buf, cfg);
    series
      .encode(&mut enc)
      .map_err(|e| TableError::DecodeError(e.to_string()))?;
  }

  let end = u32::try_from(buf.len()).map_err(|_| {
    TableError::DecodeError("chunk v2 buffer exceeds u32 offset limit".to_string())
  })?;
  let end_pos = CHUNK_V2_HEADER_LEN + 4 * col_count;
  buf[end_pos..end_pos + 4].copy_from_slice(&end.to_le_bytes());

  Ok(buf)
}

/// Encode a slice of `Series` into Chunk V2 binary format.
pub fn encode_series_chunk_v2(cols: &[Series]) -> Result<Vec<u8>, TableError> {
  let row_count = cols.first().map_or(0, |s| s.len());
  encode_chunk_v2(cols.iter(), row_count)
}

/// Read `(col_count, row_count)` from a Chunk V2 buffer in O(1).
pub fn decode_chunk_v2_header(raw: &[u8]) -> Result<(usize, usize), TableError> {
  if !is_chunk_v2(raw) {
    return Err(TableError::DecodeError("invalid chunk v2 magic".to_string()));
  }
  let col_count = read_u16_le(raw, 6) as usize;
  let row_count = read_u32_le(raw, 8) as usize;
  let min_len = CHUNK_V2_HEADER_LEN + 4 * (col_count + 1);
  if raw.len() < min_len {
    return Err(TableError::DecodeError(format!(
      "chunk v2 header truncated: need {} bytes, got {}",
      min_len,
      raw.len()
    )));
  }
  Ok((col_count, row_count))
}

#[inline]
fn decode_v2_col_slice(raw: &[u8], col_idx: usize) -> Result<Series, TableError> {
  let off_pos = CHUNK_V2_HEADER_LEN + 4 * col_idx;
  let start = read_u32_le(raw, off_pos) as usize;
  let end = read_u32_le(raw, off_pos + 4) as usize;
  if start > end || end > raw.len() {
    return Err(TableError::DecodeError(format!(
      "chunk v2 invalid column {} offset range {}..{} (len {})",
      col_idx,
      start,
      end,
      raw.len()
    )));
  }
  let (series, _): (Series, usize) =
    bincode_next::decode_from_slice(&raw[start..end], bincode_next::config::standard())
      .map_err(|e| TableError::DecodeError(e.to_string()))?;
  Ok(series)
}

/// Decode all columns from either Chunk V2 or legacy V1 `Table` bytes.
pub fn decode_all_series(raw: &[u8]) -> Result<(usize, Vec<Series>), TableError> {
  if is_chunk_v2(raw) {
    let (col_count, row_count) = decode_chunk_v2_header(raw)?;
    let mut cols = Vec::with_capacity(col_count);
    for col_idx in 0..col_count {
      cols.push(decode_v2_col_slice(raw, col_idx)?);
    }
    return Ok((row_count, cols));
  }

  let (table, _): (Table, usize) =
    bincode_next::decode_from_slice(raw, bincode_next::config::standard())
      .map_err(|e| TableError::DecodeError(e.to_string()))?;
  let row_count = table.row_count();
  let cols = table
    .into_columns()
    .into_iter()
    .map(|f| f.data)
    .collect();
  Ok((row_count, cols))
}

/// Decode only the requested column `Series` (at `col_indices`) from Chunk V2 or legacy V1 bytes.
pub fn decode_projected_series(
  raw: &[u8],
  col_indices: &[usize],
) -> Result<(usize, Vec<Series>), TableError> {
  decode_projected_series_inner(raw, col_indices, None)
}

/// Decode only the requested columns; if any `col_idx >= col_count` (forward-compatible for
/// schema evolution), fills `row_count` empty values using `col_types[pos]`.
pub fn decode_projected_series_with_types(
  raw: &[u8],
  col_indices: &[usize],
  col_types: &[DataType],
) -> Result<(usize, Vec<Series>), TableError> {
  if col_types.len() != col_indices.len() {
    return Err(TableError::ColumnCountMismatch(
      col_indices.len(),
      col_types.len(),
    ));
  }
  decode_projected_series_inner(raw, col_indices, Some(col_types))
}

fn decode_projected_series_inner(
  raw: &[u8],
  col_indices: &[usize],
  col_types: Option<&[DataType]>,
) -> Result<(usize, Vec<Series>), TableError> {
  if is_chunk_v2(raw) {
    let (col_count, row_count) = decode_chunk_v2_header(raw)?;
    let mut out = Vec::with_capacity(col_indices.len());
    for (pos, &col_idx) in col_indices.iter().enumerate() {
      if col_idx >= col_count {
        if let Some(types) = col_types {
          out.push(Series::empty_rows(types[pos], row_count));
        } else {
          return Err(TableError::ColumnIndexOutOfBounds(col_idx, col_count));
        }
      } else {
        out.push(decode_v2_col_slice(raw, col_idx)?);
      }
    }
    return Ok((row_count, out));
  }

  // Legacy V1 `Table` bincode decoding
  use bincode_next::Decode;
  use bincode_next::de::Decoder;

  let reader = PosSliceReader::new(raw);
  let mut decoder =
    bincode_next::de::DecoderImpl::new(reader, bincode_next::config::standard(), ());

  decoder
    .decode_struct_header(4)
    .map_err(|e| TableError::DecodeError(e.to_string()))?;
  let _version = u32::decode(&mut decoder).map_err(|e| TableError::DecodeError(e.to_string()))?;
  let col_count = decoder
    .decode_slice_len()
    .map_err(|e| TableError::DecodeError(e.to_string()))?;

  if col_indices.is_empty() {
    let mut rows = 0usize;
    if col_count > 0 {
      skip_field_header(&mut decoder).map_err(|e| TableError::DecodeError(e.to_string()))?;
      rows = skip_series(&mut decoder).map_err(|e| TableError::DecodeError(e.to_string()))?;
    }
    return Ok((rows, Vec::new()));
  }

  // Sort requested (col_idx, output_pos) pairs to eliminate O(C * P) lookup.
  let mut sorted_req: Vec<(usize, usize)> = col_indices
    .iter()
    .enumerate()
    .map(|(pos, &col_idx)| (col_idx, pos))
    .collect();
  sorted_req.sort_unstable_by_key(|&(col_idx, _)| col_idx);

  let max_col = sorted_req
    .iter()
    .rev()
    .find(|&&(c, _)| c < col_count)
    .map(|&(c, _)| c);

  let mut decoded_cols: Vec<Option<Series>> = vec![None; col_indices.len()];
  let mut rows = 0usize;
  let mut req_cursor = 0usize;

  for col_idx in 0..col_count {
    while req_cursor < sorted_req.len() && sorted_req[req_cursor].0 < col_idx {
      req_cursor += 1;
    }

    skip_field_header(&mut decoder).map_err(|e| TableError::DecodeError(e.to_string()))?;

    if req_cursor < sorted_req.len() && sorted_req[req_cursor].0 == col_idx {
      let s = Series::decode(&mut decoder).map_err(|e| TableError::DecodeError(e.to_string()))?;
      if col_idx == 0 {
        rows = s.len();
      }
      let first_pos = sorted_req[req_cursor].1;
      req_cursor += 1;
      while req_cursor < sorted_req.len() && sorted_req[req_cursor].0 == col_idx {
        decoded_cols[sorted_req[req_cursor].1] = Some(s.clone());
        req_cursor += 1;
      }
      decoded_cols[first_pos] = Some(s);
    } else {
      let r = skip_series(&mut decoder).map_err(|e| TableError::DecodeError(e.to_string()))?;
      if col_idx == 0 {
        rows = r;
      }
    }

    if max_col.map_or(true, |m| col_idx >= m) {
      break;
    }
  }

  let mut out = Vec::with_capacity(col_indices.len());
  for (i, opt) in decoded_cols.into_iter().enumerate() {
    match opt {
      Some(s) => out.push(s),
      None => {
        if let Some(types) = col_types {
          out.push(Series::empty_rows(types[i], rows));
        } else {
          return Err(TableError::ColumnIndexOutOfBounds(
            col_indices[i],
            col_count,
          ));
        }
      }
    }
  }
  Ok((rows, out))
}

/// Lazily decodes individual column `Series` from either Chunk V2 or legacy V1 `Table` bytes.
#[derive(Debug, Clone)]
pub struct LazyChunk {
  raw: Box<[u8]>,
  is_v2: bool,
  col_count: usize,
  row_count: usize,
  scanned: bool,
  series_offsets: Vec<u32>,
  cols: Vec<Option<Series>>,
}

impl LazyChunk {
  pub fn new(raw: Box<[u8]>) -> Self {
    if is_chunk_v2(&raw) {
      if let Ok((col_count, row_count)) = decode_chunk_v2_header(&raw) {
        return Self {
          raw,
          is_v2: true,
          col_count,
          row_count,
          scanned: true,
          series_offsets: Vec::new(),
          cols: Vec::new(),
        };
      }
    }
    Self {
      raw,
      is_v2: false,
      col_count: 0,
      row_count: 0,
      scanned: false,
      series_offsets: Vec::new(),
      cols: Vec::new(),
    }
  }

  pub fn raw_bytes(&self) -> &[u8] {
    &self.raw
  }

  pub fn is_v2(&self) -> bool {
    self.is_v2
  }

  fn ensure_scanned(&mut self) -> Result<(), TableError> {
    if self.scanned {
      return Ok(());
    }
    if is_chunk_v2(&self.raw) {
      let (col_count, row_count) = decode_chunk_v2_header(&self.raw)?;
      self.is_v2 = true;
      self.col_count = col_count;
      self.row_count = row_count;
      self.scanned = true;
      return Ok(());
    }

    use bincode_next::Decode;
    use bincode_next::de::Decoder;
    let total_len = self.raw.len();
    let reader = PosSliceReader::new(&self.raw);
    let mut decoder =
      bincode_next::de::DecoderImpl::new(reader, bincode_next::config::standard(), ());

    decoder
      .decode_struct_header(4)
      .map_err(|e| TableError::DecodeError(e.to_string()))?;
    let _version = u32::decode(&mut decoder).map_err(|e| TableError::DecodeError(e.to_string()))?;
    let col_count = decoder
      .decode_slice_len()
      .map_err(|e| TableError::DecodeError(e.to_string()))?;

    self.series_offsets = Vec::with_capacity(col_count);
    self.col_count = col_count;
    let mut rows = 0usize;

    for col_idx in 0..col_count {
      skip_field_header(&mut decoder).map_err(|e| TableError::DecodeError(e.to_string()))?;
      let series_offset = total_len - decoder.reader().slice.len();
      self.series_offsets.push(series_offset as u32);
      let r = skip_series(&mut decoder).map_err(|e| TableError::DecodeError(e.to_string()))?;
      if col_idx == 0 {
        rows = r;
      }
    }

    self.row_count = rows;
    self.scanned = true;
    Ok(())
  }

  pub fn row_count(&mut self) -> Result<usize, TableError> {
    self.ensure_scanned()?;
    Ok(self.row_count)
  }

  pub fn col_count(&mut self) -> Result<usize, TableError> {
    self.ensure_scanned()?;
    Ok(self.col_count)
  }

  pub fn peek_col(&self, col_idx: usize) -> Option<&Series> {
    self.cols.get(col_idx).and_then(|c| c.as_ref())
  }

  /// Approximate memory footprint (raw buffer + decoded columns + index metadata) in bytes.
  pub fn approx_bytes(&self) -> usize {
    let decoded: usize = self.cols.iter().flatten().map(Series::approx_bytes).sum();
    self.raw.len()
      + self.series_offsets.capacity() * std::mem::size_of::<u32>()
      + self.cols.capacity() * std::mem::size_of::<Option<Series>>()
      + decoded
  }

  pub fn get_col(&mut self, col_idx: usize) -> Result<&Series, TableError> {
    self.ensure_scanned()?;
    if col_idx >= self.col_count {
      return Err(TableError::ColumnIndexOutOfBounds(col_idx, self.col_count));
    }
    if self.cols.is_empty() {
      self.cols.resize(self.col_count, None);
    }
    if self.cols[col_idx].is_none() {
      let series = if self.is_v2 {
        decode_v2_col_slice(&self.raw, col_idx)?
      } else {
        let offset = self.series_offsets[col_idx] as usize;
        let (series, _): (Series, usize) =
          bincode_next::decode_from_slice(&self.raw[offset..], bincode_next::config::standard())
            .map_err(|e| TableError::DecodeError(e.to_string()))?;
        series
      };
      self.cols[col_idx] = Some(series);
    }
    Ok(self.cols[col_idx].as_ref().unwrap())
  }

  /// Consume this `LazyChunk` and return all column `Series`, reusing any already-decoded columns.
  pub fn into_all_series(mut self) -> Result<Vec<Series>, TableError> {
    self.ensure_scanned()?;
    let col_count = self.col_count;
    let mut out = Vec::with_capacity(col_count);
    let mut existing = std::mem::take(&mut self.cols);
    for col_idx in 0..col_count {
      if let Some(slot) = existing.get_mut(col_idx)
        && let Some(series) = slot.take()
      {
        out.push(series);
        continue;
      }
      let series = if self.is_v2 {
        decode_v2_col_slice(&self.raw, col_idx)?
      } else {
        let offset = self.series_offsets[col_idx] as usize;
        let (series, _): (Series, usize) =
          bincode_next::decode_from_slice(&self.raw[offset..], bincode_next::config::standard())
            .map_err(|e| TableError::DecodeError(e.to_string()))?;
        series
      };
      out.push(series);
    }
    Ok(out)
  }

  pub fn decode_full_table(&self) -> Result<Table, TableError> {
    if self.is_v2 {
      return Err(TableError::DecodeError(
        "decode_full_table is only supported for V1 chunks; use into_all_series for V2"
          .to_string(),
      ));
    }
    let (table, _): (Table, usize) =
      bincode_next::decode_from_slice(&self.raw, bincode_next::config::standard())
        .map_err(|e| TableError::DecodeError(e.to_string()))?;
    Ok(table)
  }
}

#[cfg(test)]
mod tests {
  use super::*;
  use crate::{D64, Field, Variant};

  fn sample_all_types_series() -> Vec<Series> {
    vec![
      Series::DateTime(vec![1_000_000, 2_000_000, 3_000_000]),
      Series::Int64(vec![-10, 0, 10]),
      Series::Float64(vec![1.5, 2.5, f64::NAN]),
      Series::Decimal64(vec![
        D64::from_f64(10.25, 2),
        D64::from_f64(20.50, 2),
        D64::from_f64(30.75, 2),
      ]),
      Series::String(vec!["a".into(), "bb".into(), "ccc".into()]),
      Series::Bool(vec![true, false, true]),
      Series::Int32(vec![-1, 2, -3]),
      Series::UInt32(vec![1, 2, 3]),
      Series::UInt64(vec![100, 200, 300]),
      Series::Float32(vec![0.5, 1.5, 2.5]),
      Series::Bytes(vec![vec![1, 2], vec![], vec![3, 4, 5]]),
      Series::Null,
    ]
  }

  #[test]
  fn test_chunk_v2_roundtrip_all_types() {
    let cols = sample_all_types_series();
    let encoded = encode_chunk_v2(cols.iter(), 3).unwrap();
    assert!(is_chunk_v2(&encoded));
    let (c, r) = decode_chunk_v2_header(&encoded).unwrap();
    assert_eq!(c, cols.len());
    assert_eq!(r, 3);

    let (rows, decoded) = decode_all_series(&encoded).unwrap();
    assert_eq!(rows, 3);
    assert_eq!(decoded.len(), cols.len());
    for (i, (a, b)) in decoded.iter().zip(cols.iter()).enumerate() {
      if let (Series::Float64(da), Series::Float64(db)) = (a, b) {
        assert_eq!(da[0], db[0], "col {}", i);
        assert_eq!(da[1], db[1], "col {}", i);
        assert!(da[2].is_nan() && db[2].is_nan(), "col {}", i);
      } else {
        assert_eq!(a, b, "col {}", i);
      }
    }
  }

  #[test]
  fn test_chunk_v2_empty() {
    let cols: Vec<Series> = vec![Series::DateTime(vec![]), Series::Float64(vec![])];
    let encoded = encode_series_chunk_v2(&cols).unwrap();
    let (rows, decoded) = decode_all_series(&encoded).unwrap();
    assert_eq!(rows, 0);
    assert_eq!(decoded, cols);

    let mut lazy = LazyChunk::new(encoded.into_boxed_slice());
    assert!(lazy.is_v2());
    assert_eq!(lazy.row_count().unwrap(), 0);
    assert_eq!(lazy.col_count().unwrap(), 2);
    assert_eq!(lazy.get_col(0).unwrap(), &cols[0]);
  }

  #[test]
  fn test_v1_vs_v2_equivalence_and_into_all_series() {
    let mut f0 = Field::new_with_data("ts", DataType::DateTime, Series::DateTime(vec![1000, 2000]));
    f0.add_metadata("primary_key".to_string(), Variant::Bool(true));
    let f1 = Field::new_with_data("a", DataType::Int64, Series::Int64(vec![10, 20]));
    let f2 = Field::new_with_data("b", DataType::String, Series::String(vec!["x".into(), "y".into()]));
    let f3 = Field::new_with_data(
      "c",
      DataType::Decimal64,
      Series::Decimal64(vec![D64::from_f64(1.25, 2), D64::from_f64(2.5, 2)]),
    );
    let table = Table::from_columns(vec![f0, f1, f2, f3]);

    let v1_bytes = bincode_next::encode_to_vec(&table, bincode_next::config::standard()).unwrap();
    assert!(!is_chunk_v2(&v1_bytes));
    let series_vec: Vec<Series> = table.columns().iter().map(|c| c.data.clone()).collect();
    let v2_bytes = encode_series_chunk_v2(&series_vec).unwrap();
    assert!(is_chunk_v2(&v2_bytes));

    // Projected decode equivalence (including out-of-order and duplicate indices)
    let (r1, p1) = decode_projected_series(&v1_bytes, &[3, 0, 2, 0]).unwrap();
    let (r2, p2) = decode_projected_series(&v2_bytes, &[3, 0, 2, 0]).unwrap();
    assert_eq!(r1, 2);
    assert_eq!(r2, 2);
    assert_eq!(p1, p2);

    // LazyChunk get_col + into_all_series
    let mut lazy1 = LazyChunk::new(v1_bytes.into_boxed_slice());
    assert!(!lazy1.is_v2());
    assert_eq!(lazy1.get_col(2).unwrap(), &series_vec[2]);
    assert_eq!(lazy1.into_all_series().unwrap(), series_vec);

    let mut lazy2 = LazyChunk::new(v2_bytes.clone().into_boxed_slice());
    assert!(lazy2.is_v2());
    assert_eq!(lazy2.get_col(3).unwrap(), &series_vec[3]);
    assert_eq!(lazy2.into_all_series().unwrap(), series_vec);

    // Forward-compatible schema evolution fill
    let (r3, p3) = decode_projected_series_with_types(
      &v2_bytes,
      &[0, 10],
      &[DataType::DateTime, DataType::Float64],
    )
    .unwrap();
    assert_eq!(r3, 2);
    assert_eq!(p3[0], series_vec[0]);
    let f64s = p3[1].get_float64().unwrap();
    assert_eq!(f64s.len(), 2);
    assert!(f64s[0].is_nan() && f64s[1].is_nan());
  }

  #[test]
  fn test_chunk_v2_2000_cols_projection() {
    let mut cols = Vec::with_capacity(2000);
    cols.push(Series::DateTime((0..50).map(|i| i * 1_000_000).collect()));
    for c in 1..2000 {
      cols.push(Series::Float64((0..50).map(|r| (c * 100 + r) as f64).collect()));
    }
    let encoded = encode_series_chunk_v2(&cols).unwrap();
    let (rows, proj) = decode_projected_series(&encoded, &[0, 500, 1500, 1999]).unwrap();
    assert_eq!(rows, 50);
    assert_eq!(proj[0], cols[0]);
    assert_eq!(proj[1], cols[500]);
    assert_eq!(proj[2], cols[1500]);
    assert_eq!(proj[3], cols[1999]);
  }

  #[test]
  fn test_approx_bytes() {
    let s_f64 = Series::Float64(vec![1.0, 2.0, 3.0]);
    assert!(s_f64.approx_bytes() >= 24);
    let s_str = Series::String(vec!["hello".to_string(), "world!".to_string()]);
    assert!(s_str.approx_bytes() >= 2 * std::mem::size_of::<String>() + 11);

    let cols = vec![
      Series::DateTime(vec![1_000_000; 10]),
      Series::Float64(vec![1.0; 10]),
    ];
    let raw = encode_series_chunk_v2(&cols).unwrap();
    let raw_len = raw.len();
    let mut lazy = LazyChunk::new(raw.into_boxed_slice());
    let before = lazy.approx_bytes();
    assert_eq!(before, raw_len);

    let _ = lazy.get_col(1).unwrap();
    let after = lazy.approx_bytes();
    assert!(after > before + 80);
  }
}
