// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

use std::{any::Any, cmp::Ordering, collections::HashMap};

use serde::{Deserialize, Serialize};
use smol_str::SmolStr;

use crate::opt::{
  d64_array_bincode_decode, d64_array_bincode_encode, datetime_array_bincode_decode,
  datetime_array_bincode_encode,
};
use crate::serde::{
  d64_array_deserialize, d64_array_serialize, datetime_array_deserialize, datetime_array_serialize,
};
use crate::{D64, D64_NAN, DataType, TableError, Variant, VariantMutRef, VariantRef};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(untagged)]
pub enum Series {
  Null, // 0
  #[serde(
    serialize_with = "datetime_array_serialize",
    deserialize_with = "datetime_array_deserialize"
  )]
  DateTime(Vec<i64>), // 1
  Int64(Vec<i64>), // 2
  Float64(Vec<f64>), // 3
  #[serde(
    serialize_with = "d64_array_serialize",
    deserialize_with = "d64_array_deserialize"
  )]
  Decimal64(Vec<D64>), // 4
  String(Vec<String>), // 5
  Bool(Vec<bool>), // 6
  Int32(Vec<i32>), // 7
  UInt32(Vec<u32>), // 8
  UInt64(Vec<u64>), // 9
  Float32(Vec<f32>), // 10
  Bytes(Vec<Vec<u8>>), // 11
        //Decimal128(Vec<D128>), // 12
}

impl Series {
  pub fn new(data_type: DataType, rows: usize) -> Self {
    match data_type {
      DataType::Null => Series::Null,
      DataType::String => Series::String(vec![String::new(); rows]),
      DataType::Bytes => Series::Bytes(vec![Vec::new(); rows]),
      DataType::Int32 => Series::Int32(vec![0; rows]),
      DataType::UInt32 => Series::UInt32(vec![0; rows]),
      DataType::Int64 => Series::Int64(vec![0; rows]),
      DataType::UInt64 => Series::UInt64(vec![0; rows]),
      DataType::Float32 => Series::Float32(vec![0.0; rows]),
      DataType::Float64 => Series::Float64(vec![0.0; rows]),
      DataType::Decimal64 => Series::Decimal64(vec![D64::default(); rows]),
      //DataType::Decimal128 => Series::Decimal128(vec![D128::default(); rows]),
      DataType::Bool => Series::Bool(vec![false; rows]),
      DataType::DateTime => Series::DateTime(vec![0; rows]),
    }
  }

  /// Create a series of `rows` empty/missing values (NaN for float/decimal types).
  pub fn empty_rows(data_type: DataType, rows: usize) -> Self {
    match data_type {
      DataType::Float32 => Series::Float32(vec![f32::NAN; rows]),
      DataType::Float64 => Series::Float64(vec![f64::NAN; rows]),
      DataType::Decimal64 => Series::Decimal64(vec![D64_NAN; rows]),
      other => Series::new(other, rows),
    }
  }

  pub fn with_capacity(data_type: DataType, cap: usize) -> Self {
    match data_type {
      DataType::Null => Series::Null,
      DataType::String => Series::String(Vec::with_capacity(cap)),
      DataType::Bytes => Series::Bytes(Vec::with_capacity(cap)),
      DataType::Int32 => Series::Int32(Vec::with_capacity(cap)),
      DataType::UInt32 => Series::UInt32(Vec::with_capacity(cap)),
      DataType::Int64 => Series::Int64(Vec::with_capacity(cap)),
      DataType::UInt64 => Series::UInt64(Vec::with_capacity(cap)),
      DataType::Float32 => Series::Float32(Vec::with_capacity(cap)),
      DataType::Float64 => Series::Float64(Vec::with_capacity(cap)),
      DataType::Decimal64 => Series::Decimal64(Vec::with_capacity(cap)),
      DataType::Bool => Series::Bool(Vec::with_capacity(cap)),
      DataType::DateTime => Series::DateTime(Vec::with_capacity(cap)),
    }
  }

  pub fn clear(&mut self) {
    match self {
      Series::Null => {}
      Series::String(v) => v.clear(),
      Series::Bytes(v) => v.clear(),
      Series::Int32(v) => v.clear(),
      Series::UInt32(v) => v.clear(),
      Series::Int64(v) => v.clear(),
      Series::UInt64(v) => v.clear(),
      Series::Float32(v) => v.clear(),
      Series::Float64(v) => v.clear(),
      Series::Decimal64(v) => v.clear(),
      Series::Bool(v) => v.clear(),
      Series::DateTime(v) => v.clear(),
    }
  }

  pub fn reserve(&mut self, additional: usize) {
    match self {
      Series::Null => {}
      Series::String(v) => v.reserve(additional),
      Series::Bytes(v) => v.reserve(additional),
      Series::Int32(v) => v.reserve(additional),
      Series::UInt32(v) => v.reserve(additional),
      Series::Int64(v) => v.reserve(additional),
      Series::UInt64(v) => v.reserve(additional),
      Series::Float32(v) => v.reserve(additional),
      Series::Float64(v) => v.reserve(additional),
      Series::Decimal64(v) => v.reserve(additional),
      Series::Bool(v) => v.reserve(additional),
      Series::DateTime(v) => v.reserve(additional),
    }
  }

  pub fn extend_range(
    &mut self,
    other: &Series,
    start: usize,
    end: usize,
    rev: bool,
  ) -> Result<(), TableError> {
    if start >= end {
      return Ok(());
    }
    match (self, other) {
      (Series::String(v), Series::String(o)) => {
        if rev {
          v.extend(o[start..end].iter().rev().cloned());
        } else {
          v.extend_from_slice(&o[start..end]);
        }
        Ok(())
      }
      (Series::Bytes(v), Series::Bytes(o)) => {
        if rev {
          v.extend(o[start..end].iter().rev().cloned());
        } else {
          v.extend_from_slice(&o[start..end]);
        }
        Ok(())
      }
      (Series::Int32(v), Series::Int32(o)) => {
        if rev {
          v.extend(o[start..end].iter().rev().copied());
        } else {
          v.extend_from_slice(&o[start..end]);
        }
        Ok(())
      }
      (Series::UInt32(v), Series::UInt32(o)) => {
        if rev {
          v.extend(o[start..end].iter().rev().copied());
        } else {
          v.extend_from_slice(&o[start..end]);
        }
        Ok(())
      }
      (Series::Int64(v), Series::Int64(o)) => {
        if rev {
          v.extend(o[start..end].iter().rev().copied());
        } else {
          v.extend_from_slice(&o[start..end]);
        }
        Ok(())
      }
      (Series::UInt64(v), Series::UInt64(o)) => {
        if rev {
          v.extend(o[start..end].iter().rev().copied());
        } else {
          v.extend_from_slice(&o[start..end]);
        }
        Ok(())
      }
      (Series::Float32(v), Series::Float32(o)) => {
        if rev {
          v.extend(o[start..end].iter().rev().copied());
        } else {
          v.extend_from_slice(&o[start..end]);
        }
        Ok(())
      }
      (Series::Float64(v), Series::Float64(o)) => {
        if rev {
          v.extend(o[start..end].iter().rev().copied());
        } else {
          v.extend_from_slice(&o[start..end]);
        }
        Ok(())
      }
      (Series::Decimal64(v), Series::Decimal64(o)) => {
        if rev {
          v.extend(o[start..end].iter().rev().copied());
        } else {
          v.extend_from_slice(&o[start..end]);
        }
        Ok(())
      }
      (Series::Bool(v), Series::Bool(o)) => {
        if rev {
          v.extend(o[start..end].iter().rev().copied());
        } else {
          v.extend_from_slice(&o[start..end]);
        }
        Ok(())
      }
      (Series::DateTime(v), Series::DateTime(o)) => {
        if rev {
          v.extend(o[start..end].iter().rev().copied());
        } else {
          v.extend_from_slice(&o[start..end]);
        }
        Ok(())
      }
      (a, b) => Err(TableError::TypeMismatch(a.data_type(), b.data_type())),
    }
  }

  pub fn extend_by_indices(&mut self, other: &Series, indices: &[usize]) -> Result<(), TableError> {
    if indices.is_empty() {
      return Ok(());
    }
    match (self, other) {
      (Series::String(v), Series::String(o)) => {
        v.reserve(indices.len());
        for &i in indices {
          v.push(o[i].clone());
        }
        Ok(())
      }
      (Series::Bytes(v), Series::Bytes(o)) => {
        v.reserve(indices.len());
        for &i in indices {
          v.push(o[i].clone());
        }
        Ok(())
      }
      (Series::Int32(v), Series::Int32(o)) => {
        v.reserve(indices.len());
        for &i in indices {
          v.push(o[i]);
        }
        Ok(())
      }
      (Series::UInt32(v), Series::UInt32(o)) => {
        v.reserve(indices.len());
        for &i in indices {
          v.push(o[i]);
        }
        Ok(())
      }
      (Series::Int64(v), Series::Int64(o)) => {
        v.reserve(indices.len());
        for &i in indices {
          v.push(o[i]);
        }
        Ok(())
      }
      (Series::UInt64(v), Series::UInt64(o)) => {
        v.reserve(indices.len());
        for &i in indices {
          v.push(o[i]);
        }
        Ok(())
      }
      (Series::Float32(v), Series::Float32(o)) => {
        v.reserve(indices.len());
        for &i in indices {
          v.push(o[i]);
        }
        Ok(())
      }
      (Series::Float64(v), Series::Float64(o)) => {
        v.reserve(indices.len());
        for &i in indices {
          v.push(o[i]);
        }
        Ok(())
      }
      (Series::Decimal64(v), Series::Decimal64(o)) => {
        v.reserve(indices.len());
        for &i in indices {
          v.push(o[i]);
        }
        Ok(())
      }
      (Series::Bool(v), Series::Bool(o)) => {
        v.reserve(indices.len());
        for &i in indices {
          v.push(o[i]);
        }
        Ok(())
      }
      (Series::DateTime(v), Series::DateTime(o)) => {
        v.reserve(indices.len());
        for &i in indices {
          v.push(o[i]);
        }
        Ok(())
      }
      (a, b) => Err(TableError::TypeMismatch(a.data_type(), b.data_type())),
    }
  }

  pub fn extend(&mut self, other: &Series, rev: bool) -> Result<(), TableError> {
    match (self, other) {
      (Series::String(v), Series::String(o)) => {
        if rev {
          v.extend(o.iter().rev().cloned());
        } else {
          v.extend_from_slice(o);
        }
        Ok(())
      }
      (Series::Bytes(v), Series::Bytes(o)) => {
        if rev {
          v.extend(o.iter().rev().cloned());
        } else {
          v.extend_from_slice(o);
        }
        Ok(())
      }
      (Series::Int32(v), Series::Int32(o)) => {
        if rev {
          v.extend(o.iter().rev().cloned());
        } else {
          v.extend_from_slice(o);
        }
        Ok(())
      }
      (Series::UInt32(v), Series::UInt32(o)) => {
        if rev {
          v.extend(o.iter().rev().cloned());
        } else {
          v.extend_from_slice(o);
        }
        Ok(())
      }
      (Series::Int64(v), Series::Int64(o)) => {
        if rev {
          v.extend(o.iter().rev().cloned());
        } else {
          v.extend_from_slice(o);
        }
        Ok(())
      }
      (Series::UInt64(v), Series::UInt64(o)) => {
        if rev {
          v.extend(o.iter().rev().cloned());
        } else {
          v.extend_from_slice(o);
        }
        Ok(())
      }
      (Series::Float32(v), Series::Float32(o)) => {
        if rev {
          v.extend(o.iter().rev().cloned());
        } else {
          v.extend_from_slice(o);
        }
        Ok(())
      }
      (Series::Float64(v), Series::Float64(o)) => {
        if rev {
          v.extend(o.iter().rev().cloned());
        } else {
          v.extend_from_slice(o);
        }
        Ok(())
      }
      (Series::Decimal64(v), Series::Decimal64(o)) => {
        if rev {
          v.extend(o.iter().rev().cloned());
        } else {
          v.extend_from_slice(o);
        }
        Ok(())
      }
      // (Series::Decimal128(v), Series::Decimal128(o)) => {
      //   if rev {
      //     v.extend(o.iter().rev().cloned());
      //   } else {
      //     v.extend_from_slice(o);
      //   }
      //   Ok(())
      // }
      (Series::Bool(v), Series::Bool(o)) => {
        if rev {
          v.extend(o.iter().rev().cloned());
        } else {
          v.extend_from_slice(o);
        }
        Ok(())
      }
      (Series::DateTime(v), Series::DateTime(o)) => {
        if rev {
          v.extend(o.iter().rev().cloned());
        } else {
          v.extend_from_slice(o);
        }
        Ok(())
      }
      (a, b) => Err(TableError::TypeMismatch(a.data_type(), b.data_type())),
    }
  }

  pub fn reverse(&mut self) {
    match self {
      Series::Null => {}
      Series::String(v) => v.reverse(),
      Series::Bytes(v) => v.reverse(),
      Series::Int32(v) => v.reverse(),
      Series::UInt32(v) => v.reverse(),
      Series::Int64(v) => v.reverse(),
      Series::UInt64(v) => v.reverse(),
      Series::Float32(v) => v.reverse(),
      Series::Float64(v) => v.reverse(),
      Series::Decimal64(v) => v.reverse(),
      //Series::Decimal128(v) => v.reverse(),
      Series::Bool(v) => v.reverse(),
      Series::DateTime(v) => v.reverse(),
    }
  }

  pub fn data_type(&self) -> DataType {
    match self {
      Series::Null => DataType::Null,
      Series::String(_) => DataType::String,
      Series::Bytes(_) => DataType::Bytes,
      Series::Int32(_) => DataType::Int32,
      Series::UInt32(_) => DataType::UInt32,
      Series::Int64(_) => DataType::Int64,
      Series::UInt64(_) => DataType::UInt64,
      Series::Float32(_) => DataType::Float32,
      Series::Float64(_) => DataType::Float64,
      Series::Decimal64(_) => DataType::Decimal64,
      //Series::Decimal128(_) => DataType::Decimal128,
      Series::Bool(_) => DataType::Bool,
      Series::DateTime(_) => DataType::DateTime,
    }
  }

  /// Return `true` if the series is already sorted in the requested direction.
  pub fn is_sorted(&self, descending: bool) -> bool {
    fn slice_sorted<T: PartialOrd>(s: &[T], descending: bool) -> bool {
      if s.len() <= 1 {
        return true;
      }
      if descending {
        s.windows(2).all(|w| w[0] >= w[1])
      } else {
        s.windows(2).all(|w| w[0] <= w[1])
      }
    }

    match self {
      Series::Null => true,
      Series::DateTime(v) => slice_sorted(v, descending),
      Series::Int64(v) => slice_sorted(v, descending),
      Series::Float64(v) => slice_sorted(v, descending),
      Series::Decimal64(v) => slice_sorted(v, descending),
      Series::String(v) => slice_sorted(v, descending),
      Series::Bool(v) => slice_sorted(v, descending),
      Series::Int32(v) => slice_sorted(v, descending),
      Series::UInt32(v) => slice_sorted(v, descending),
      Series::UInt64(v) => slice_sorted(v, descending),
      Series::Float32(v) => slice_sorted(v, descending),
      Series::Bytes(v) => slice_sorted(v, descending),
    }
  }

  /// Return `true` if all elements are non-NaN and strictly increasing (`a[i] < a[i + 1]`).
  pub fn is_strictly_increasing(&self) -> bool {
    fn slice_strictly_inc<T: PartialOrd>(s: &[T]) -> bool {
      let Some(first) = s.first() else {
        return true;
      };
      if first.partial_cmp(first).is_none() {
        return false;
      }
      s.windows(2)
        .all(|w| w[0].partial_cmp(&w[1]) == Some(Ordering::Less))
    }

    match self {
      Series::Null => false,
      Series::DateTime(v) => slice_strictly_inc(v),
      Series::Int64(v) => slice_strictly_inc(v),
      Series::Float64(v) => slice_strictly_inc(v),
      Series::Decimal64(v) => slice_strictly_inc(v),
      Series::String(v) => slice_strictly_inc(v),
      Series::Bool(v) => slice_strictly_inc(v),
      Series::Int32(v) => slice_strictly_inc(v),
      Series::UInt32(v) => slice_strictly_inc(v),
      Series::UInt64(v) => slice_strictly_inc(v),
      Series::Float32(v) => slice_strictly_inc(v),
      Series::Bytes(v) => slice_strictly_inc(v),
    }
  }

  /// Split this series into disjoint mutable slices of up to `chunk_len` elements each.
  pub fn chunks_mut(&mut self, chunk_len: usize, num_chunks: usize) -> Vec<SeriesMutSlice<'_>> {
    if chunk_len == 0 || matches!(self, Series::Null) {
      return std::iter::repeat_with(|| SeriesMutSlice::Null)
        .take(num_chunks)
        .collect();
    }
    match self {
      Series::Null => std::iter::repeat_with(|| SeriesMutSlice::Null)
        .take(num_chunks)
        .collect(),
      Series::DateTime(v) => v.chunks_mut(chunk_len).map(SeriesMutSlice::DateTime).collect(),
      Series::Int64(v) => v.chunks_mut(chunk_len).map(SeriesMutSlice::Int64).collect(),
      Series::Float64(v) => v.chunks_mut(chunk_len).map(SeriesMutSlice::Float64).collect(),
      Series::Decimal64(v) => v
        .chunks_mut(chunk_len)
        .map(SeriesMutSlice::Decimal64)
        .collect(),
      Series::String(v) => v.chunks_mut(chunk_len).map(SeriesMutSlice::String).collect(),
      Series::Bool(v) => v.chunks_mut(chunk_len).map(SeriesMutSlice::Bool).collect(),
      Series::Int32(v) => v.chunks_mut(chunk_len).map(SeriesMutSlice::Int32).collect(),
      Series::UInt32(v) => v.chunks_mut(chunk_len).map(SeriesMutSlice::UInt32).collect(),
      Series::UInt64(v) => v.chunks_mut(chunk_len).map(SeriesMutSlice::UInt64).collect(),
      Series::Float32(v) => v.chunks_mut(chunk_len).map(SeriesMutSlice::Float32).collect(),
      Series::Bytes(v) => v.chunks_mut(chunk_len).map(SeriesMutSlice::Bytes).collect(),
    }
  }

  getter!(Series, get_string, String, Vec<String>);
  getter!(Series, get_bytes, Bytes, Vec<Vec<u8>>);
  getter!(Series, get_int32, Int32, Vec<i32>);
  getter!(Series, get_uint32, UInt32, Vec<u32>);
  getter!(Series, get_int64, Int64, Vec<i64>);
  getter!(Series, get_uint64, UInt64, Vec<u64>);
  getter!(Series, get_float32, Float32, Vec<f32>);
  getter!(Series, get_float64, Float64, Vec<f64>);
  getter!(Series, get_decimal64, Decimal64, Vec<D64>);
  //getter!(Series, get_decimal128, Decimal128, Vec<D128>);
  getter!(Series, get_bool, Bool, Vec<bool>);
  getter!(Series, get_datetime, DateTime, Vec<i64>);

  getter_mut!(Series, get_mut_string, String, Vec<String>);
  getter_mut!(Series, get_mut_bytes, Bytes, Vec<Vec<u8>>);
  getter_mut!(Series, get_mut_int32, Int32, Vec<i32>);
  getter_mut!(Series, get_mut_uint32, UInt32, Vec<u32>);
  getter_mut!(Series, get_mut_int64, Int64, Vec<i64>);
  getter_mut!(Series, get_mut_uint64, UInt64, Vec<u64>);
  getter_mut!(Series, get_mut_float32, Float32, Vec<f32>);
  getter_mut!(Series, get_mut_float64, Float64, Vec<f64>);
  getter_mut!(Series, get_mut_decimal64, Decimal64, Vec<D64>);
  //getter_mut!(Series, get_mut_decimal128, Decimal128, Vec<D128>);
  getter_mut!(Series, get_mut_bool, Bool, Vec<bool>);
  getter_mut!(Series, get_mut_datetime, DateTime, Vec<i64>);

  pub fn is_type<T: Any>(&self) -> bool {
    self.data_type().is_type::<T>()
  }

  pub fn len(&self) -> usize {
    match self {
      Series::Null => 0,
      Series::String(v) => v.len(),
      Series::Bytes(v) => v.len(),
      Series::Int32(v) => v.len(),
      Series::UInt32(v) => v.len(),
      Series::Int64(v) => v.len(),
      Series::UInt64(v) => v.len(),
      Series::Float32(v) => v.len(),
      Series::Float64(v) => v.len(),
      Series::Decimal64(v) => v.len(),
      //Series::Decimal128(v) => v.len(),
      Series::Bool(v) => v.len(),
      Series::DateTime(v) => v.len(),
    }
  }

  /// Approximate heap memory footprint of this `Series` in bytes.
  pub fn approx_bytes(&self) -> usize {
    match self {
      Series::Null => 0,
      Series::Bool(v) => v.capacity(),
      Series::Int32(v) => v.capacity() * 4,
      Series::UInt32(v) => v.capacity() * 4,
      Series::Float32(v) => v.capacity() * 4,
      Series::DateTime(v) => v.capacity() * 8,
      Series::Int64(v) => v.capacity() * 8,
      Series::UInt64(v) => v.capacity() * 8,
      Series::Float64(v) => v.capacity() * 8,
      Series::Decimal64(v) => v.capacity() * 8,
      Series::String(v) => {
        v.capacity() * std::mem::size_of::<String>()
          + v.iter().map(|s| s.capacity()).sum::<usize>()
      }
      Series::Bytes(v) => {
        v.capacity() * std::mem::size_of::<Vec<u8>>()
          + v.iter().map(|b| b.capacity()).sum::<usize>()
      }
    }
  }

  pub fn is_empty(&self) -> bool {
    self.len() == 0
  }

  pub fn get(&self, index: usize) -> Option<VariantRef<'_>> {
    match self {
      Series::Null => None,
      Series::String(v) => v.get(index).map(|s| VariantRef::String(s)),
      Series::Bytes(v) => v.get(index).map(|b| VariantRef::Bytes(b)),
      Series::Int32(v) => v.get(index).map(|i| VariantRef::Int32(i)),
      Series::UInt32(v) => v.get(index).map(|i| VariantRef::UInt32(i)),
      Series::Int64(v) => v.get(index).map(|i| VariantRef::Int64(i)),
      Series::UInt64(v) => v.get(index).map(|i| VariantRef::UInt64(i)),
      Series::Float32(v) => v.get(index).map(|f| VariantRef::Float32(f)),
      Series::Float64(v) => v.get(index).map(|f| VariantRef::Float64(f)),
      Series::Decimal64(v) => v.get(index).map(|d| VariantRef::Decimal64(d)),
      //Series::Decimal128(v) => v.get(index).map(|d| VariantRef::Decimal128(d)),
      Series::Bool(v) => v.get(index).map(|b| VariantRef::Bool(b)),
      Series::DateTime(v) => v.get(index).map(|dt| VariantRef::DateTime(dt)),
    }
  }

  pub unsafe fn get_unchecked(&self, index: usize) -> VariantRef<'_> {
    unsafe {
      match self {
        Series::Null => VariantRef::Null,
        Series::String(v) => VariantRef::String(v.get_unchecked(index)),
        Series::Bytes(v) => VariantRef::Bytes(v.get_unchecked(index)),
        Series::Int32(v) => VariantRef::Int32(v.get_unchecked(index)),
        Series::UInt32(v) => VariantRef::UInt32(v.get_unchecked(index)),
        Series::Int64(v) => VariantRef::Int64(v.get_unchecked(index)),
        Series::UInt64(v) => VariantRef::UInt64(v.get_unchecked(index)),
        Series::Float32(v) => VariantRef::Float32(v.get_unchecked(index)),
        Series::Float64(v) => VariantRef::Float64(v.get_unchecked(index)),
        Series::Decimal64(v) => VariantRef::Decimal64(v.get_unchecked(index)),
        //Series::Decimal128(v) => VariantRef::Decimal128(v.get_unchecked(index)),
        Series::Bool(v) => VariantRef::Bool(v.get_unchecked(index)),
        Series::DateTime(v) => VariantRef::DateTime(v.get_unchecked(index)),
      }
    }
  }

  pub fn get_mut(&mut self, index: usize) -> Option<VariantMutRef<'_>> {
    if index >= self.len() {
      return None;
    }
    match self {
      Series::Null => None,
      Series::String(v) => v.get_mut(index).map(|s| VariantMutRef::String(s)),
      Series::Bytes(v) => v.get_mut(index).map(|b| VariantMutRef::Bytes(b)),
      Series::Int32(v) => v.get_mut(index).map(|i| VariantMutRef::Int32(i)),
      Series::UInt32(v) => v.get_mut(index).map(|i| VariantMutRef::UInt32(i)),
      Series::Int64(v) => v.get_mut(index).map(|i| VariantMutRef::Int64(i)),
      Series::UInt64(v) => v.get_mut(index).map(|i| VariantMutRef::UInt64(i)),
      Series::Float32(v) => v.get_mut(index).map(|f| VariantMutRef::Float32(f)),
      Series::Float64(v) => v.get_mut(index).map(|f| VariantMutRef::Float64(f)),
      Series::Decimal64(v) => v.get_mut(index).map(|d| VariantMutRef::Decimal64(d)),
      //Series::Decimal128(v) => v.get_mut(index).map(|d| VariantMutRef::Decimal128(d)),
      Series::Bool(v) => v.get_mut(index).map(|b| VariantMutRef::Bool(b)),
      Series::DateTime(v) => v.get_mut(index).map(|dt| VariantMutRef::DateTime(dt)),
    }
  }

  pub unsafe fn get_mut_unchecked(&mut self, index: usize) -> VariantMutRef<'_> {
    unsafe {
      match self {
        Series::Null => VariantMutRef::Null,
        Series::String(v) => VariantMutRef::String(v.get_unchecked_mut(index)),
        Series::Bytes(v) => VariantMutRef::Bytes(v.get_unchecked_mut(index)),
        Series::Int32(v) => VariantMutRef::Int32(v.get_unchecked_mut(index)),
        Series::UInt32(v) => VariantMutRef::UInt32(v.get_unchecked_mut(index)),
        Series::Int64(v) => VariantMutRef::Int64(v.get_unchecked_mut(index)),
        Series::UInt64(v) => VariantMutRef::UInt64(v.get_unchecked_mut(index)),
        Series::Float32(v) => VariantMutRef::Float32(v.get_unchecked_mut(index)),
        Series::Float64(v) => VariantMutRef::Float64(v.get_unchecked_mut(index)),
        Series::Decimal64(v) => VariantMutRef::Decimal64(v.get_unchecked_mut(index)),
        //Series::Decimal128(v) => VariantMutRef::Decimal128(v.get_unchecked_mut(index)),
        Series::Bool(v) => VariantMutRef::Bool(v.get_unchecked_mut(index)),
        Series::DateTime(v) => VariantMutRef::DateTime(v.get_unchecked_mut(index)),
      }
    }
  }

  pub fn push(&mut self, value: Variant) -> Result<(), TableError> {
    match (self, value) {
      (Series::String(v), Variant::String(s)) => {
        v.push(s);
        Ok(())
      }
      (Series::Bytes(v), Variant::Bytes(b)) => {
        v.push(b);
        Ok(())
      }
      (Series::Int32(v), Variant::Int32(i)) => {
        v.push(i);
        Ok(())
      }
      (Series::UInt32(v), Variant::UInt32(i)) => {
        v.push(i);
        Ok(())
      }
      (Series::Int64(v), Variant::Int64(i)) => {
        v.push(i);
        Ok(())
      }
      (Series::UInt64(v), Variant::UInt64(i)) => {
        v.push(i);
        Ok(())
      }
      (Series::Float32(v), Variant::Float32(f)) => {
        v.push(f);
        Ok(())
      }
      (Series::Float64(v), Variant::Float64(f)) => {
        v.push(f);
        Ok(())
      }
      (Series::Decimal64(v), Variant::Decimal64(d)) => {
        v.push(d);
        Ok(())
      }
      // (Series::Decimal128(v), Variant::Decimal128(d)) => {
      //   v.push(d);
      //   Ok(())
      // }
      (Series::Bool(v), Variant::Bool(b)) => {
        v.push(b);
        Ok(())
      }
      (Series::DateTime(v), Variant::DateTime(dt)) => {
        v.push(dt);
        Ok(())
      }
      (a, b) => Err(TableError::TypeMismatch(a.data_type(), b.data_type())),
    }
  }
}

impl Series {
  pub fn cast_to(self, data_type: DataType) -> Self {
    if self.data_type() == data_type {
      return self;
    }
    let mut target = Vec::with_capacity(self.len());
    for index in 0..self.len() {
      let value = self
        .get(index)
        .map(Variant::from)
        .and_then(|v| v.cast(data_type))
        .unwrap_or(Variant::Null);
      target.push(value);
    }
    Series::from(target)
  }

  pub fn try_cast_to(self, data_type: DataType) -> Result<Self, TableError> {
    if self.data_type() == data_type {
      return Ok(self);
    }
    let mut target = Vec::with_capacity(self.len());
    for index in 0..self.len() {
      let value = self
        .get(index)
        .map(Variant::from)
        .and_then(|v| v.cast(data_type))
        .ok_or(TableError::RowTypeMismatch(
          index,
          self.data_type(),
          data_type,
        ))?;
      target.push(value);
    }
    Ok(Series::from(target))
  }

  pub fn select(&self, indices: &[usize]) -> Self {
    match self {
      Series::Null => Series::Null,
      Series::String(v) => Series::String(select_indices(v, indices)),
      Series::Bytes(v) => Series::Bytes(select_indices(v, indices)),
      Series::Int32(v) => Series::Int32(select_indices(v, indices)),
      Series::UInt32(v) => Series::UInt32(select_indices(v, indices)),
      Series::Int64(v) => Series::Int64(select_indices(v, indices)),
      Series::UInt64(v) => Series::UInt64(select_indices(v, indices)),
      Series::Float32(v) => Series::Float32(select_indices(v, indices)),
      Series::Float64(v) => Series::Float64(select_indices(v, indices)),
      Series::Decimal64(v) => Series::Decimal64(select_indices(v, indices)),
      //Series::Decimal128(v) => Series::Decimal128(select_indices(v, indices)),
      Series::Bool(v) => Series::Bool(select_indices(v, indices)),
      Series::DateTime(v) => Series::DateTime(select_indices(v, indices)),
    }
  }
  pub fn group_indices(&self) -> HashMap<Variant, Vec<usize>> {
    let mut groups: HashMap<Variant, Vec<usize>> = HashMap::new();
    let row_count = self.len();

    match self {
      Series::Null => {
        groups
          .entry(Variant::Null)
          .or_default()
          .extend(0..row_count);
      }
      Series::String(v) => {
        for (i, val) in v.iter().enumerate() {
          groups
            .entry(Variant::String(val.clone()))
            .or_default()
            .push(i);
        }
      }
      Series::Bytes(v) => {
        for (i, val) in v.iter().enumerate() {
          groups
            .entry(Variant::Bytes(val.clone()))
            .or_default()
            .push(i);
        }
      }
      Series::Int32(v) => {
        for (i, val) in v.iter().enumerate() {
          groups.entry(Variant::Int32(*val)).or_default().push(i);
        }
      }
      Series::UInt32(v) => {
        for (i, val) in v.iter().enumerate() {
          groups.entry(Variant::UInt32(*val)).or_default().push(i);
        }
      }
      Series::Int64(v) => {
        for (i, val) in v.iter().enumerate() {
          groups.entry(Variant::Int64(*val)).or_default().push(i);
        }
      }
      Series::UInt64(v) => {
        for (i, val) in v.iter().enumerate() {
          groups.entry(Variant::UInt64(*val)).or_default().push(i);
        }
      }
      Series::Float32(v) => {
        for (i, val) in v.iter().enumerate() {
          groups.entry(Variant::Float32(*val)).or_default().push(i);
        }
      }
      Series::Float64(v) => {
        for (i, val) in v.iter().enumerate() {
          groups.entry(Variant::Float64(*val)).or_default().push(i);
        }
      }
      Series::Decimal64(v) => {
        for (i, val) in v.iter().enumerate() {
          groups.entry(Variant::Decimal64(*val)).or_default().push(i);
        }
      }
      // Series::Decimal128(v) => {
      //   for (i, val) in v.iter().enumerate() {
      //     groups.entry(Variant::Decimal128(*val)).or_default().push(i);
      //   }
      // }
      Series::Bool(v) => {
        for (i, val) in v.iter().enumerate() {
          groups.entry(Variant::Bool(*val)).or_default().push(i);
        }
      }
      Series::DateTime(v) => {
        for (i, val) in v.iter().enumerate() {
          groups.entry(Variant::DateTime(*val)).or_default().push(i);
        }
      }
    }
    groups
  }
}

fn select_indices<T: Clone>(data: &[T], indices: &[usize]) -> Vec<T> {
  let mut result = Vec::with_capacity(indices.len());
  for &i in indices {
    if i < data.len() {
      result.push(data[i].clone());
    } else {
      // Should we panic or return partial?
      // For safety in this context, and since table logic usually ensures bounds,
      // panicking or assuming valid indices is reasonable,
      // OR we return default/panic.
      // Given `cell` panics on out of bounds, maybe we should just panic or unwap.
      // However, `data` is a slice here.
      result.push(data[i].clone());
    }
  }
  result
}

fn reorder_series<T: Default>(data: &mut Vec<T>, indices: &[usize]) {
  let mut reordered = Vec::with_capacity(data.len());
  for &i in indices {
    let old = std::mem::replace(&mut data[i], T::default());
    reordered.push(old);
  }
  *data = reordered;
}

fn split_off_front<T>(v: &mut Vec<T>, at: usize) -> Vec<T> {
  if v.len() <= at {
    v.drain(..).collect()
  } else {
    let mut split = v.split_off(at);
    std::mem::swap(v, &mut split);
    split
  }
}

impl Series {
  /// Get a sorted indices of the series.
  pub fn sorted_indices(&self, descending: bool) -> Vec<usize> {
    let mut indices = (0..self.len()).collect::<Vec<_>>();
    indices.sort_by(|&i, &j| {
      self
        .get(i)
        .zip(self.get(j))
        .and_then(|(a, b)| {
          if descending {
            b.partial_cmp(&a)
          } else {
            a.partial_cmp(&b)
          }
        })
        .unwrap_or(Ordering::Equal)
    });
    indices
  }

  /// Sort the series in place according to the given indices.
  pub fn sort_by_indices(&mut self, indices: &[usize]) {
    match self {
      Series::Null => {}
      Series::String(v) => reorder_series(v, indices),
      Series::Bytes(v) => reorder_series(v, indices),
      Series::Int32(v) => reorder_series(v, indices),
      Series::UInt32(v) => reorder_series(v, indices),
      Series::Int64(v) => reorder_series(v, indices),
      Series::UInt64(v) => reorder_series(v, indices),
      Series::Float32(v) => reorder_series(v, indices),
      Series::Float64(v) => reorder_series(v, indices),
      Series::Decimal64(v) => reorder_series(v, indices),
      //Series::Decimal128(v) => reorder_series(v, indices),
      Series::Bool(v) => reorder_series(v, indices),
      Series::DateTime(v) => reorder_series(v, indices),
    }
  }

  /// Split off the front `at` elements from the series and return them as a new series.
  pub fn split_off_front(&mut self, at: usize) -> Self {
    match self {
      Series::Null => Series::Null,
      Series::String(v) => Series::String(split_off_front(v, at)),
      Series::Bytes(v) => Series::Bytes(split_off_front(v, at)),
      Series::Int32(v) => Series::Int32(split_off_front(v, at)),
      Series::UInt32(v) => Series::UInt32(split_off_front(v, at)),
      Series::Int64(v) => Series::Int64(split_off_front(v, at)),
      Series::UInt64(v) => Series::UInt64(split_off_front(v, at)),
      Series::Float32(v) => Series::Float32(split_off_front(v, at)),
      Series::Float64(v) => Series::Float64(split_off_front(v, at)),
      Series::Decimal64(v) => Series::Decimal64(split_off_front(v, at)),
      //Series::Decimal128(v) => Series::Decimal128(split_off_front(v, at)),
      Series::Bool(v) => Series::Bool(split_off_front(v, at)),
      Series::DateTime(v) => Series::DateTime(split_off_front(v, at)),
    }
  }
}

impl From<Vec<String>> for Series {
  fn from(v: Vec<String>) -> Self {
    Series::String(v)
  }
}

impl From<String> for Series {
  fn from(v: String) -> Self {
    Series::String(vec![v])
  }
}

impl From<&[&str]> for Series {
  fn from(v: &[&str]) -> Self {
    Series::String(v.iter().map(|s| s.to_string()).collect())
  }
}

impl From<&str> for Series {
  fn from(v: &str) -> Self {
    Series::String(vec![v.to_string()])
  }
}

impl From<Vec<&str>> for Series {
  fn from(v: Vec<&str>) -> Self {
    Series::String(v.into_iter().map(|s| s.to_string()).collect())
  }
}

impl From<Vec<SmolStr>> for Series {
  fn from(v: Vec<SmolStr>) -> Self {
    Series::String(v.into_iter().map(|s| s.to_string()).collect())
  }
}

impl From<Vec<Vec<u8>>> for Series {
  fn from(v: Vec<Vec<u8>>) -> Self {
    Series::Bytes(v)
  }
}

impl From<Vec<u8>> for Series {
  fn from(v: Vec<u8>) -> Self {
    Series::Bytes(vec![v])
  }
}

impl From<&[&[u8]]> for Series {
  fn from(v: &[&[u8]]) -> Self {
    Series::Bytes(v.iter().map(|b| b.to_vec()).collect())
  }
}

impl From<&[u8]> for Series {
  fn from(v: &[u8]) -> Self {
    Series::Bytes(vec![v.to_vec()])
  }
}

impl From<Vec<&[u8]>> for Series {
  fn from(v: Vec<&[u8]>) -> Self {
    Series::Bytes(v.into_iter().map(|b| b.to_vec()).collect())
  }
}

impl From<Vec<i32>> for Series {
  fn from(v: Vec<i32>) -> Self {
    Series::Int32(v)
  }
}

impl From<&[i32]> for Series {
  fn from(v: &[i32]) -> Self {
    Series::Int32(v.to_vec())
  }
}

impl From<i32> for Series {
  fn from(v: i32) -> Self {
    Series::Int32(vec![v])
  }
}
impl From<Vec<u32>> for Series {
  fn from(v: Vec<u32>) -> Self {
    Series::UInt32(v)
  }
}

impl From<&[u32]> for Series {
  fn from(v: &[u32]) -> Self {
    Series::UInt32(v.to_vec())
  }
}

impl From<u32> for Series {
  fn from(v: u32) -> Self {
    Series::UInt32(vec![v])
  }
}

impl From<Vec<i64>> for Series {
  fn from(v: Vec<i64>) -> Self {
    Series::Int64(v)
  }
}

impl From<&[i64]> for Series {
  fn from(v: &[i64]) -> Self {
    Series::Int64(v.to_vec())
  }
}

impl From<i64> for Series {
  fn from(v: i64) -> Self {
    Series::Int64(vec![v])
  }
}

impl From<Vec<u64>> for Series {
  fn from(v: Vec<u64>) -> Self {
    Series::UInt64(v)
  }
}

impl From<&[u64]> for Series {
  fn from(v: &[u64]) -> Self {
    Series::UInt64(v.to_vec())
  }
}

impl From<u64> for Series {
  fn from(v: u64) -> Self {
    Series::UInt64(vec![v])
  }
}

impl From<Vec<f32>> for Series {
  fn from(v: Vec<f32>) -> Self {
    Series::Float32(v)
  }
}

impl From<&[f32]> for Series {
  fn from(v: &[f32]) -> Self {
    Series::Float32(v.to_vec())
  }
}

impl From<f32> for Series {
  fn from(v: f32) -> Self {
    Series::Float32(vec![v])
  }
}

impl From<Vec<f64>> for Series {
  fn from(v: Vec<f64>) -> Self {
    Series::Float64(v)
  }
}

impl From<&[f64]> for Series {
  fn from(v: &[f64]) -> Self {
    Series::Float64(v.to_vec())
  }
}

impl From<f64> for Series {
  fn from(v: f64) -> Self {
    Series::Float64(vec![v])
  }
}

impl From<Vec<D64>> for Series {
  fn from(v: Vec<D64>) -> Self {
    Series::Decimal64(v)
  }
}

impl From<&[D64]> for Series {
  fn from(v: &[D64]) -> Self {
    Series::Decimal64(v.to_vec())
  }
}

impl From<D64> for Series {
  fn from(v: D64) -> Self {
    Series::Decimal64(vec![v])
  }
}

// impl From<Vec<D128>> for Series {
//   fn from(v: Vec<D128>) -> Self {
//     Series::Decimal128(v)
//   }
// }

// impl From<&[D128]> for Series {
//   fn from(v: &[D128]) -> Self {
//     Series::Decimal128(v.to_vec())
//   }
// }

// impl From<D128> for Series {
//   fn from(v: D128) -> Self {
//     Series::Decimal128(vec![v])
//   }
// }

impl From<Vec<bool>> for Series {
  fn from(v: Vec<bool>) -> Self {
    Series::Bool(v)
  }
}

impl From<&[bool]> for Series {
  fn from(v: &[bool]) -> Self {
    Series::Bool(v.to_vec())
  }
}

impl From<bool> for Series {
  fn from(v: bool) -> Self {
    Series::Bool(vec![v])
  }
}

impl From<Vec<Variant>> for Series {
  fn from(a: Vec<Variant>) -> Self {
    if a.is_empty() {
      Series::Null
    } else {
      let dt = a[0].data_type();
      match dt {
        DataType::Null => Series::Null,
        DataType::String => Series::String(
          a.iter()
            .filter_map(|v| v.get_string())
            .map(|s| s.to_string())
            .collect(),
        ),
        DataType::Bytes => Series::Bytes(
          a.iter()
            .filter_map(|v| v.get_bytes())
            .map(|b| b.to_vec())
            .collect(),
        ),
        DataType::Int32 => {
          Series::Int32(a.iter().filter_map(|v| v.get_i32()).map(|i| *i).collect())
        }
        DataType::UInt32 => {
          Series::UInt32(a.iter().filter_map(|v| v.get_u32()).map(|i| *i).collect())
        }
        DataType::Int64 => {
          Series::Int64(a.iter().filter_map(|v| v.get_i64()).map(|i| *i).collect())
        }
        DataType::UInt64 => {
          Series::UInt64(a.iter().filter_map(|v| v.get_u64()).map(|i| *i).collect())
        }
        DataType::Float32 => {
          Series::Float32(a.iter().filter_map(|v| v.get_f32()).map(|i| *i).collect())
        }
        DataType::Float64 => {
          Series::Float64(a.iter().filter_map(|v| v.get_f64()).map(|i| *i).collect())
        }
        DataType::Decimal64 => {
          Series::Decimal64(a.iter().filter_map(|v| v.get_d64()).map(|i| *i).collect())
        }
        // DataType::Decimal128 => {
        //   Series::Decimal128(a.iter().filter_map(|v| v.get_d128()).map(|i| *i).collect())
        // }
        DataType::Bool => Series::Bool(a.iter().filter_map(|v| v.get_bool()).map(|i| *i).collect()),
        DataType::DateTime => Series::DateTime(
          a.iter()
            .filter_map(|v| v.get_datetime())
            .map(|i| *i)
            .collect(),
        ),
      }
    }
  }
}

impl ::bincode_next::Encode for Series {
  #[inline]
  fn encode<__E: ::bincode_next::enc::Encoder>(
    &self,
    encoder: &mut __E,
  ) -> core::result::Result<(), ::bincode_next::error::EncodeError> {
    match self {
      Self::Null => {
        <u32 as ::bincode_next::Encode>::encode(&(0u32), encoder)?;
        core::result::Result::Ok(())
      }
      Self::DateTime(field_0) => {
        <u32 as ::bincode_next::Encode>::encode(&(1u32), encoder)?;
        encoder.encode_struct_header(1)?;
        //::bincode_next::Encode::encode(field_0, encoder)?;
        datetime_array_bincode_encode(field_0, encoder)?;
        core::result::Result::Ok(())
      }
      Self::Int64(field_0) => {
        <u32 as ::bincode_next::Encode>::encode(&(2u32), encoder)?;
        encoder.encode_struct_header(1)?;
        ::bincode_next::Encode::encode(field_0, encoder)?;
        core::result::Result::Ok(())
      }
      Self::Float64(field_0) => {
        <u32 as ::bincode_next::Encode>::encode(&(3u32), encoder)?;
        encoder.encode_struct_header(1)?;
        ::bincode_next::Encode::encode(field_0, encoder)?;
        core::result::Result::Ok(())
      }
      Self::Decimal64(field_0) => {
        <u32 as ::bincode_next::Encode>::encode(&(4u32), encoder)?;
        encoder.encode_struct_header(1)?;
        //::bincode_next::Encode::encode(field_0, encoder)?;
        d64_array_bincode_encode(field_0, encoder)?;
        core::result::Result::Ok(())
      }
      Self::String(field_0) => {
        <u32 as ::bincode_next::Encode>::encode(&(5u32), encoder)?;
        encoder.encode_struct_header(1)?;
        ::bincode_next::Encode::encode(field_0, encoder)?;
        core::result::Result::Ok(())
      }
      Self::Bool(field_0) => {
        <u32 as ::bincode_next::Encode>::encode(&(6u32), encoder)?;
        encoder.encode_struct_header(1)?;
        ::bincode_next::Encode::encode(field_0, encoder)?;
        core::result::Result::Ok(())
      }
      Self::Int32(field_0) => {
        <u32 as ::bincode_next::Encode>::encode(&(7u32), encoder)?;
        encoder.encode_struct_header(1)?;
        ::bincode_next::Encode::encode(field_0, encoder)?;
        core::result::Result::Ok(())
      }
      Self::UInt32(field_0) => {
        <u32 as ::bincode_next::Encode>::encode(&(8u32), encoder)?;
        encoder.encode_struct_header(1)?;
        ::bincode_next::Encode::encode(field_0, encoder)?;
        core::result::Result::Ok(())
      }
      Self::UInt64(field_0) => {
        <u32 as ::bincode_next::Encode>::encode(&(9u32), encoder)?;
        encoder.encode_struct_header(1)?;
        ::bincode_next::Encode::encode(field_0, encoder)?;
        core::result::Result::Ok(())
      }
      Self::Float32(field_0) => {
        <u32 as ::bincode_next::Encode>::encode(&(10u32), encoder)?;
        encoder.encode_struct_header(1)?;
        ::bincode_next::Encode::encode(field_0, encoder)?;
        core::result::Result::Ok(())
      }
      Self::Bytes(field_0) => {
        <u32 as ::bincode_next::Encode>::encode(&(11u32), encoder)?;
        encoder.encode_struct_header(1)?;
        ::bincode_next::Encode::encode(field_0, encoder)?;
        core::result::Result::Ok(())
      }
    }
  }
}

// Recursive expansion of bincode_next::Decode macro
// ==================================================

impl<__Context> ::bincode_next::Decode<__Context> for Series {
  #[inline]
  fn decode<__D: ::bincode_next::de::Decoder<Context = __Context>>(
    decoder: &mut __D,
  ) -> core::result::Result<Self, ::bincode_next::error::DecodeError> {
    let variant_index = <u32 as ::bincode_next::Decode<__D::Context>>::decode(decoder)?;
    match variant_index {
      0u32 => core::result::Result::Ok(Self::Null {}),
      1u32 => {
        decoder.decode_struct_header(1)?;

        Ok(Self::DateTime(datetime_array_bincode_decode(decoder)?))

        // core::result::Result::Ok(Self::DateTime {
        //   0: ::bincode_next::Decode::<__D::Context>::decode(decoder)?,
        // })
      }
      2u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::Int64 {
          0: ::bincode_next::Decode::<__D::Context>::decode(decoder)?,
        })
      }
      3u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::Float64 {
          0: ::bincode_next::Decode::<__D::Context>::decode(decoder)?,
        })
      }
      4u32 => {
        decoder.decode_struct_header(1)?;
        Ok(Self::Decimal64(d64_array_bincode_decode(decoder)?))
        // core::result::Result::Ok(Self::Decimal64 {
        //   0: ::bincode_next::Decode::<__D::Context>::decode(decoder)?,
        // })
      }
      5u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::String {
          0: ::bincode_next::Decode::<__D::Context>::decode(decoder)?,
        })
      }
      6u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::Bool {
          0: ::bincode_next::Decode::<__D::Context>::decode(decoder)?,
        })
      }
      7u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::Int32 {
          0: ::bincode_next::Decode::<__D::Context>::decode(decoder)?,
        })
      }
      8u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::UInt32 {
          0: ::bincode_next::Decode::<__D::Context>::decode(decoder)?,
        })
      }
      9u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::UInt64 {
          0: ::bincode_next::Decode::<__D::Context>::decode(decoder)?,
        })
      }
      10u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::Float32 {
          0: ::bincode_next::Decode::<__D::Context>::decode(decoder)?,
        })
      }
      11u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::Bytes {
          0: ::bincode_next::Decode::<__D::Context>::decode(decoder)?,
        })
      }
      variant => ::bincode_next::error::cold_decode_error_unexpected_variant(
        "Series",
        &::bincode_next::error::AllowedEnumVariants::Range { min: 0, max: 11 },
        variant,
      ),
    }
  }
}

impl<'__de, __Context> ::bincode_next::BorrowDecode<'__de, __Context> for Series {
  #[inline]
  fn borrow_decode<__D: ::bincode_next::de::BorrowDecoder<'__de, Context = __Context>>(
    decoder: &mut __D,
  ) -> core::result::Result<Self, ::bincode_next::error::DecodeError> {
    let variant_index = <u32 as ::bincode_next::Decode<__D::Context>>::decode(decoder)?;
    match variant_index {
      0u32 => core::result::Result::Ok(Self::Null {}),
      1u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::DateTime {
          0: ::bincode_next::BorrowDecode::<__D::Context>::borrow_decode(decoder)?,
        })
      }
      2u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::Int64 {
          0: ::bincode_next::BorrowDecode::<__D::Context>::borrow_decode(decoder)?,
        })
      }
      3u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::Float64 {
          0: ::bincode_next::BorrowDecode::<__D::Context>::borrow_decode(decoder)?,
        })
      }
      4u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::Decimal64 {
          0: ::bincode_next::BorrowDecode::<__D::Context>::borrow_decode(decoder)?,
        })
      }
      5u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::String {
          0: ::bincode_next::BorrowDecode::<__D::Context>::borrow_decode(decoder)?,
        })
      }
      6u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::Bool {
          0: ::bincode_next::BorrowDecode::<__D::Context>::borrow_decode(decoder)?,
        })
      }
      7u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::Int32 {
          0: ::bincode_next::BorrowDecode::<__D::Context>::borrow_decode(decoder)?,
        })
      }
      8u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::UInt32 {
          0: ::bincode_next::BorrowDecode::<__D::Context>::borrow_decode(decoder)?,
        })
      }
      9u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::UInt64 {
          0: ::bincode_next::BorrowDecode::<__D::Context>::borrow_decode(decoder)?,
        })
      }
      10u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::Float32 {
          0: ::bincode_next::BorrowDecode::<__D::Context>::borrow_decode(decoder)?,
        })
      }
      11u32 => {
        decoder.decode_struct_header(1)?;
        core::result::Result::Ok(Self::Bytes {
          0: ::bincode_next::BorrowDecode::<__D::Context>::borrow_decode(decoder)?,
        })
      }
      variant => ::bincode_next::error::cold_decode_error_unexpected_variant(
        "Series",
        &::bincode_next::error::AllowedEnumVariants::Range { min: 0, max: 11 },
        variant,
      ),
    }
  }
}

/// Disjoint mutable slice view into a pre-allocated [`Series`].
pub enum SeriesMutSlice<'a> {
  Null,
  DateTime(&'a mut [i64]),
  Int64(&'a mut [i64]),
  Float64(&'a mut [f64]),
  Decimal64(&'a mut [D64]),
  String(&'a mut [String]),
  Bool(&'a mut [bool]),
  Int32(&'a mut [i32]),
  UInt32(&'a mut [u32]),
  UInt64(&'a mut [u64]),
  Float32(&'a mut [f32]),
  Bytes(&'a mut [Vec<u8>]),
}

impl<'a> SeriesMutSlice<'a> {
  /// Copy `src` into `self[start..end]` directly when lengths match.
  pub fn copy_range_from_series(
    &mut self,
    start: usize,
    end: usize,
    src: &Series,
  ) -> Result<(), TableError> {
    match (self, src) {
      (SeriesMutSlice::Null, _) => Ok(()),
      (SeriesMutSlice::DateTime(d), Series::DateTime(s)) => {
        d[start..end].copy_from_slice(s);
        Ok(())
      }
      (SeriesMutSlice::Int64(d), Series::Int64(s)) => {
        d[start..end].copy_from_slice(s);
        Ok(())
      }
      (SeriesMutSlice::Float64(d), Series::Float64(s)) => {
        d[start..end].copy_from_slice(s);
        Ok(())
      }
      (SeriesMutSlice::Decimal64(d), Series::Decimal64(s)) => {
        d[start..end].copy_from_slice(s);
        Ok(())
      }
      (SeriesMutSlice::String(d), Series::String(s)) => {
        d[start..end].clone_from_slice(s);
        Ok(())
      }
      (SeriesMutSlice::Bool(d), Series::Bool(s)) => {
        d[start..end].copy_from_slice(s);
        Ok(())
      }
      (SeriesMutSlice::Int32(d), Series::Int32(s)) => {
        d[start..end].copy_from_slice(s);
        Ok(())
      }
      (SeriesMutSlice::UInt32(d), Series::UInt32(s)) => {
        d[start..end].copy_from_slice(s);
        Ok(())
      }
      (SeriesMutSlice::UInt64(d), Series::UInt64(s)) => {
        d[start..end].copy_from_slice(s);
        Ok(())
      }
      (SeriesMutSlice::Float32(d), Series::Float32(s)) => {
        d[start..end].copy_from_slice(s);
        Ok(())
      }
      (SeriesMutSlice::Bytes(d), Series::Bytes(s)) => {
        d[start..end].clone_from_slice(s);
        Ok(())
      }
      (d, s) => Err(TableError::TypeMismatch(d.data_type(), s.data_type())),
    }
  }

  pub fn data_type(&self) -> DataType {
    match self {
      SeriesMutSlice::Null => DataType::Null,
      SeriesMutSlice::String(_) => DataType::String,
      SeriesMutSlice::Bytes(_) => DataType::Bytes,
      SeriesMutSlice::Int32(_) => DataType::Int32,
      SeriesMutSlice::UInt32(_) => DataType::UInt32,
      SeriesMutSlice::Int64(_) => DataType::Int64,
      SeriesMutSlice::UInt64(_) => DataType::UInt64,
      SeriesMutSlice::Float32(_) => DataType::Float32,
      SeriesMutSlice::Float64(_) => DataType::Float64,
      SeriesMutSlice::Decimal64(_) => DataType::Decimal64,
      SeriesMutSlice::Bool(_) => DataType::Bool,
      SeriesMutSlice::DateTime(_) => DataType::DateTime,
    }
  }
}
