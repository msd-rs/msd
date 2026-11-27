// Copyright 2026 MSD-RS Project LiJia
// SPDX-License-Identifier: agpl-3.0-only

//! Key definition to store/retrieve data from MsdStore.
//!
//! Each object's data is stored in chunks, with each chunk identified by a unique key.
//! There are two types of keys:
//! - Data Key: Used to store actual data ([msd_table::Table]) chunks for an object
//! - Index Key: Used to store metadata about the object's data chunks, Vec<[super::index::IndexItem]>.
//!
//! Key is ordered lexicographically to ensure that data chunks are sorted in descending order based on their sequence numbers.
//! For each object, The first is the Index Key, followed by Data Keys in descending order of their sequence numbers.
//! This ordering facilitates efficient retrieval of the latest data chunks for an object.
//!
use std::cmp::Ordering;
use std::fmt::Display;
use std::hash::{Hash, Hasher};

use crate::errors::RequestError;

#[derive(Debug, Clone, Eq, PartialEq)]
pub struct Key(Vec<u8>);

const KEY_SEPARATOR: u8 = b'.';
const GROUP_SEPARATOR: u8 = 0x00;
const INDEX_PREFIX: &[u8] = b"\x00\x00\x00\x00";

impl Key {
  pub fn new_data(obj: &str, seq: u32) -> Self {
    let mut key = Vec::with_capacity(obj.len() + 1 + 4);
    key.extend_from_slice(obj.as_bytes());
    key.push(KEY_SEPARATOR); // separator
    let seq = (-(seq as i64) - 1) as i32;
    key.extend_from_slice(seq.to_be_bytes().as_ref());
    Key(key)
  }

  pub fn new_data_group(obj: &str, group_id: u16, seq: u32) -> Self {
    let mut key = Vec::with_capacity(obj.len() + 1 + 2 + 1 + 4);
    key.extend_from_slice(obj.as_bytes());
    key.push(GROUP_SEPARATOR);
    key.extend_from_slice(&group_id.to_be_bytes());
    key.push(KEY_SEPARATOR);
    let seq = (-(seq as i64) - 1) as i32;
    key.extend_from_slice(seq.to_be_bytes().as_ref());
    Key(key)
  }

  pub fn data_group_range(obj: &str) -> (Vec<u8>, Vec<u8>) {
    let mut start = Vec::with_capacity(obj.len() + 1);
    start.extend_from_slice(obj.as_bytes());
    start.push(GROUP_SEPARATOR);
    let mut end = Vec::with_capacity(obj.len() + 1);
    end.extend_from_slice(obj.as_bytes());
    end.push(0x01);
    (start, end)
  }

  pub fn new_index(obj: &str) -> Self {
    let mut key = Vec::with_capacity(INDEX_PREFIX.len() + 1 + obj.len());
    key.extend_from_slice(INDEX_PREFIX);
    key.push(KEY_SEPARATOR); // separator
    key.extend_from_slice(obj.as_bytes());
    Key(key)
  }

  pub fn is_index(&self) -> bool {
    self.0.starts_with(INDEX_PREFIX)
  }

  pub fn is_grouped(&self) -> bool {
    !self.is_index()
      && self.0.len() >= 8
      && self.0[self.0.len() - 5] == KEY_SEPARATOR
      && self.0[self.0.len() - 8] == GROUP_SEPARATOR
  }

  pub fn get_group(&self) -> Option<u16> {
    if !self.is_grouped() {
      return None;
    }
    let len = self.0.len();
    let bytes: [u8; 2] = [self.0[len - 7], self.0[len - 6]];
    Some(u16::from_be_bytes(bytes))
  }

  pub fn index_prefix() -> &'static [u8] {
    INDEX_PREFIX
  }

  pub fn get_obj(&self) -> &str {
    let len = self.0.len();
    if self.is_index() {
      if len <= INDEX_PREFIX.len() + 1 {
        return "";
      }
      return std::str::from_utf8(&self.0[INDEX_PREFIX.len() + 1..]).unwrap_or("");
    }
    if self.is_grouped() {
      return std::str::from_utf8(&self.0[..len - 8]).unwrap_or("");
    }
    // The last 5 bytes are separator (1 byte) + seq (4 bytes)
    if len < 5 {
      return "";
    }
    std::str::from_utf8(&self.0[..len - 5]).unwrap_or("")
  }

  pub fn get_seq(&self) -> u32 {
    let len = self.0.len();
    if self.is_index() || len < 5 {
      return 0;
    }
    let bytes = &self.0[len - 4..];
    let seq = i32::from_be_bytes(bytes.try_into().unwrap_or([0; 4])) as i64;
    (-(seq + 1)) as u32
  }

  pub fn into_bytes(self) -> Vec<u8> {
    self.0
  }

  pub fn as_bytes(&self) -> &[u8] {
    &self.0
  }
}

impl Ord for Key {
  fn cmp(&self, other: &Self) -> Ordering {
    self.0.cmp(&other.0)
  }
}

impl PartialOrd for Key {
  fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
    Some(self.cmp(other))
  }
}

impl Hash for Key {
  fn hash<H: Hasher>(&self, state: &mut H) {
    self.0.hash(state);
  }
}

impl AsRef<[u8]> for Key {
  fn as_ref(&self) -> &[u8] {
    &self.0
  }
}

impl TryFrom<&[u8]> for Key {
  type Error = RequestError;

  fn try_from(value: &[u8]) -> Result<Self, Self::Error> {
    let is_index_key = value.starts_with(INDEX_PREFIX);
    let is_data_key = value.len() >= 5 && value[value.len() - 5] == KEY_SEPARATOR;
    if !is_index_key && !is_data_key {
      return Err(RequestError::InvalidKeyFormat(value.to_vec()));
    }
    Ok(Key(value.to_vec()))
  }
}

impl Display for Key {
  fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    if self.is_index() {
      write!(
        f,
        "{}",
        std::str::from_utf8(&self.0[INDEX_PREFIX.len() + 1..]).unwrap_or("InvalidKey")
      )
    } else if let Some(group_id) = self.get_group() {
      write!(f, "{}.g{:04}.{:08}", self.get_obj(), group_id, self.get_seq())
    } else {
      write!(f, "{}.{:08}", self.get_obj(), self.get_seq())
    }
  }
}

#[cfg(test)]
mod tests {

  use super::Key;

  #[test]
  fn test_key() {
    let key0 = Key::new_data("obj1", 0);
    let key1 = Key::new_data("obj1", 1);
    let key2 = Key::new_data("obj1", 2);
    let key_index = Key::new_index("obj1");

    assert!(key2 < key1);
    assert!(key1 < key0);

    assert!(key_index < key0);
    assert!(key_index < key1);
    assert!(key_index < key2);

    assert!(
      key1.get_obj() == key2.get_obj(),
      "{} != {}",
      key1.get_obj(),
      key2.get_obj()
    );
    assert!(key1.get_obj() == "obj1", "{} != obj1", key1.get_obj());
    assert!(key1.get_seq() == 1, "{} != 1", key1.get_seq());
    assert!(key2.get_seq() == 2, "{} != 2", key2.get_seq());

    // Short obj name
    let short = Key::new_data("a", 5);
    assert_eq!(short.get_obj(), "a");
    assert_eq!(short.get_seq(), 5);
    assert!(!short.is_grouped());
  }

  #[test]
  fn test_grouped_key() {
    let g0_s1 = Key::new_data_group("000001.SZ", 0, 1);
    let g0_s0 = Key::new_data_group("000001.SZ", 0, 0);
    let g1_s2 = Key::new_data_group("000001.SZ", 1, 2);
    let g1_s0 = Key::new_data_group("000001.SZ", 1, 0);
    let idx = Key::new_index("000001.SZ");
    let other = Key::new_data_group("000001.SZ1", 0, 0);

    assert!(idx < g0_s1);
    assert!(g0_s1 < g0_s0);
    assert!(g0_s0 < g1_s2);
    assert!(g1_s2 < g1_s0);
    assert!(g1_s0 < other);

    assert!(g1_s2.is_grouped());
    assert_eq!(g1_s2.get_group(), Some(1));
    assert_eq!(g1_s2.get_obj(), "000001.SZ");
    assert_eq!(g1_s2.get_seq(), 2);
    assert_eq!(g1_s2.to_string(), "000001.SZ.g0001.00000002");

    let (start, end) = Key::data_group_range("000001.SZ");
    assert!(g0_s1.as_bytes() >= start.as_slice() && g0_s1.as_bytes() < end.as_slice());
    assert!(g1_s0.as_bytes() >= start.as_slice() && g1_s0.as_bytes() < end.as_slice());
    assert!(other.as_bytes() >= end.as_slice());
    assert!(idx.as_bytes() < start.as_slice());

    let parsed = Key::try_from(g1_s2.as_bytes()).unwrap();
    assert_eq!(parsed, g1_s2);
    assert_eq!(parsed.get_group(), Some(1));
    assert_eq!(parsed.get_obj(), "000001.SZ");
    assert_eq!(parsed.get_seq(), 2);
  }
}
