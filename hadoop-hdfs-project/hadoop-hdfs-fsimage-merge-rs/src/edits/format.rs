//! Low-level binary readers for the FSEditLog on-disk format (layoutVersion -66).
//!
//! Field encodings match the HDFS FSEditLog wire format (layoutVersion -66):
//! - Fixed-width big-endian ints/longs
//! - `read_hadoop_string`: 2-byte big-endian length + UTF-8 (`DeprecatedUTF8`)
//! - `read_vint`/`read_vlong`: Hadoop WritableUtils variable-length integers
//! - `read_text_string`: VInt length + UTF-8 (PermissionStatus user/group)

use anyhow::anyhow;

use crate::error::MergeError;

/// Cursor over a byte slice with Hadoop-specific decoding helpers.
pub struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    pub fn remaining(&self) -> usize {
        self.data.len() - self.pos
    }

    pub fn is_empty(&self) -> bool {
        self.remaining() == 0
    }

    fn take(&mut self, n: usize) -> Result<&'a [u8], MergeError> {
        if self.pos + n > self.data.len() {
            return Err(MergeError::Other(anyhow!(
                "unexpected end of edit log stream (need {n} bytes, {rem} remaining)",
                n = n,
                rem = self.remaining()
            )));
        }
        let slice = &self.data[self.pos..self.pos + n];
        self.pos += n;
        Ok(slice)
    }

    pub fn read_u8(&mut self) -> Result<u8, MergeError> {
        Ok(self.take(1)?[0])
    }

    pub fn read_bytes(&mut self, n: usize) -> Result<&'a [u8], MergeError> {
        self.take(n)
    }

    pub fn read_i32(&mut self) -> Result<i32, MergeError> {
        let b = self.take(4)?;
        Ok(i32::from_be_bytes(b.try_into().unwrap()))
    }

    pub fn read_u16(&mut self) -> Result<u16, MergeError> {
        let b = self.take(2)?;
        Ok(u16::from_be_bytes(b.try_into().unwrap()))
    }

    pub fn read_i64(&mut self) -> Result<i64, MergeError> {
        let b = self.take(8)?;
        Ok(i64::from_be_bytes(b.try_into().unwrap()))
    }

    pub fn read_u64(&mut self) -> Result<u64, MergeError> {
        Ok(self.read_i64()? as u64)
    }

    /// `FSImageSerialization.readString` (`DeprecatedUTF8`): 2-byte BE length + UTF-8.
    pub fn read_hadoop_string(&mut self) -> Result<String, MergeError> {
        let len = self.read_u16()? as usize;
        let bytes = self.take(len)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|e| MergeError::Other(anyhow!("invalid UTF-8 in edit log string: {e}")))
    }

    /// `WritableUtils.readVLong`: Hadoop variable-length signed long encoding.
    pub fn read_vlong(&mut self) -> Result<i64, MergeError> {
        let first = self.read_u8()? as i8;
        let len = decode_vint_size(first);
        if len == 1 {
            return Ok(first as i64);
        }
        let mut value: i64 = 0;
        for _ in 0..(len - 1) {
            let b = self.read_u8()?;
            value = (value << 8) | (b as i64);
        }
        if is_negative_vint(first) {
            value ^= -1;
        }
        Ok(value)
    }

    /// `WritableUtils.readVInt`: same encoding as `read_vlong`, truncated to i32 range.
    pub fn read_vint(&mut self) -> Result<i32, MergeError> {
        let v = self.read_vlong()?;
        if v > i32::MAX as i64 || v < i32::MIN as i64 {
            return Err(MergeError::Other(anyhow!("VInt value {v} out of i32 range")));
        }
        Ok(v as i32)
    }

    /// `Text.readString`: VInt length prefix + UTF-8 bytes.
    pub fn read_text_string(&mut self) -> Result<String, MergeError> {
        let len = self.read_vint()?;
        if len < 0 {
            return Err(MergeError::Other(anyhow!("negative Text string length {len}")));
        }
        let bytes = self.take(len as usize)?;
        String::from_utf8(bytes.to_vec())
            .map_err(|e| MergeError::Other(anyhow!("invalid UTF-8 in Text string: {e}")))
    }

    /// `PermissionStatus.readFields`: username (Text), groupname (Text),
    /// permission (`FsPermission.read`: raw big-endian short).
    pub fn read_permission_status(&mut self) -> Result<PermissionStatus, MergeError> {
        let username = self.read_text_string()?;
        let groupname = self.read_text_string()?;
        let mode = self.read_u16()?;
        Ok(PermissionStatus {
            username,
            groupname,
            mode,
        })
    }

    /// `Block.readFields`: three fixed 8-byte longs (blockId, numBytes, generationStamp).
    pub fn read_block_fixed(&mut self) -> Result<RawBlock, MergeError> {
        let id = self.read_u64()?;
        let num_bytes = self.read_u64()?;
        let genstamp = self.read_u64()?;
        Ok(RawBlock {
            id,
            num_bytes,
            genstamp,
        })
    }

    /// `FSImageSerialization.readCompactBlockArray`: VInt count, then per block:
    /// fixed blockId (8 bytes) + VLong numBytes-delta + VLong generationStamp-delta,
    /// deltas accumulating against the previous block in the array.
    pub fn read_compact_block_array(&mut self) -> Result<Vec<RawBlock>, MergeError> {
        let count = self.read_vint()?;
        if count < 0 {
            return Err(MergeError::Other(anyhow!("negative compact block array length {count}")));
        }
        let mut blocks = Vec::with_capacity(count as usize);
        let mut prev: Option<RawBlock> = None;
        for _ in 0..count {
            let id = self.read_u64()?;
            let sz_delta = self.read_vlong()?;
            let gs_delta = self.read_vlong()?;
            let prev_num_bytes = prev.as_ref().map(|b| b.num_bytes as i64).unwrap_or(0);
            let prev_genstamp = prev.as_ref().map(|b| b.genstamp as i64).unwrap_or(0);
            let block = RawBlock {
                id,
                num_bytes: (prev_num_bytes + sz_delta) as u64,
                genstamp: (prev_genstamp + gs_delta) as u64,
            };
            prev = Some(block.clone());
            blocks.push(block);
        }
        Ok(blocks)
    }

    /// `BooleanWritable` / `FSImageSerialization.readBoolean`: single byte 0/1.
    pub fn read_boolean(&mut self) -> Result<bool, MergeError> {
        Ok(self.read_u8()? != 0)
    }

    /// `BytesWritable.readFields`: i32 size + that many bytes.
    pub fn read_bytes_writable(&mut self) -> Result<Vec<u8>, MergeError> {
        let size = self.read_i32()?;
        if size < 0 {
            return Err(MergeError::Other(anyhow!("negative BytesWritable size {size}")));
        }
        Ok(self.take(size as usize)?.to_vec())
    }

    /// `ArrayWritable(DeprecatedUTF8)` / ConcatDelete src list after srcSize.
    pub fn read_hadoop_string_array(&mut self, count: i32) -> Result<Vec<String>, MergeError> {
        if count < 0 {
            return Err(MergeError::Other(anyhow!("negative string array length {count}")));
        }
        let mut out = Vec::with_capacity(count as usize);
        for _ in 0..count {
            out.push(self.read_hadoop_string()?);
        }
        Ok(out)
    }

    /// Length-delimited protobuf message (prost).
    pub fn read_delimited_proto<M: prost::Message + Default>(&mut self) -> Result<M, MergeError> {
        let mut buf = &self.data[self.pos..];
        let before = buf.len();
        let msg = M::decode_length_delimited(&mut buf).map_err(|e| {
            MergeError::Other(anyhow!("failed to decode length-delimited protobuf: {e}"))
        })?;
        self.pos += before - buf.len();
        Ok(msg)
    }

    /// `DelegationTokenIdentifier.readFields`.
    pub fn read_delegation_token_id(
        &mut self,
    ) -> Result<crate::extras::DelegationTokenId, MergeError> {
        let version = self.read_u8()?;
        if version != 0 {
            return Err(MergeError::Other(anyhow!(
                "unsupported DelegationTokenIdentifier version {version}"
            )));
        }
        Ok(crate::extras::DelegationTokenId {
            owner: self.read_text_string()?,
            renewer: self.read_text_string()?,
            real_user: self.read_text_string()?,
            issue_date: self.read_vlong()?,
            max_date: self.read_vlong()?,
            sequence_number: self.read_vint()?,
            master_key_id: self.read_vint()?,
        })
    }

    /// `CacheDirectiveInfo.read` (edit log form).
    pub fn read_cache_directive_info(
        &mut self,
    ) -> Result<crate::extras::CacheDirectiveInfo, MergeError> {
        let id = self.read_i64()?;
        let flags = self.read_i32()?;
        let path = if flags & 0x1 != 0 {
            Some(self.read_hadoop_string()?)
        } else {
            None
        };
        let replication = if flags & 0x2 != 0 {
            Some(self.read_u16()? as i16)
        } else {
            None
        };
        let pool = if flags & 0x4 != 0 {
            Some(self.read_hadoop_string()?)
        } else {
            None
        };
        let expiration_ms = if flags & 0x8 != 0 {
            Some(self.read_i64()?)
        } else {
            None
        };
        Ok(crate::extras::CacheDirectiveInfo {
            id: Some(id),
            path,
            replication,
            pool,
            expiration_ms,
        })
    }

    /// `CachePoolInfo.read` (edit log form).
    pub fn read_cache_pool_info(&mut self) -> Result<crate::extras::CachePoolInfo, MergeError> {
        let pool_name = self.read_hadoop_string()?;
        let flags = self.read_i32()?;
        let owner = if flags & 0x1 != 0 {
            Some(self.read_hadoop_string()?)
        } else {
            None
        };
        let group = if flags & 0x2 != 0 {
            Some(self.read_hadoop_string()?)
        } else {
            None
        };
        let mode = if flags & 0x4 != 0 {
            Some(self.read_u16()?)
        } else {
            None
        };
        let limit = if flags & 0x8 != 0 {
            Some(self.read_i64()?)
        } else {
            None
        };
        let max_relative_expiry = if flags & 0x10 != 0 {
            Some(self.read_i64()?)
        } else {
            None
        };
        let default_replication = if flags & 0x20 != 0 {
            Some(self.read_u16()? as i16)
        } else {
            None
        };
        Ok(crate::extras::CachePoolInfo {
            pool_name,
            owner,
            group,
            mode,
            limit,
            max_relative_expiry,
            default_replication,
        })
    }

    /// `FSImageSerialization.readErasureCodingPolicy`.
    pub fn read_erasure_coding_policy(
        &mut self,
    ) -> Result<crate::extras::ErasureCodingPolicy, MergeError> {
        let codec = self.read_hadoop_string()?;
        let data_units = self.read_i32()?;
        let parity_units = self.read_i32()?;
        let cell_size = self.read_i32()?;
        let n_extra = self.read_i32()?;
        if n_extra < 0 {
            return Err(MergeError::Other(anyhow!(
                "negative EC extra options count {n_extra}"
            )));
        }
        let mut extra_options = std::collections::HashMap::new();
        for _ in 0..n_extra {
            let k = self.read_hadoop_string()?;
            let v = self.read_hadoop_string()?;
            extra_options.insert(k, v);
        }
        Ok(crate::extras::ErasureCodingPolicy {
            codec,
            data_units,
            parity_units,
            cell_size,
            extra_options,
        })
    }
}

#[derive(Debug, Clone)]
pub struct PermissionStatus {
    pub username: String,
    pub groupname: String,
    pub mode: u16,
}

#[derive(Debug, Clone)]
pub struct RawBlock {
    pub id: u64,
    pub num_bytes: u64,
    pub genstamp: u64,
}

fn decode_vint_size(value: i8) -> i32 {
    if value >= -112 {
        1
    } else if value < -120 {
        -119 - value as i32
    } else {
        -111 - value as i32
    }
}

fn is_negative_vint(value: i8) -> bool {
    value < -120 || (-112..0).contains(&value)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_vlong_single_byte_positive() {
        let mut r = Reader::new(&[0x05]);
        assert_eq!(r.read_vlong().unwrap(), 5);
    }

    #[test]
    fn read_vlong_single_byte_negative() {
        // -100 is within [-112, 127], encoded directly as one byte.
        let mut r = Reader::new(&[(-100i8) as u8]);
        assert_eq!(r.read_vlong().unwrap(), -100);
    }

    #[test]
    fn read_vlong_two_byte_positive() {
        // 200 requires one length-indicator byte (-113) + one data byte (200).
        let mut r = Reader::new(&[(-113i8) as u8, 200]);
        assert_eq!(r.read_vlong().unwrap(), 200);
    }

    #[test]
    fn read_vlong_negative_multibyte() {
        // -200: one's complement is 199 (0xC7), header byte encodes 1 data byte, negative.
        let mut r = Reader::new(&[(-121i8) as u8, 0xC7]);
        assert_eq!(r.read_vlong().unwrap(), -200);
    }

    #[test]
    fn read_hadoop_string_roundtrip() {
        let mut bytes = vec![0x00, 0x05];
        bytes.extend_from_slice(b"hello");
        let mut r = Reader::new(&bytes);
        assert_eq!(r.read_hadoop_string().unwrap(), "hello");
    }

    #[test]
    fn read_text_string_roundtrip() {
        let mut bytes = vec![10u8]; // VInt: single byte, value 10
        bytes.extend_from_slice(b"supergroup");
        let mut r = Reader::new(&bytes);
        assert_eq!(r.read_text_string().unwrap(), "supergroup");
    }

    #[test]
    fn read_compact_block_array_applies_deltas() {
        let mut bytes = vec![2u8]; // VInt count = 2
        // block 0: id=1, numBytes=100 (vlong direct), genstamp=1000 -> needs multibyte vlong
        bytes.extend_from_slice(&1u64.to_be_bytes());
        bytes.push(100); // sz delta = 100 (single byte vlong)
        // 1000 as vlong: header -114 (2 data bytes), value 0x03E8
        bytes.push((-114i8) as u8);
        bytes.push(0x03);
        bytes.push(0xE8);
        // block 1: id=2, numBytes delta=+50 (from 100 -> 150), genstamp delta=+1 (1000->1001)
        bytes.extend_from_slice(&2u64.to_be_bytes());
        bytes.push(50);
        bytes.push(1);
        let mut r = Reader::new(&bytes);
        let blocks = r.read_compact_block_array().unwrap();
        assert_eq!(blocks.len(), 2);
        assert_eq!(blocks[0].num_bytes, 100);
        assert_eq!(blocks[0].genstamp, 1000);
        assert_eq!(blocks[1].num_bytes, 150);
        assert_eq!(blocks[1].genstamp, 1001);
    }
}
