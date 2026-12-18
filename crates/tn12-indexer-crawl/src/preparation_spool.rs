//! Private, disposable preparation storage. Canonical progress lives only in PostgreSQL.
use anyhow::{ensure, Context, Result};
use serde::{de::DeserializeOwned, Serialize};
use serde_json::Value;
use std::{
    fs::File,
    io::{Seek, SeekFrom, Write},
    os::unix::fs::FileExt,
    sync::atomic::{AtomicU64, Ordering},
};

// PostgreSQL caps evidence itself at 8 MiB; allow bounded record-envelope overhead.
pub const RECORD_BYTES: usize = 8 * 1024 * 1024 + 64 * 1024;
const DISK_BYTES: u64 = 2 * 1024 * 1024 * 1024;
static USED: AtomicU64 = AtomicU64::new(0);

#[derive(Clone, Copy)]
pub(crate) struct Record {
    offset: u64,
    length: u32,
}

pub(crate) struct Records {
    file: File,
    bytes: u64,
}
impl Records {
    pub fn new() -> Result<Self> {
        let file = match std::env::var_os("SHADOW_SPOOL_DIR") {
            Some(path) => tempfile::tempfile_in(path),
            None => tempfile::tempfile(),
        }
        .context("open private preparation spool")?;
        Ok(Self { file, bytes: 0 })
    }
    pub fn append<T: Serialize>(&mut self, value: &T) -> Result<Record> {
        struct Limited(Vec<u8>);
        impl Write for Limited {
            fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
                if b.len() > RECORD_BYTES.saturating_sub(self.0.len()) {
                    return Err(std::io::Error::other(
                        "preparation record exceeds byte budget",
                    ));
                }
                self.0.extend_from_slice(b);
                Ok(b.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let mut encoded = Limited(Vec::new());
        serde_json::to_writer(&mut encoded, value)?;
        let n = encoded.0.len() as u64 + 4;
        USED.fetch_update(Ordering::AcqRel, Ordering::Acquire, |old| {
            old.checked_add(n).filter(|v| *v <= DISK_BYTES)
        })
        .map_err(|_| anyhow::anyhow!("preparation disk quota exhausted"))?;
        let record = Record {
            offset: self.bytes + 4,
            length: encoded.0.len() as u32,
        };
        // Charge even a failed partial write until the whole file is dropped.
        self.bytes += n;
        self.file.seek(SeekFrom::Start(record.offset - 4))?;
        self.file.write_all(&record.length.to_le_bytes())?;
        self.file.write_all(&encoded.0)?;
        Ok(record)
    }
    pub fn read<T: DeserializeOwned>(&self, record: Record) -> Result<T> {
        ensure!(
            record.length as usize <= RECORD_BYTES
                && record.offset >= 4
                && record
                    .offset
                    .checked_add(record.length as u64)
                    .is_some_and(|end| end <= self.bytes),
            "invalid preparation record"
        );
        let mut bytes = vec![0; record.length as usize];
        self.file.read_exact_at(&mut bytes, record.offset)?;
        Ok(serde_json::from_slice(&bytes)?)
    }
}
impl Drop for Records {
    fn drop(&mut self) {
        USED.fetch_sub(self.bytes, Ordering::AcqRel);
    }
}

/// Apply steps only; removal/anchor steps remain in the small plan prefix.
pub struct StepSpool {
    records: Records,
    count: usize,
}
impl StepSpool {
    pub fn new() -> Result<Self> {
        Ok(Self {
            records: Records::new()?,
            count: 0,
        })
    }
    pub fn push(&mut self, value: &Value) -> Result<()> {
        self.records.append(value)?;
        self.count += 1;
        Ok(())
    }
    pub fn len(&self) -> usize {
        self.count
    }
    pub fn is_empty(&self) -> bool {
        self.count == 0
    }
    pub fn pages(&self) -> Pages<'_> {
        Pages {
            spool: self,
            offset: 0,
            count: 0,
        }
    }
}
pub struct Pages<'a> {
    spool: &'a StepSpool,
    offset: u64,
    count: usize,
}
impl Iterator for Pages<'_> {
    type Item = Result<Value>;
    fn next(&mut self) -> Option<Self::Item> {
        if self.count == self.spool.count {
            return None;
        }
        let result = (|| {
            let mut rows = Vec::new();
            let mut bytes = 0usize;
            while self.count < self.spool.count && rows.len() < 128 {
                let mut prefix = [0; 4];
                self.spool
                    .records
                    .file
                    .read_exact_at(&mut prefix, self.offset)?;
                let length = u32::from_le_bytes(prefix);
                ensure!(
                    length as usize <= RECORD_BYTES,
                    "invalid preparation record length"
                );
                if !rows.is_empty() && bytes + length as usize > 1024 * 1024 {
                    break;
                }
                rows.push(self.spool.records.read::<Value>(Record {
                    offset: self.offset + 4,
                    length,
                })?);
                bytes += length as usize;
                self.offset += 4 + length as u64;
                self.count += 1;
            }
            Ok(Value::Array(rows))
        })();
        if result.is_err() {
            self.count = self.spool.count;
        }
        Some(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    #[test]
    fn pages_preserve_order_and_bound_payload_and_count() {
        let mut spool = StepSpool::new().unwrap();
        for id in 0..400 {
            spool
                .push(&json!({"kind":"apply","evidence":{"id":id,"payload":"a".repeat(9000)}}))
                .unwrap();
        }
        let mut ids = Vec::new();
        for page in spool.pages() {
            let page = page.unwrap();
            let rows = page.as_array().unwrap();
            assert!(rows.len() <= 128);
            assert!(serde_json::to_vec(&page).unwrap().len() < 1024 * 1024 + 128);
            ids.extend(rows.iter().map(|r| r["evidence"]["id"].as_u64().unwrap()));
        }
        assert_eq!(ids, (0..400).collect::<Vec<_>>());
        assert_eq!(
            spool
                .pages()
                .map(|p| p.unwrap().as_array().unwrap().len())
                .sum::<usize>(),
            400
        );
    }
    #[test]
    fn independent_page_readers_do_not_share_seek_position() {
        let mut spool = StepSpool::new().unwrap();
        for id in 0..400 {
            spool
                .push(&json!({"kind":"apply","evidence":{"id":id,"padding":"a".repeat(9000)}}))
                .unwrap();
        }
        std::thread::scope(|scope| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        let mut ids = Vec::new();
                        for page in spool.pages() {
                            ids.extend(
                                page.unwrap()
                                    .as_array()
                                    .unwrap()
                                    .iter()
                                    .map(|r| r["evidence"]["id"].as_u64().unwrap()),
                            );
                            std::thread::yield_now();
                        }
                        assert_eq!(ids, (0..400).collect::<Vec<_>>());
                    })
                })
                .collect();
            for handle in handles {
                handle.join().unwrap();
            }
        });
    }
    #[test]
    fn oversized_record_fails_without_charging_disk_or_corrupting_prior_data() {
        let mut records = Records::new().unwrap();
        let r = records.append(&json!({"ok":true})).unwrap();
        let before = records.bytes;
        assert!(records.append(&"x".repeat(RECORD_BYTES)).is_err());
        assert_eq!(records.bytes, before);
        assert_eq!(records.read::<Value>(r).unwrap(), json!({"ok":true}));
    }
    #[test]
    fn spool_is_unlinked_and_corrupt_lengths_are_rejected() {
        use std::os::unix::fs::MetadataExt;
        let mut spool = StepSpool::new().unwrap();
        spool.push(&json!({"kind":"apply"})).unwrap();
        assert_eq!(spool.records.file.metadata().unwrap().nlink(), 0);
        spool.records.file.seek(SeekFrom::Start(0)).unwrap();
        spool
            .records
            .file
            .write_all(&u32::MAX.to_le_bytes())
            .unwrap();
        assert!(spool.pages().next().unwrap().is_err());
    }
}
