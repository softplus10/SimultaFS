//! Anonymous disk-backed candidate inventory. Finish LIST before issuing DELETE:
//! providers may use offset continuation tokens invalidated by deleting a page.
use super::s3::{ConnectionError, ListedObject};
use std::{
    fs::{File, OpenOptions},
    io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    os::unix::fs::OpenOptionsExt,
};
type Result<T> = std::result::Result<T, ConnectionError>;
const MAX_RECORD: usize = 64 * 1024;
pub(crate) struct SweepSpool {
    writer: BufWriter<File>,
    count: usize,
}
pub(crate) struct SweepReader {
    reader: BufReader<File>,
    remaining: usize,
}
pub(crate) fn scratch_file() -> Result<File> {
    let path = std::env::temp_dir().join(format!(
        "simultafs-scratch-{}",
        uuid::Uuid::from_bytes(crate::crypto::random_uuid()?).simple()
    ));
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)?;
    // Unlink before storing any names: cleanup is automatic on error/crash.
    std::fs::remove_file(path)?;
    Ok(file)
}
impl SweepSpool {
    pub fn new() -> Result<Self> {
        let file = scratch_file()?;
        Ok(Self {
            writer: BufWriter::with_capacity(MAX_RECORD, file),
            count: 0,
        })
    }
    pub fn push(&mut self, object: &ListedObject) -> Result<()> {
        if object.key.len() + object.etag.len() > MAX_RECORD - 16 {
            return Err("namespace sweep candidate record too large".into());
        }
        let bytes = postcard::to_allocvec(&(object.key.as_str(), object.etag.as_str()))?;
        self.writer.write_all(&(bytes.len() as u32).to_le_bytes())?;
        self.writer.write_all(&bytes)?;
        self.count = self
            .count
            .checked_add(1)
            .ok_or("namespace sweep candidate count overflow")?;
        Ok(())
    }
    pub fn finish(mut self) -> Result<SweepReader> {
        self.writer.flush()?;
        let mut file = self
            .writer
            .into_inner()
            .map_err(|error| error.into_error())?;
        file.seek(SeekFrom::Start(0))?;
        Ok(SweepReader {
            reader: BufReader::with_capacity(MAX_RECORD, file),
            remaining: self.count,
        })
    }
}
impl SweepReader {
    pub fn next(&mut self) -> Result<Option<(String, String)>> {
        if self.remaining == 0 {
            return Ok(None);
        }
        let mut size = [0; 4];
        self.reader.read_exact(&mut size)?;
        let size = u32::from_le_bytes(size) as usize;
        if size > MAX_RECORD {
            return Err("namespace sweep invalid spool record".into());
        }
        let mut bytes = vec![0; size];
        self.reader.read_exact(&mut bytes)?;
        let candidate = postcard::from_bytes(&bytes)?;
        self.remaining -= 1;
        Ok(Some(candidate))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn spool_roundtrips_private_candidates_and_removes_the_directory_entry() {
        use std::os::unix::fs::MetadataExt;
        let mut spool = SweepSpool::new().unwrap();
        assert_eq!(spool.writer.get_ref().metadata().unwrap().nlink(), 0);
        for index in 0..3 {
            spool
                .push(&ListedObject {
                    key: format!("volume/namespace/은퇴-{index}"),
                    etag: format!("\"{index}\""),
                    size: 0,
                })
                .unwrap();
        }
        let mut reader = spool.finish().unwrap();
        for index in 0..3 {
            assert_eq!(
                reader.next().unwrap(),
                Some((
                    format!("volume/namespace/은퇴-{index}"),
                    format!("\"{index}\"")
                ))
            );
        }
        assert_eq!(reader.next().unwrap(), None);
    }
    #[test]
    fn disk_full_is_reported_before_candidates_can_be_read_for_deletion() {
        let file = OpenOptions::new().write(true).open("/dev/full").unwrap();
        let mut spool = SweepSpool {
            writer: BufWriter::new(file),
            count: 0,
        };
        spool
            .push(&ListedObject {
                key: "candidate".into(),
                etag: "tag".into(),
                size: 0,
            })
            .unwrap();
        let error = match spool.finish() {
            Ok(_) => panic!("must reject failed flush"),
            Err(error) => error,
        };
        assert_eq!(
            error
                .downcast_ref::<std::io::Error>()
                .unwrap()
                .raw_os_error(),
            Some(libc::ENOSPC)
        );
    }
}
