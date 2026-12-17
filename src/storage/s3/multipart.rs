//! Multipart objects are invisible until conditional completion. A failed
//! completion never grants publication rights, even on an ambiguous response.
use super::{Connection, ConnectionError, PutResult, ReadLimitExceeded};
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart};
use sha2::{Digest, Sha256};
use std::{fs::File, os::unix::fs::FileExt};

pub(crate) const PART_BYTES: usize = 16 << 20;

impl Connection {
    pub(crate) async fn stream_digest(
        &self,
        key: &str,
        len: u64,
    ) -> Result<Option<[u8; 32]>, ConnectionError> {
        let _permit = self.request(true).await?;
        let mut response = match self
            .client
            .get_object()
            .bucket(&self.bucket)
            .key(key)
            .send()
            .await
        {
            Ok(response) => response,
            Err(e) if e.as_service_error().is_some_and(|s| s.is_no_such_key()) => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        if response.content_length() != Some(i64::try_from(len)?) {
            return Err(Box::new(ReadLimitExceeded));
        }
        let mut hash = Sha256::new();
        let mut remaining = len;
        while let Some(bytes) =
            tokio::time::timeout(self.timeout, response.body.try_next()).await??
        {
            remaining = remaining
                .checked_sub(bytes.len() as u64)
                .ok_or(ReadLimitExceeded)?;
            hash.update(&bytes);
        }
        if remaining != 0 {
            return Err("truncated reservation readback".into());
        }
        Ok(Some(hash.finalize().into()))
    }

    pub(crate) async fn multipart_pack(
        &self,
        key: &str,
        mut file: File,
        len: u64,
        expected_digest: [u8; 32],
    ) -> Result<PutResult, ConnectionError> {
        if file.metadata()?.len() != len
            || len == 0
            || len > crate::format::data_chunk::MAX_PACK_BYTES
        {
            return Err("invalid multipart pack length".into());
        }
        let _permit = self.request(true).await?;
        let upload = self
            .client
            .create_multipart_upload()
            .bucket(&self.bucket)
            .key(key)
            .content_type("application/octet-stream")
            .send()
            .await?;
        let id = upload.upload_id().ok_or("missing multipart upload ID")?;
        let result: Result<PutResult, ConnectionError> = async {
            let mut parts = Vec::new();
            let mut hash = Sha256::new();
            let mut offset = 0;
            while offset < len {
                let n = (len - offset).min(PART_BYTES as u64) as usize;
                let (source, bytes, updated) = tokio::task::spawn_blocking(move || {
                    let mut bytes = vec![0; n];
                    file.read_exact_at(&mut bytes, offset)?;
                    hash.update(&bytes);
                    Ok::<_, std::io::Error>((file, bytes, hash))
                })
                .await??;
                hash = updated;
                file = source;
                let number = i32::try_from(parts.len() + 1)?;
                let part = self
                    .client
                    .upload_part()
                    .bucket(&self.bucket)
                    .key(key)
                    .upload_id(id)
                    .part_number(number)
                    .body(bytes.into())
                    .send()
                    .await?;
                parts.push(
                    CompletedPart::builder()
                        .part_number(number)
                        .e_tag(part.e_tag().ok_or("missing multipart part ETag")?)
                        .build(),
                );
                offset += n as u64;
            }
            // Do not complete an object whose scratch file no longer matches
            // the immutable reservation that preceded the upload.
            if <[u8; 32]>::from(hash.finalize()) != expected_digest {
                return Err("multipart scratch file digest mismatch".into());
            }
            let completed = CompletedMultipartUpload::builder()
                .set_parts(Some(parts))
                .build();
            match self
                .client
                .complete_multipart_upload()
                .bucket(&self.bucket)
                .key(key)
                .upload_id(id)
                .multipart_upload(completed)
                .if_none_match("*")
                .send()
                .await
            {
                Ok(r) => Ok(PutResult::Applied(
                    r.e_tag()
                        .ok_or("missing multipart completion ETag")?
                        .to_owned(),
                )),
                Err(e)
                    if e.raw_response()
                        .is_some_and(|r| matches!(r.status().as_u16(), 409 | 412)) =>
                {
                    Ok(PutResult::Conflict)
                }
                Err(e) => Err(e.into()),
            }
        }
        .await;
        if !matches!(result, Ok(PutResult::Applied(_))) {
            let _ = self
                .client
                .abort_multipart_upload()
                .bucket(&self.bucket)
                .key(key)
                .upload_id(id)
                .send()
                .await;
        }
        result
    }
}
