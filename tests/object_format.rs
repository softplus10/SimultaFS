use simultafs::{
    crypto::encryption,
    format::{
        data_chunk::DataChunkObject,
        header::{Algorithm, Extension, FormatError, SealedRegion},
        inode::*,
    },
};
fn body() -> InodeBody {
    InodeBody {
        id: [2; 16],
        kind: FILE,
        generation: 7,
        metadata: Default::default(),
        deleted: false,
        nlink: 1,

        mutations: vec![],
        xattrs: Default::default(),
        access_acl: None,
        default_acl: None,
        writeback_receipt: None,
        content: InodeContent::Inline(b"hello".to_vec()),
        extensions: vec![],
    }
}
fn chunks() -> ChunkedContent {
    ChunkedContent {
        size: 11,
        extents: vec![
            ChunkSlice::whole(0, 5, [3; 16], 0, data()),
            ChunkSlice::whole(5, 6, [3; 16], 45, data()),
        ],
    }
}
fn data() -> DataContext {
    DataContext {
        id: [8; 16],
        key: [9; 32],
    }
}
fn object() -> InodeObject {
    let region = SealedRegion {
        algorithm: Algorithm {
            id: 1,
            parameters: vec![],
        },
        nonce: vec![3; 24],
        ciphertext: vec![5; 48],
    };
    InodeObject {
        wrapped_inode_key: region.clone(),
        protected: region,
        extensions: vec![],
    }
}
fn unchecked<T: serde::Serialize>(magic: &[u8; 8], value: &T) -> Vec<u8> {
    let payload = postcard::to_allocvec(value).unwrap();
    let mut bytes = magic.to_vec();
    bytes.extend(VERSION.to_le_bytes());
    bytes.extend([0, 0]);
    bytes.extend((payload.len() as u32).to_le_bytes());
    bytes.extend(payload);
    bytes
}
#[test]
fn inline_and_chunk_extents_roundtrip_and_cow_keeps_old_body() {
    let old = body();
    let bytes = old.encode().unwrap();
    let mut next = old.clone();
    next.generation += 1;
    next.content = InodeContent::Chunks(chunks());
    assert_eq!(next.size().unwrap(), 11);
    assert_eq!(InodeBody::decode(&next.encode().unwrap()).unwrap(), next);
    assert_eq!(InodeBody::decode(&bytes).unwrap(), old);
    let InodeContent::Chunks(ref mut content) = next.content else {
        panic!()
    };
    content.extents[1] = ChunkSlice::whole(5, 3, [4; 16], 0, data());
    content.size = 8;
    assert_eq!(next.size().unwrap(), 8);
}
#[test]
fn truncation_canonical_mutations_and_version_checks() {
    for original in [body().encode().unwrap(), object().encode().unwrap()] {
        for end in 0..original.len() {
            assert!(InodeBody::decode(&original[..end]).is_err());
            assert!(InodeObject::decode(&original[..end]).is_err());
        }
        for i in 0..original.len() {
            for byte in [0, 1, 127, 255] {
                let mut b = original.clone();
                b[i] = byte;
                if let Ok(v) = InodeBody::decode(&b) {
                    assert_eq!(v.encode().unwrap(), b);
                }
                if let Ok(v) = InodeObject::decode(&b) {
                    assert_eq!(v.encode().unwrap(), b);
                }
            }
        }
    }
    let mut b = body().encode().unwrap();
    b[8..10].copy_from_slice(&1u16.to_le_bytes());
    assert_eq!(
        InodeBody::decode(&b),
        Err(FormatError::UnsupportedVersion(1))
    );
    let mut b = body().encode().unwrap();
    b[34] = 2;
    assert!(InodeBody::decode(&b).is_err());
    let mut b = body().encode().unwrap();
    b[10] = 1;
    assert!(InodeBody::decode(&b).is_err());
}
#[test]
fn slice_bounds_and_reference_limits_are_checked_on_decode_too() {
    let mut invalid = Vec::new();
    for (len, chunk_offset, chunk_len) in [
        (0, 0, 5),
        (5, 1, 5),
        (5, u32::MAX, 5),
        (
            5,
            0,
            simultafs::format::data_chunk::MAX_CHUNK_PLAINTEXT as u32 + 1,
        ),
    ] {
        let mut c = chunks();
        c.extents[0].len = len;
        c.extents[0].chunk_offset = chunk_offset;
        c.extents[0].chunk_len = chunk_len;
        invalid.push(c);
    }
    let mut c = chunks();
    c.extents[1].offset = 4;
    invalid.push(c);
    let mut c = chunks();
    c.size = 10;
    invalid.push(c);
    let mut c = chunks();
    c.extents[1].record_offset = 0;
    invalid.push(c); // contradictory object lengths
    let mut c = chunks();
    c.extents[1].offset = u64::MAX;
    invalid.push(c);
    let mut c = chunks();
    c.extents = vec![c.extents[0].clone(); MAX_CHUNK_REFERENCES + 1];
    invalid.push(c);
    for c in invalid {
        let b = InodeBody {
            content: InodeContent::Chunks(c),
            ..body()
        };
        assert!(b.encode().is_err());
        assert!(InodeBody::decode(&unchecked(b"SMTFSINB", &b)).is_err());
    }
}

#[test]
fn writeback_receipt_roundtrips_in_the_file_inode_body() {
    let mut value = body();
    value.writeback_receipt = Some([0x42; 16]);
    assert_eq!(InodeBody::decode(&value.encode().unwrap()).unwrap(), value);
    value.kind = simultafs::format::inode::DIRECTORY;
    assert!(value.encode().is_err());
    assert_eq!(
        InodeBody::decode(
            &include_str!("fixtures/inode-inline-v14.hex")
                .split_whitespace()
                .map(|byte| u8::from_str_radix(byte, 16).unwrap())
                .collect::<Vec<_>>()
        ),
        Err(FormatError::UnsupportedVersion(14))
    );
}

#[test]
fn inline_limit_kind_extensions_and_debug_redaction() {
    let mut b = body();
    b.kind = 0;
    assert!(b.encode().is_err());
    b = body();
    b.content = InodeContent::Inline(vec![0; MAX_INLINE_SIZE + 1]);
    assert!(b.encode().is_err());
    assert!(InodeBody::decode(&unchecked(b"SMTFSINB", &b)).is_err());
    b = body();
    b.extensions.push(Extension {
        kind: 0x8000,
        required: false,
        value: vec![1],
    });
    assert_eq!(InodeBody::decode(&b.encode().unwrap()).unwrap(), b);
    b.extensions[0].required = true;
    assert!(b.encode().is_err());
    assert!(!format!("{:?}", body()).contains("104, 101"));
}
#[test]
fn compact_chunk_wire_is_exact_and_borrowed() {
    for id in [encryption::XCHACHA20_POLY1305, encryption::AES256_GCM_SIV] {
        let a = encryption::algorithm(id).unwrap();
        let n = encryption::nonce_size(&a).unwrap();
        let bytes = vec![5; n + 8 * 1024 * 1024 + 16];
        let chunk = DataChunkObject::decode(&bytes, &a, 8 * 1024 * 1024).unwrap();
        assert_eq!(chunk.nonce.len(), n);
        assert_eq!(chunk.nonce.as_ptr(), bytes.as_ptr());
        assert!(DataChunkObject::decode(&bytes[..bytes.len() - 1], &a, 8 * 1024 * 1024).is_err());
        assert!(DataChunkObject::decode(&bytes, &a, 1).is_err());
        assert!(DataChunkObject::decode(&bytes, &a, 0).is_err());
    }
}
#[test]
fn inode_aad_binds_filesystem_location_and_wrapped_key() {
    let v = object();
    let aad = v.protected_aad(&[1; 16], "inode-a").unwrap();
    assert_ne!(aad, v.protected_aad(&[1; 16], "inode-b").unwrap());
    assert_ne!(aad, v.protected_aad(&[2; 16], "inode-a").unwrap());
    let mut changed = v.clone();
    changed.wrapped_inode_key.ciphertext[0] ^= 1;
    assert_ne!(aad, changed.protected_aad(&[1; 16], "inode-a").unwrap());
    let mut changed = v;
    changed.protected.ciphertext[0] ^= 1;
    assert_eq!(aad, changed.protected_aad(&[1; 16], "inode-a").unwrap());
}

#[test]
fn v16_matches_independently_encoded_fixtures_and_rejects_old_versions() {
    fn hex(s: &str) -> Vec<u8> {
        s.split_whitespace()
            .map(|v| u8::from_str_radix(v, 16).unwrap())
            .collect()
    }
    assert_eq!(
        InodeBody::decode(&hex(include_str!("fixtures/inode-chunks-v13.hex"))),
        Err(FormatError::UnsupportedVersion(13))
    );
    assert_eq!(
        InodeBody::decode(&hex(include_str!("fixtures/inode-inline-v15.hex"))),
        Err(FormatError::UnsupportedVersion(15))
    );
    assert_eq!(
        InodeObject::decode(&hex(include_str!("fixtures/inode-object-v15.hex"))),
        Err(FormatError::UnsupportedVersion(15))
    );
    assert_eq!(
        body().encode().unwrap(),
        hex(include_str!("fixtures/inode-inline-v16.hex"))
    );
    assert_eq!(
        object().encode().unwrap(),
        hex(include_str!("fixtures/inode-object-v16.hex"))
    );
    let b = InodeBody {
        content: InodeContent::Chunks(chunks()),
        ..body()
    };
    assert_eq!(
        b.encode().unwrap(),
        hex(include_str!("fixtures/inode-chunks-v16.hex"))
    );
    assert_eq!(
        InodeBody::decode(&hex(include_str!("fixtures/inode-chunks-v7.hex"))),
        Err(FormatError::UnsupportedVersion(7))
    );
    assert_eq!(
        InodeObject::decode(&hex(include_str!("fixtures/inode-object-v7.hex"))),
        Err(FormatError::UnsupportedVersion(7))
    );
    assert_eq!(
        InodeBody::decode(&hex(include_str!("fixtures/inode-chunks-v8.hex"))),
        Err(FormatError::UnsupportedVersion(8))
    );
    assert_eq!(
        InodeBody::decode(&hex(include_str!("fixtures/inode-inline-v11.hex"))),
        Err(FormatError::UnsupportedVersion(11))
    );
    assert_eq!(
        InodeObject::decode(&hex(include_str!("fixtures/inode-object-v11.hex"))),
        Err(FormatError::UnsupportedVersion(11))
    );
    assert_eq!(
        InodeBody::decode(&hex(include_str!("fixtures/inode-inline-v12.hex"))),
        Err(FormatError::UnsupportedVersion(12))
    );
    assert_eq!(
        InodeObject::decode(&hex(include_str!("fixtures/inode-object-v12.hex"))),
        Err(FormatError::UnsupportedVersion(12))
    );
    for old in [
        include_str!("fixtures/inode-inline-v9.hex"),
        include_str!("fixtures/inode-chunks-v9.hex"),
    ] {
        assert_eq!(
            InodeBody::decode(&hex(old)),
            Err(FormatError::UnsupportedVersion(9))
        );
    }
    assert_eq!(
        InodeObject::decode(&hex(include_str!("fixtures/inode-object-v9.hex"))),
        Err(FormatError::UnsupportedVersion(9))
    );
}

#[test]
fn record_context_is_validated_consistent_and_redacts_its_key() {
    let mut b = body();
    let mut c = chunks();
    c.extents[0].data.id = [0; 16];
    b.content = InodeContent::Chunks(c);
    assert!(b.encode().is_err());
    assert!(InodeBody::decode(&unchecked(b"SMTFSINB", &b)).is_err());
    let mut c = ChunkedContent {
        size: 10,
        extents: vec![
            ChunkSlice::whole(0, 5, [3; 16], 0, data()),
            ChunkSlice::whole(5, 5, [3; 16], 0, data()),
        ],
    };
    c.validate().unwrap();
    c.extents[1].data.key[0] ^= 1;
    b.content = InodeContent::Chunks(c);
    assert!(b.encode().is_err());
    assert!(InodeBody::decode(&unchecked(b"SMTFSINB", &b)).is_err());
    let debug = format!("{:?}", chunks());
    assert!(debug.contains("[REDACTED]"));
    assert!(!debug.contains("9, 9, 9"));
}

#[test]
fn previous_inode_version_is_rejected_and_lengths_need_no_file_maximum() {
    fn hex(s: &str) -> Vec<u8> {
        s.split_whitespace()
            .map(|v| u8::from_str_radix(v, 16).unwrap())
            .collect()
    }
    assert_eq!(
        InodeBody::decode(&hex(include_str!("fixtures/inode-chunks-v2.hex"))),
        Err(FormatError::UnsupportedVersion(2))
    );
    assert_eq!(
        InodeObject::decode(&hex(include_str!("fixtures/inode-object-v2.hex"))),
        Err(FormatError::UnsupportedVersion(2))
    );
    let mut content = chunks();
    content.extents = vec![ChunkSlice::whole(0, 8 * 1024 * 1024, [3; 16], 0, data())];
    content.size = 8 * 1024 * 1024;
    let b = InodeBody {
        content: InodeContent::Chunks(content),
        ..body()
    };
    assert_eq!(InodeBody::decode(&b.encode().unwrap()).unwrap(), b);
}

#[test]
fn v3_is_explicitly_rejected_after_metadata_schema_change() {
    let hex = |s: &str| {
        s.split_whitespace()
            .map(|v| u8::from_str_radix(v, 16).unwrap())
            .collect::<Vec<_>>()
    };
    assert_eq!(
        InodeBody::decode(&hex(include_str!("fixtures/inode-inline-v3.hex"))),
        Err(FormatError::UnsupportedVersion(3))
    );
    assert_eq!(
        InodeObject::decode(&hex(include_str!("fixtures/inode-object-v3.hex"))),
        Err(FormatError::UnsupportedVersion(3))
    );
}
#[test]
fn metadata_and_pre_epoch_times_roundtrip_and_are_validated() {
    use simultafs::format::metadata::{Metadata, Timestamp};
    let time = std::time::UNIX_EPOCH - std::time::Duration::new(5, 123);
    let ts = Timestamp::from_system_time(time).unwrap();
    assert_eq!(ts.to_system_time().unwrap(), time);
    let mut b = body();
    b.metadata = Metadata::new(1000, 2000, 0o640);
    b.metadata.mtime = ts;
    assert_eq!(InodeBody::decode(&b.encode().unwrap()).unwrap(), b);
    b.metadata.mode = 0o10000;
    assert!(b.encode().is_err());
    b.metadata.mode = 0o600;
    b.metadata.atime.nanos = 1_000_000_000;
    assert!(b.encode().is_err());
}

#[test]
fn previous_inode_schema_is_rejected() {
    let old = include_str!("fixtures/inode-inline-v4.hex")
        .split_whitespace()
        .map(|v| u8::from_str_radix(v, 16).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        InodeBody::decode(&old),
        Err(FormatError::UnsupportedVersion(4))
    );
    let old = include_str!("fixtures/inode-object-v4.hex")
        .split_whitespace()
        .map(|v| u8::from_str_radix(v, 16).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(
        InodeObject::decode(&old),
        Err(FormatError::UnsupportedVersion(4))
    );
}

#[test]
fn sparse_gaps_and_partial_object_references_roundtrip() {
    let mut c = chunks();
    c.size = 1112;
    c.extents[0].offset = 100;
    c.extents[1].offset = 1105;
    c.extents[1].chunk_offset = 2;
    c.extents[1].chunk_len = 10;
    let b = InodeBody {
        content: InodeContent::Chunks(c.clone()),
        ..body()
    };
    assert_eq!(InodeBody::decode(&b.encode().unwrap()).unwrap(), b);
    c.extents.clear();
    c.size = 1 << 40;
    assert!(c.validate().is_ok());
    c.size = u64::MAX;
    assert!(c.validate().is_err());
}

#[test]
fn inline_user_attributes_have_a_stable_tag_and_reject_unknown_storage() {
    let attrs = UserXattrs::Inline([(b"user.x".to_vec(), vec![0xff])].into());
    let mut wire = postcard::to_allocvec(&attrs).unwrap();
    assert_eq!(wire, b"\x00\x01\x06user.x\x01\xff");
    wire[0] = 1;
    assert!(postcard::from_bytes::<UserXattrs>(&wire).is_err());
}
