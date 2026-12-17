use simultafs::{
    crypto::{self, SecretKey, encryption as enc, kdf, naming, objects},
    format::{
        header::{Header, NamingConfig},
        inode::*,
    },
};
fn suites() -> [u16; 2] {
    [enc::XCHACHA20_POLY1305, enc::AES256_GCM_SIV]
}
fn params() -> kdf::argon2id::Parameters {
    kdf::argon2id::Parameters {
        salt: [7; 16],
        memory_kib: 8192,
        iterations: 1,
        parallelism: 1,
    }
}
fn hex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
#[test]
fn password_change_preserves_master_and_naming_keys_and_authenticates_slot_edits() {
    for suite in suites() {
        let (header, original) =
            objects::create_header(b"old", [9; 16], &enc::algorithm(suite).unwrap(), &params())
                .unwrap();
        let slot = header.keyslots[0].id;
        let bytes = header.encode().unwrap();
        let mut next_params = params();
        next_params.salt = [8; 16];
        assert!(objects::change_key(&header, &slot, b"wrong", b"new", &next_params).is_err());
        assert!(objects::change_key(&header, &slot, b"old", b"", &next_params).is_err());
        assert_eq!(header.encode().unwrap(), bytes);
        let next = objects::change_key(&header, &slot, b"old", b"new", &next_params).unwrap();
        assert_eq!(next.filesystem_id, header.filesystem_id);
        assert_eq!(next.keyslots[0].id, slot);
        assert_ne!(next.protected.nonce, header.protected.nonce);
        assert_ne!(
            next.keyslots[0].wrapped_master_key.nonce,
            header.keyslots[0].wrapped_master_key.nonce
        );
        assert!(objects::unlock_header(&next, b"old", &slot).is_err());
        let unlocked = objects::unlock_header(&next, b"new", &slot).unwrap();
        let mut proof = enc::region(enc::algorithm(suite).unwrap()).unwrap();
        enc::seal(
            &mut proof,
            &original.master_key,
            b"unchanged master",
            b"proof",
        )
        .unwrap();
        assert_eq!(
            &**enc::open(&proof, &unlocked.master_key, b"unchanged master").unwrap(),
            b"proof"
        );
        assert_eq!(unlocked.config, original.config);
        let mut tampered = next;
        tampered.protected = header.protected.clone();
        assert!(objects::unlock_header(&tampered, b"new", &slot).is_err());
    }
}
#[test]
fn rfc4231_hmac_sha256_vector() {
    assert_eq!(
        naming::hmac_sha256::digest(&[0x0b; 20], &[b"Hi There"]).to_vec(),
        hex("b0344c61d8db38535ca8afceaf0bf12b881dc200c9833da726e9376c2e32cff7")
    );
}
#[test]
fn rfc8452_aes256_gcm_siv_empty_vector() {
    let mut key = [0; 32];
    key[0] = 1;
    let mut nonce = [0; 12];
    nonce[0] = 3;
    let mut bytes = vec![];
    enc::encrypt_in_place(
        &enc::algorithm(enc::AES256_GCM_SIV).unwrap(),
        &SecretKey::from_bytes(key),
        &nonce,
        &[],
        &mut bytes,
    )
    .unwrap();
    assert_eq!(bytes, hex("07f5f4169bbf55a8400cd47ea6fd400f"));
}
#[test]
fn suites_authenticate_ciphertext_aad_nonce_key_and_reject_resealing() {
    for id in suites() {
        let alg = enc::algorithm(id).unwrap();
        let key = SecretKey::generate().unwrap();
        let mut r = enc::region(alg.clone()).unwrap();
        enc::seal(&mut r, &key, b"aad", b"secret").unwrap();
        assert_eq!(&**enc::open(&r, &key, b"aad").unwrap(), b"secret");
        assert!(enc::seal(&mut r, &key, b"aad", b"again").is_err());
        assert!(enc::open(&r, &key, b"other").is_err());
        assert!(enc::open(&r, &SecretKey::generate().unwrap(), b"aad").is_err());
        for i in 0..r.ciphertext.len() {
            let mut c = r.clone();
            c.ciphertext[i] ^= 1;
            assert!(enc::open(&c, &key, b"aad").is_err());
        }
        let mut c = r;
        c.nonce[0] ^= 1;
        assert!(enc::open(&c, &key, b"aad").is_err());
    }
}
#[test]
fn password_header_inode_chunk_and_sharing_roundtrip_with_cow() {
    for id in suites() {
        let suite = enc::algorithm(id).unwrap();
        let root = crypto::random_array().unwrap();
        let (header, _) =
            objects::create_header(b"test password", root, &suite, &params()).unwrap();
        let header = Header::decode(&header.encode().unwrap()).unwrap();
        let unlocked =
            objects::unlock_header(&header, b"test password", &header.keyslots[0].id).unwrap();
        assert_eq!(unlocked.config.root_inode, root);
        assert!(objects::unlock_header(&header, b"wrong", &header.keyslots[0].id).is_err());
        let fs = header.filesystem_id;
        let inode_name = naming::inode(&unlocked.config.naming, &fs, &root).unwrap();
        let inode_key = SecretKey::generate().unwrap();
        let data = || DataContext {
            id: crypto::random_uuid().unwrap(),
            key: crypto::random_array().unwrap(),
        };
        let config = ChunkedContent {
            size: 11,
            extents: vec![
                ChunkSlice::whole(0, 5, [9; 16], 0, data()),
                ChunkSlice::whole(
                    5,
                    6,
                    [9; 16],
                    (5 + enc::nonce_size(&suite).unwrap() + enc::TAG_SIZE) as u64,
                    data(),
                ),
            ],
        };
        let name = uuid::Uuid::from_bytes([9; 16]).simple().to_string();
        let mut stored = Vec::new();
        for (index, plain) in [b"hello".as_slice(), b" world"].iter().enumerate() {
            let context = simultafs::format::data_chunk::RecordContext {
                filesystem_id: &fs,
                data_id: &config.extents[index].data.id,
                object_key: &name,
                offset: config.extents[index].record_offset,
            };
            stored.extend_from_slice(
                &objects::seal_record(
                    &SecretKey::from_bytes(config.extents[index].data.key),
                    &context,
                    &suite,
                    plain,
                )
                .unwrap(),
            );
        }
        let body = InodeBody {
            id: root,
            kind: FILE,
            generation: 1,
            metadata: Default::default(),
            deleted: false,
            nlink: 1,

            mutations: vec![],
            xattrs: Default::default(),
            access_acl: None,
            default_acl: None,
            writeback_receipt: None,
            content: InodeContent::Chunks(config),
            extensions: vec![],
        };
        let obj = objects::seal_inode(
            &unlocked.master_key,
            &inode_key,
            &fs,
            &inode_name,
            &suite,
            &body,
        )
        .unwrap();
        let obj = InodeObject::decode(&obj.encode().unwrap()).unwrap();
        let (reader_key, read_body) =
            objects::open_inode(&unlocked.master_key, &fs, &inode_name, &root, &obj).unwrap();
        assert_eq!(read_body, body);
        assert_eq!(
            objects::open_shared_inode(&inode_key, &fs, &inode_name, &root, &obj).unwrap(),
            body
        );
        assert!(
            objects::open_inode(&unlocked.master_key, &fs, "wrong-location", &root, &obj).is_err()
        );
        assert!(objects::open_shared_inode(&inode_key, &fs, &inode_name, &[0; 16], &obj).is_err());
        let InodeContent::Chunks(config) = &read_body.content else {
            panic!()
        };
        let mut plaintext = Vec::new();
        for piece in &config.extents {
            let reader_data_key = SecretKey::from_bytes(piece.data.key);
            let len = piece.chunk_len;
            let context = simultafs::format::data_chunk::RecordContext {
                filesystem_id: &fs,
                data_id: &piece.data.id,
                object_key: &name,
                offset: piece.record_offset,
            };
            let encoded_len = len as usize + enc::nonce_size(&suite).unwrap() + enc::TAG_SIZE;
            let start = piece.record_offset as usize;
            let bytes = &stored[start..start + encoded_len];
            plaintext.extend_from_slice(
                &objects::open_record(&reader_data_key, &context, &suite, len, bytes).unwrap(),
            );
            let swapped = simultafs::format::data_chunk::RecordContext {
                object_key: "swapped",
                ..context
            };
            assert!(objects::open_record(&reader_data_key, &swapped, &suite, len, bytes).is_err());
            assert!(
                objects::open_record(&reader_data_key, &context, &suite, len + 1, bytes).is_err()
            );
            assert!(objects::open_record(&reader_key, &context, &suite, len, bytes).is_err());
            for pos in [0, bytes.len() - 1] {
                let mut corrupt = bytes.to_vec();
                corrupt[pos] ^= 1;
                assert!(
                    objects::open_record(&reader_data_key, &context, &suite, len, &corrupt)
                        .is_err()
                );
            }
        }
        assert_eq!(plaintext, b"hello world");
        // Fresh encryption of the same inode body does not reuse nonces.
        let next = objects::seal_inode(
            &unlocked.master_key,
            &inode_key,
            &fs,
            &inode_name,
            &suite,
            &body,
        )
        .unwrap();
        assert_ne!(next.protected.nonce, obj.protected.nonce);
        assert_ne!(next.wrapped_inode_key.nonce, obj.wrapped_inode_key.nonce);
    }
}
#[test]
fn domains_and_contexts_are_distinct() {
    let fs = [1; 16];
    let key = SecretKey::from_bytes([2; 32]);
    let body = kdf::derive(&key, &fs, kdf::Purpose::InodeBody).unwrap();
    let data = kdf::derive(&key, &fs, kdf::Purpose::DataChunk).unwrap();
    let record = kdf::derive(&key, &fs, kdf::Purpose::DataRecord).unwrap();
    let index = kdf::derive(&key, &fs, kdf::Purpose::FileIndexNaming).unwrap();
    let namespace = kdf::derive(&key, &fs, kdf::Purpose::Namespace).unwrap();

    let a = enc::algorithm(1).unwrap();
    let mut r = enc::region(a).unwrap();
    enc::seal(&mut r, &body, b"", b"test").unwrap();
    assert!(enc::open(&r, &data, b"").is_err());
    assert!(enc::open(&r, &index, b"").is_err());
    assert!(enc::open(&r, &record, b"").is_err());
    assert!(enc::open(&r, &namespace, b"").is_err());
    let mut data_region = enc::region(enc::algorithm(1).unwrap()).unwrap();
    enc::seal(&mut data_region, &data, b"", b"test").unwrap();
    assert!(enc::open(&data_region, &index, b"").is_err());
    assert!(enc::open(&data_region, &record, b"").is_err());
    let cfg = NamingConfig {
        algorithm: naming::algorithm().unwrap(),
        key: [3; 32],
    };
    let name = naming::inode(&cfg, &fs, &[4; 16]).unwrap();
    assert_eq!(name.len(), 64);
    assert_eq!(name, naming::inode(&cfg, &fs, &[4; 16]).unwrap());
    assert_ne!(name, naming::chunk(&cfg, &fs, &[4; 16], 0).unwrap());
    assert_ne!(name, naming::inode(&cfg, &[2; 16], &[4; 16]).unwrap());
    assert_ne!(
        naming::chunk(&cfg, &fs, &[4; 16], 0).unwrap(),
        naming::chunk(&cfg, &fs, &[5; 16], 0).unwrap()
    );
}
#[test]
fn untrusted_resource_requests_and_unknown_suites_are_rejected() {
    let mut p = params();
    p.memory_kib = u32::MAX;
    let descriptor = simultafs::format::header::Algorithm::from_parameters(1, 1, &p).unwrap();
    assert!(kdf::argon2id::derive(b"password", &descriptor).is_err());
    assert!(enc::algorithm(999).is_err());
    let mut a = enc::algorithm(1).unwrap();
    a.parameters.push(0);
    assert!(enc::nonce_size(&a).is_err());
}

#[test]
fn independent_libsodium_and_libargon2_vectors() {
    let mut lines = include_str!("fixtures/crypto-vectors.txt")
        .lines()
        .filter(|l| !l.starts_with('#'));
    let key = SecretKey::from_bytes(std::array::from_fn(|i| i as u8));
    let nonce: Vec<u8> = (0..24).collect();
    let mut msg = b"SimultaFS independent vector".to_vec();
    enc::encrypt_in_place(
        &enc::algorithm(1).unwrap(),
        &key,
        &nonce,
        b"filesystem/object/context",
        &mut msg,
    )
    .unwrap();
    assert_eq!(msg, hex(lines.next().unwrap()));
    // Exercise the KDF output without exposing SecretKey bytes through its public API.
    let actual = kdf::argon2id::derive(b"password", &params().algorithm().unwrap()).unwrap();
    let expected = SecretKey::from_bytes(hex(lines.next().unwrap()).try_into().unwrap());
    let a = enc::algorithm(1).unwrap();
    let mut r = enc::region(a).unwrap();
    enc::seal(&mut r, &actual, b"", b"KDF known answer").unwrap();
    assert_eq!(
        &**enc::open(&r, &expected, b"").unwrap(),
        b"KDF known answer"
    );
}

#[test]
fn header_public_metadata_and_body_tampering_fail_unlock() {
    let suite = enc::algorithm(1).unwrap();
    let (header, _) = objects::create_header(b"password", [2; 16], &suite, &params()).unwrap();
    let slot = header.keyslots[0].id;
    let mut changes = Vec::new();
    let mut h = header.clone();
    h.filesystem_id[0] ^= 1;
    changes.push(h);
    let mut h = header.clone();
    h.keyslots[0].wrapped_master_key.ciphertext[0] ^= 1;
    changes.push(h);
    let mut h = header.clone();
    h.protected.ciphertext[0] ^= 1;
    changes.push(h);
    let mut h = header.clone();
    h.protected.nonce[0] ^= 1;
    changes.push(h);
    let mut h = header;
    h.keyslots[0].kdf.parameters[1] ^= 1;
    changes.push(h);
    for h in changes {
        assert!(objects::unlock_header(&h, b"password", &slot).is_err());
    }
}

#[test]
fn keyslot_lifecycle_preserves_keys_and_authenticates_the_complete_slot_list() {
    for suite in suites() {
        let algorithm = enc::algorithm(suite).unwrap();
        let (header, original) =
            objects::create_header(b"one", [9; 16], &algorithm, &params()).unwrap();
        let first = header.keyslots[0].id;
        assert_eq!(uuid::Uuid::from_bytes(first).get_version_num(), 4);
        assert_eq!(
            uuid::Uuid::from_bytes(first).get_variant(),
            uuid::Variant::RFC4122
        );
        assert!(objects::remove_key(&header, &first, b"one", &first).is_err());
        assert!(objects::add_key(&header, &first, b"wrong", b"two", &params()).is_err());
        assert!(objects::add_key(&header, &first, b"one", b"", &params()).is_err());
        let (added, second) = objects::add_key(&header, &first, b"one", b"two", &params()).unwrap();
        assert_ne!(second, first);
        assert_eq!(added.keyslots[0], header.keyslots[0]);
        assert_ne!(added.protected.nonce, header.protected.nonce);
        assert_eq!(uuid::Uuid::from_bytes(second).get_version_num(), 4);
        let mut proof = enc::region(algorithm).unwrap();
        enc::seal(&mut proof, &original.master_key, b"master", b"proof").unwrap();
        for (id, password) in [(first, b"one"), (second, b"two")] {
            let opened = objects::unlock_header(&added, password, &id).unwrap();
            assert_eq!(opened.config, original.config);
            assert_eq!(
                &**enc::open(&proof, &opened.master_key, b"master").unwrap(),
                b"proof"
            );
        }
        let changed = objects::change_key(&added, &second, b"two", b"three", &params()).unwrap();
        assert_eq!(changed.keyslots[0], header.keyslots[0]);
        assert_eq!(changed.keyslots[1].id, second);
        assert!(objects::unlock_header(&changed, b"two", &second).is_err());
        objects::unlock_header(&changed, b"three", &second).unwrap();
        assert!(objects::remove_key(&changed, &first, b"one", &first).is_err());
        assert!(objects::remove_key(&changed, &second, b"wrong", &first).is_err());
        assert!(objects::remove_key(&changed, &second, b"three", &[0; 16]).is_err());
        let removed = objects::remove_key(&changed, &second, b"three", &first).unwrap();
        assert_eq!(removed.keyslots.len(), 1);
        assert!(objects::unlock_header(&removed, b"one", &first).is_err());
        objects::unlock_header(&removed, b"three", &second).unwrap();
        let mut tampered = changed.clone();
        tampered.keyslots.remove(0);
        assert!(objects::unlock_header(&tampered, b"three", &second).is_err());
        let mut tampered = changed.clone();
        tampered.keyslots.swap(0, 1);
        assert!(objects::unlock_header(&tampered, b"one", &first).is_err());
        let mut full = header.clone();
        while full.keyslots.len() < simultafs::format::header::MAX_KEYSLOTS {
            let mut slot = header.keyslots[0].clone();
            slot.id = crypto::random_uuid().unwrap();
            full.keyslots.push(slot);
        }
        assert!(objects::add_key(&full, &first, b"one", b"extra", &params()).is_err());
    }
}

#[test]
fn packed_records_authenticate_nonce_position_data_id_name_and_length_for_both_suites() {
    use simultafs::format::data_chunk::RecordContext;
    let fs = [1; 16];
    let owner = [2; 16];
    let other = [3; 16];
    let key = SecretKey::generate().unwrap();
    for id in suites() {
        let suite = enc::algorithm(id).unwrap();
        let a = RecordContext {
            filesystem_id: &fs,
            data_id: &owner,
            object_key: "packs/object",
            offset: 0,
        };
        let first = objects::seal_record(&key, &a, &suite, b"same bytes").unwrap();
        let b = RecordContext {
            offset: first.len() as u64,
            ..a
        };
        let second = objects::seal_record(&key, &b, &suite, b"same bytes").unwrap();
        let nonce = enc::nonce_size(&suite).unwrap();
        assert_ne!(&first[..nonce], &second[..nonce]);
        assert_eq!(
            objects::open_record(&key, &a, &suite, 10, &first)
                .unwrap()
                .as_slice(),
            b"same bytes"
        );
        assert!(objects::open_record(&key, &a, &suite, 10, &second).is_err());
        assert!(objects::open_record(&key, &b, &suite, 10, &first).is_err());
        let high = RecordContext {
            offset: 1u64 << 32,
            ..a
        };
        assert!(objects::open_record(&key, &high, &suite, 10, &first).is_err());
        let large = objects::seal_record(&key, &high, &suite, b"same bytes").unwrap();
        assert!(objects::open_record(&key, &a, &suite, 10, &large).is_err());
        assert_eq!(
            objects::open_record(&key, &high, &suite, 10, &large)
                .unwrap()
                .as_slice(),
            b"same bytes"
        );
        let wrong_owner = RecordContext {
            data_id: &other,
            ..a
        };
        assert!(objects::open_record(&key, &wrong_owner, &suite, 10, &first).is_err());
        let wrong_object = RecordContext {
            object_key: "packs/different",
            ..a
        };
        assert!(objects::open_record(&key, &wrong_object, &suite, 10, &first).is_err());
        assert!(objects::open_record(&key, &a, &suite, 9, &first).is_err());
        for index in [0, nonce, first.len() - 1] {
            let mut corrupt = first.clone();
            corrupt[index] ^= 1;
            assert!(objects::open_record(&key, &a, &suite, 10, &corrupt).is_err());
        }
    }
}
