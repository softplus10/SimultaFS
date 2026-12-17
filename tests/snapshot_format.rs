use simultafs::format::{
    header::{Algorithm, Extension, FormatError, SealedRegion},
    metadata::Timestamp,
    snapshot::{Catalog, CatalogObject, MAX_SNAPSHOTS, SnapshotInfo, VERSION},
};

fn info() -> SnapshotInfo {
    SnapshotInfo {
        id: [1; 16],
        name: "saved".into(),
        created: Timestamp {
            seconds: 123,
            nanos: 4,
        },
        root: [2; 16],
        generation: 0,
        tree: simultafs::format::namespace::Reference {
            attempt: None,
            epoch: 1,
            id: [4; 16],
            len: 1234,
        },
        extensions: vec![],
    }
}
fn unchecked(catalog: &Catalog) -> Vec<u8> {
    let payload = postcard::to_allocvec(catalog).unwrap();
    let mut frame = b"SMTFSSCT".to_vec();
    frame.extend_from_slice(&VERSION.to_le_bytes());
    frame.extend_from_slice(&[0, 0]);
    frame.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    frame.extend(payload);
    frame
}

#[test]
fn catalog_requires_canonical_unique_names_ids_and_bounded_entries() {
    let catalog = Catalog {
        snapshots: vec![info()],
        extensions: vec![],
    };
    let encoded = catalog.encode().unwrap();
    assert_eq!(Catalog::decode(&encoded).unwrap(), catalog);
    for end in 0..encoded.len() {
        assert!(Catalog::decode(&encoded[..end]).is_err());
    }
    for version in [1u16, 2, 3] {
        let mut old = encoded.clone();
        old[8..10].copy_from_slice(&version.to_le_bytes());
        assert_eq!(
            Catalog::decode(&old),
            Err(FormatError::UnsupportedVersion(version))
        );
    }
    let mut invalid = Vec::new();
    for name in ["", ".", "..", "bad/name", "bad\0name"] {
        let mut i = info();
        i.name = name.into();
        invalid.push(Catalog {
            snapshots: vec![i],
            extensions: vec![],
        });
    }
    let mut i = info();
    i.name = "x".repeat(256);
    invalid.push(Catalog {
        snapshots: vec![i],
        extensions: vec![],
    });
    let mut i = info();
    i.id = [0; 16];
    invalid.push(Catalog {
        snapshots: vec![i],
        extensions: vec![],
    });
    let mut i = info();
    i.root = [0; 16];
    invalid.push(Catalog {
        snapshots: vec![i],
        extensions: vec![],
    });
    let mut i = info();
    i.tree.id = [0; 16];
    invalid.push(Catalog {
        snapshots: vec![i],
        extensions: vec![],
    });
    let mut i = info();
    i.created.nanos = 1_000_000_000;
    invalid.push(Catalog {
        snapshots: vec![i],
        extensions: vec![],
    });
    let mut other = info();
    other.name = "z".into();
    invalid.push(Catalog {
        snapshots: vec![info(), other],
        extensions: vec![],
    }); // repeated ID
    let mut other = info();
    other.id = [3; 16];
    invalid.push(Catalog {
        snapshots: vec![info(), other],
        extensions: vec![],
    }); // repeated name
    invalid.push(Catalog {
        snapshots: vec![info(); MAX_SNAPSHOTS + 1],
        extensions: vec![],
    });
    for catalog in invalid {
        assert!(catalog.encode().is_err());
        assert!(Catalog::decode(&unchecked(&catalog)).is_err());
    }
}

#[test]
fn catalog_and_snapshot_info_extensions_roundtrip_and_enforce_rules() {
    let ext = Extension {
        kind: 0x8000,
        required: false,
        value: vec![1, 2, 3],
    };
    let mut entry = info();
    entry.extensions = vec![ext.clone()];
    let mut catalog = Catalog {
        snapshots: vec![entry],
        extensions: vec![Extension {
            kind: 0x8001,
            required: false,
            value: vec![4],
        }],
    };
    let encoded = catalog.encode().unwrap();
    assert_eq!(Catalog::decode(&encoded).unwrap(), catalog);

    catalog.extensions[0].required = true;
    assert_eq!(
        catalog.encode(),
        Err(FormatError::RequiredExtension(0x8001))
    );
    assert_eq!(
        Catalog::decode(&unchecked(&catalog)),
        Err(FormatError::RequiredExtension(0x8001))
    );

    catalog.extensions[0].required = false;
    catalog.snapshots[0].extensions[0].required = true;
    assert_eq!(
        catalog.encode(),
        Err(FormatError::RequiredExtension(0x8000))
    );
    assert_eq!(
        Catalog::decode(&unchecked(&catalog)),
        Err(FormatError::RequiredExtension(0x8000))
    );

    catalog.snapshots[0].extensions[0].required = false;
    catalog.extensions[0].value = vec![0; 4097];
    assert_eq!(catalog.encode(), Err(FormatError::TooLarge));
}

#[test]
fn encrypted_catalog_descriptor_binds_filesystem_location_algorithm_nonce_and_extensions() {
    let object = CatalogObject {
        protected: SealedRegion {
            algorithm: Algorithm {
                id: 1,
                parameters: vec![1],
            },
            nonce: vec![2; 24],
            ciphertext: vec![3; 32],
        },
        extensions: vec![Extension {
            kind: 0x8000,
            required: false,
            value: vec![9],
        }],
    };
    let aad = object.aad(&[1; 16], "volume/snapshots/catalog").unwrap();
    assert_ne!(
        aad,
        object.aad(&[2; 16], "volume/snapshots/catalog").unwrap()
    );
    assert_ne!(
        aad,
        object.aad(&[1; 16], "other/snapshots/catalog").unwrap()
    );
    let mut changed = object.clone();
    changed.protected.algorithm.id = 2;
    assert_ne!(
        aad,
        changed.aad(&[1; 16], "volume/snapshots/catalog").unwrap()
    );
    let mut changed = object.clone();
    changed.protected.nonce[0] ^= 1;
    assert_ne!(
        aad,
        changed.aad(&[1; 16], "volume/snapshots/catalog").unwrap()
    );
    let mut changed = object.clone();
    changed.extensions[0].value[0] ^= 1;
    assert_ne!(
        aad,
        changed.aad(&[1; 16], "volume/snapshots/catalog").unwrap()
    );
    let bytes = object.encode().unwrap();
    assert_eq!(CatalogObject::decode(&bytes).unwrap(), object);
    let mut old = bytes;
    old[8] = 1;
    assert_eq!(
        CatalogObject::decode(&old),
        Err(FormatError::UnsupportedVersion(1))
    );
    let mut req = object;
    req.extensions[0].required = true;
    assert_eq!(req.encode(), Err(FormatError::RequiredExtension(0x8000)));
}
