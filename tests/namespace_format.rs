use simultafs::{
    crypto::{SecretKey, encryption},
    format::namespace::*,
};
fn reference() -> Reference {
    Reference {
        attempt: None,
        epoch: 1,
        id: [1; 16],
        len: 32,
    }
}
#[test]
fn namespace_envelopes_authenticate_context_and_reject_tampering() {
    let key = SecretKey::from_bytes([7; 32]);
    let algorithm = encryption::algorithm(1).unwrap();
    let plain = Root {
        generation: 0,
        tree: None,
        recent: vec![],
        gc: Default::default(),
        flock_leases: Vec::new(),
    }
    .encode()
    .unwrap();
    let encoded = seal(&key, &[2; 16], "v/namespace/root", &algorithm, &plain, true).unwrap();
    assert_eq!(
        open(&key, &[2; 16], "v/namespace/root", &encoded, true)
            .unwrap()
            .as_slice(),
        plain
    );
    assert!(open(&key, &[3; 16], "v/namespace/root", &encoded, true).is_err());
    assert!(open(&key, &[2; 16], "other/namespace/root", &encoded, true).is_err());
    assert!(open(&key, &[2; 16], "v/namespace/root", &encoded, false).is_err());
    for end in 0..encoded.len() {
        assert!(open(&key, &[2; 16], "v/namespace/root", &encoded[..end], true).is_err());
    }
    let mut corrupt = encoded;
    let last = corrupt.len() - 1;
    corrupt[last] ^= 1;
    assert!(open(&key, &[2; 16], "v/namespace/root", &corrupt, true).is_err());
}
#[test]
fn root_history_is_bounded_unique_and_matches_generation() {
    let root = Root {
        generation: 2,
        tree: Some(reference()),
        recent: vec![(1, [1; 16]), (1, [2; 16])],
        gc: Default::default(),
        flock_leases: Vec::new(),
    };
    assert!(Root::decode(&root.encode().unwrap()).is_ok());
    for root in [
        Root {
            generation: 3,
            ..root.clone()
        },
        Root {
            recent: vec![(1, [1; 16]), (1, [1; 16])],
            ..root.clone()
        },
        Root {
            recent: vec![(1, [0; 16]), (1, [1; 16])],
            ..root
        },
    ] {
        assert!(Root::decode(&root.encode().unwrap()).is_err());
    }
}
#[test]
fn btree_pages_validate_order_height_reference_and_child_bounds() {
    let leaf = Page::Leaf(vec![Entry {
        key: "a".into(),
        value: reference(),
        inline: Vec::new(),
    }]);
    let bytes = leaf.encode().unwrap();
    let child = Child {
        first: "a".into(),
        last: "a".into(),
        height: 0,
        page: reference(),
    };
    assert!(Page::decode(&bytes, &child.context()).is_ok());
    let wrong = Child {
        first: "b".into(),
        last: "b".into(),
        ..child
    };
    assert!(Page::decode(&bytes, &wrong.context()).is_err());
    assert!(Page::decode(&bytes, &[0; 65]).is_err());
    assert!(Page::decode(&Page::Leaf(vec![]).encode().unwrap(), &[]).is_err());
    let duplicate = Page::Leaf(vec![
        Entry {
            key: "a".into(),
            value: reference(),
            inline: Vec::new(),
        },
        Entry {
            key: "a".into(),
            value: reference(),
            inline: Vec::new(),
        },
    ]);
    assert!(Page::decode(&duplicate.encode().unwrap(), &[]).is_err());
    let branch = Page::Branch(vec![Child {
        first: "z".into(),
        last: "a".into(),
        height: 0,
        page: reference(),
    }]);
    assert!(Page::decode(&branch.encode().unwrap(), &[]).is_err());
    let branch = Page::Branch(vec![Child {
        first: "a".into(),
        last: "b".into(),
        height: MAX_DEPTH as u8,
        page: reference(),
    }]);
    assert!(Page::decode(&branch.encode().unwrap(), &[0; 64]).is_err());
}

use simultafs::format::{header::FormatError, namespace};

fn entry() -> Entry {
    Entry {
        key: "inode-key".into(),
        value: Reference {
            attempt: None,
            epoch: 1,
            id: [1; 16],
            len: 3,
        },
        inline: vec![1, 2, 3],
    }
}

#[test]
fn bundled_leaves_validate_bytes_lengths_paths_and_versions() {
    let bytes = Page::Leaf(vec![entry()]).encode().unwrap();
    let Page::Leaf(entries) = Page::decode(&bytes, &[]).unwrap() else {
        panic!()
    };
    assert_eq!(entries[0].inline, vec![1, 2, 3]);
    let mut bad = entry();
    bad.inline.pop();
    assert!(Page::decode(&Page::Leaf(vec![bad]).encode().unwrap(), &[]).is_err());
    let mut bad = entry();
    bad.inline = vec![1; namespace::MAX_INLINE + 1];
    bad.value.len = bad.inline.len() as u32;
    assert!(Page::decode(&Page::Leaf(vec![bad]).encode().unwrap(), &[]).is_err());
    let wrong = Child {
        first: "other".into(),
        last: "other".into(),
        height: 0,
        page: reference(),
    };
    assert!(Page::decode(&bytes, &wrong.context()).is_err());
    let mut old = bytes;
    old[8..10].copy_from_slice(&1u16.to_le_bytes());
    assert!(matches!(
        Page::decode(&old, &[]),
        Err(FormatError::UnsupportedVersion(1))
    ));
}

#[test]
fn rejects_older_namespace_versions_before_reading_canonical_values() {
    let root = Root {
        generation: 0,
        tree: None,
        recent: vec![],
        gc: Default::default(),
        flock_leases: Vec::new(),
    };
    for version in 1..simultafs::format::namespace::VERSION {
        let mut bytes = root.encode().unwrap();
        bytes[8..10].copy_from_slice(&version.to_le_bytes());
        assert!(
            matches!(Root::decode(&bytes),Err(FormatError::UnsupportedVersion(v)) if v==version)
        );
    }
}

#[test]
fn gc_control_rejects_invalid_floors_and_checkpoints() {
    use simultafs::format::gc::{GcRoot, State};
    for gc in [
        GcRoot {
            cleaned: 1,
            ..Default::default()
        },
        GcRoot {
            applied: 1,
            cleaned: 1,
            ..Default::default()
        },
        GcRoot {
            installed: Some(Reference {
                id: [0; 16],
                ..reference()
            }),
            ..Default::default()
        },
    ] {
        assert!(gc.validate().is_err());
    }
    for gc in [
        State {
            current_epoch: 2,
            closed_epoch: 2,
            ..Default::default()
        },
        State {
            current_epoch: 4,
            closed_epoch: 1,
            ..Default::default()
        },
        State {
            floor: 2,
            ..Default::default()
        },
        State {
            scanning: Some(simultafs::format::namespace::Reference {
                attempt: None,
                epoch: 1,
                id: [0; 16],
                len: 1,
            }),
            ..Default::default()
        },
    ] {
        let root = Root {
            generation: 1,
            tree: None,
            recent: vec![(1, [1; 16])],
            gc,
            flock_leases: Vec::new(),
        };
        assert!(Root::decode(&root.encode().unwrap()).is_err());
    }
}

#[test]
fn shared_tree_branches_accept_128_children_and_reject_namespace_v4() {
    let children = (0..FANOUT)
        .map(|i| Child {
            first: format!("k{i:04}"),
            last: format!("k{i:04}"),
            height: 0,
            page: Reference {
                attempt: None,
                epoch: 1,
                id: [(i + 1) as u8; 16],
                len: 32,
            },
        })
        .collect();
    let mut bytes = Page::Branch(children).encode().unwrap();
    assert!(Page::decode(&bytes, &[]).is_ok());
    bytes[8..10].copy_from_slice(&4_u16.to_le_bytes());
    assert!(Page::decode(&bytes, &[]).is_err());
}

#[test]
fn larger_embedded_revisions_roundtrip_and_reject_namespace_v5() {
    for len in [2049, 4096] {
        let mut value = entry();
        value.inline = vec![7; len];
        value.value.len = len as u32;
        let mut bytes = Page::Leaf(vec![value.clone()]).encode().unwrap();
        let Page::Leaf(values) = Page::decode(&bytes, &[]).unwrap() else {
            panic!()
        };
        assert_eq!(values, vec![value]);
        bytes[8..10].copy_from_slice(&5_u16.to_le_bytes());
        assert!(matches!(
            Page::decode(&bytes, &[]),
            Err(FormatError::UnsupportedVersion(5))
        ));
    }
}

#[test]
fn embedded_byte_codec_preserves_sequence_wire_bytes_in_both_directions() {
    #[derive(serde::Serialize, serde::Deserialize)]
    struct SequenceEntry {
        key: String,
        value: Reference,
        inline: Vec<u8>,
    }
    for len in [0, 1, 127, 128, 2048, 2049, namespace::MAX_INLINE] {
        let value = Entry {
            key: "key".into(),
            value: Reference {
                attempt: None,
                epoch: 1,
                id: [1; 16],
                len: len as u32,
            },
            inline: (0..len).map(|i| (i % 256) as u8).collect(),
        };
        let sequence = SequenceEntry {
            key: value.key.clone(),
            value: value.value.clone(),
            inline: value.inline.clone(),
        };
        let old = postcard::to_allocvec(&sequence).unwrap();
        let bytes = postcard::to_allocvec(&value).unwrap();
        assert_eq!(old, bytes);
        assert_eq!(postcard::from_bytes::<Entry>(&old).unwrap(), value);
        assert_eq!(
            postcard::from_bytes::<SequenceEntry>(&bytes)
                .unwrap()
                .inline,
            value.inline
        );
    }
}
