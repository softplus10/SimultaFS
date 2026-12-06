use simultafs::{
    crypto::{SecretKey, encryption},
    format::namespace::*,
};
fn reference() -> Reference {
    Reference {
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
        recent: vec![[1; 16], [2; 16]],
    };
    assert!(Root::decode(&root.encode().unwrap()).is_ok());
    for root in [
        Root {
            generation: 3,
            ..root.clone()
        },
        Root {
            recent: vec![[1; 16], [1; 16]],
            ..root.clone()
        },
        Root {
            recent: vec![[0; 16], [1; 16]],
            ..root
        },
    ] {
        assert!(Root::decode(&root.encode().unwrap()).is_err());
    }
}
#[test]
fn radix_pages_validate_order_depth_reference_and_hash_path() {
    let leaf = Page::Leaf(vec![Entry {
        key: "a".into(),
        value: reference(),
    }]);
    let bytes = leaf.encode().unwrap();
    assert!(Page::decode(&bytes, &[slot(&hash("a"), 0)]).is_ok());
    assert!(Page::decode(&bytes, &[(slot(&hash("a"), 0) + 1) % 16]).is_err());
    assert!(Page::decode(&bytes, &[0; 65]).is_err());
    assert!(Page::decode(&Page::Leaf(vec![]).encode().unwrap(), &[]).is_err());
    let duplicate = Page::Leaf(vec![
        Entry {
            key: "a".into(),
            value: reference(),
        },
        Entry {
            key: "a".into(),
            value: reference(),
        },
    ]);
    assert!(Page::decode(&duplicate.encode().unwrap(), &[]).is_err());
    let branch = Page::Branch(vec![Child {
        slot: 16,
        page: reference(),
    }]);
    assert!(Page::decode(&branch.encode().unwrap(), &[]).is_err());
    let branch = Page::Branch(vec![Child {
        slot: 1,
        page: reference(),
    }]);
    assert!(Page::decode(&branch.encode().unwrap(), &[0; 64]).is_err());
}
