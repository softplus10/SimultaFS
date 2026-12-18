use simultafs::format::file_index::*;
fn child() -> Child {
    Child {
        first: 0,
        end: 10,
        count: 1,
        id: [1; 16],
        len: 32,
    }
}
#[test]
fn file_index_pages_validate_bounds_order_types_and_canonical_frames() {
    let page = Page::Leaf(vec![Record {
        start: 0,
        end: 10,
        value: Value::Extent {
            lifetime: Default::default(),
            object: [2; 16],
            record_offset: 0,
            chunk_offset: 0,
            chunk_len: 10,
            data: simultafs::format::inode::DataContext {
                id: [8; 16],
                key: [9; 32],
            },
        },
    }]);
    let bytes = page.encode().unwrap();
    assert_eq!(Page::decode(&bytes).unwrap(), page);
    for i in 0..bytes.len() {
        assert!(Page::decode(&bytes[..i]).is_err());
    }
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(Page::decode(&trailing).is_err());
    assert!(Page::Leaf(vec![]).encode().is_err());
    assert!(
        Page::Leaf(vec![Record {
            start: 3,
            end: 2,
            value: Value::Version(1)
        }])
        .encode()
        .is_err()
    );
    assert!(
        Page::Leaf(vec![Record {
            start: 0,
            end: 10,
            value: Value::Version(0)
        }])
        .encode()
        .is_err()
    );
    assert!(Page::Branch(vec![child(), child()]).encode().is_err());
    let mut root = Root {
        child: child(),
        height: 0,
    };
    root.validate().unwrap();
    root.height = MAX_HEIGHT + 1;
    assert!(root.validate().is_err());
    root.height = 0;
    root.height = 3;
    root.child.end = MAX_ENTRIES;
    root.child.count = 1 << 27;
    root.validate().unwrap();
    root.child.count = MAX_ENTRIES + 1;
    assert!(root.validate().is_err());
}
#[test]
fn file_index_summaries_reject_impossible_layouts_and_old_inode_v6() {
    let mut root = FileRoot {
        size: 5,
        allocated: 5,
        extents: None,
        packs: None,
        versions: None,
        flags: [0; 6],
        inline: b"hello".to_vec(),
    };
    let debug = format!("{root:?}");
    assert!(debug.contains("inline_len: 5"));
    assert!(!debug.contains("104, 101"));
    root.size = 0;
    root.allocated = 0;
    root.inline.clear();
    root.validate(1).unwrap();
    root.flags[0] = 2;
    assert!(root.validate(1).is_err());
    root.flags[0] = 0;
    root.size = 100_000;
    root.allocated = 1;
    assert!(root.validate(1).is_err());
    root.allocated = 0;
    root.validate(1).unwrap();
    let old: Vec<_> = include_str!("fixtures/inode-inline-v6.hex")
        .split_whitespace()
        .map(|s| u8::from_str_radix(s, 16).unwrap())
        .collect();
    assert!(simultafs::format::inode::InodeBody::decode(&old).is_err());
}

#[test]
fn slice_index_records_validate_source_bounds_and_reject_old_pages() {
    let slice = |chunk_offset, chunk_len| {
        Page::Leaf(vec![Record {
            start: 100,
            end: 105,
            value: Value::Extent {
                lifetime: Default::default(),
                object: [7; 16],
                record_offset: 3,
                chunk_offset,
                chunk_len,
                data: simultafs::format::inode::DataContext {
                    id: [8; 16],
                    key: [9; 32],
                },
            },
        }])
    };
    let page = slice(8, 20);
    let bytes = page.encode().unwrap();
    assert_eq!(Page::decode(&bytes).unwrap(), page);
    assert!(slice(16, 20).encode().is_err());
    assert!(slice(u32::MAX, 20).encode().is_err());
    assert!(slice(0, 0).encode().is_err());
    let mut old = bytes;
    old[8..10].copy_from_slice(&1u16.to_le_bytes());
    assert!(matches!(
        Page::decode(&old),
        Err(simultafs::format::header::FormatError::UnsupportedVersion(
            1
        ))
    ));
}

#[test]
fn record_positions_above_four_gib_roundtrip_without_truncation() {
    let mut record = Record {
        start: 0,
        end: 4096,
        value: Value::Extent {
            object: [7; 16],
            record_offset: (1 << 32) + 120,
            chunk_offset: 0,
            chunk_len: 4096,
            data: simultafs::format::inode::DataContext {
                id: [1; 16],
                key: [2; 32],
            },
            lifetime: Default::default(),
        },
    };
    let page = Page::Leaf(vec![record.clone()]);
    assert_eq!(Page::decode(&page.encode().unwrap()).unwrap(), page);
    if let Value::Extent { record_offset, .. } = &mut record.value {
        *record_offset = u64::MAX;
    }
    assert!(Page::Leaf(vec![record]).encode().is_err());
}

#[test]
fn pack_index_checks_counts_bounds_and_legacy_root_compatibility() {
    use simultafs::format::{
        gc::PackStamp,
        pack_index::{Entry, Page as PackPage},
    };
    let row = Entry {
        pack: [2; 16],
        stamp: PackStamp {
            owner: [3; 16],
            birth: 1,
        },
        slices: 2,
    };
    let page = PackPage::Leaf(vec![row.clone()]);
    let bytes = page.encode().unwrap();
    let summary = page.summary([4; 16], bytes.len() as u32).unwrap();
    assert_eq!(PackPage::decode(&bytes, &summary).unwrap(), page);
    let mut bad = summary.clone();
    bad.slices += 1;
    assert!(PackPage::decode(&bytes, &bad).is_err());
    bad = summary.clone();
    bad.first = [1; 16];
    assert!(PackPage::decode(&bytes, &bad).is_err());
    assert!(
        PackPage::Branch(vec![summary.clone(), summary.clone()])
            .encode()
            .is_err()
    );
    assert!(
        PackPage::Leaf(vec![row.clone(), row.clone()])
            .encode()
            .is_err()
    );
    assert!(
        PackPage::Leaf(vec![Entry { slices: 0, ..row }])
            .encode()
            .is_err()
    );

    // The old shape stores Option<Root> directly at the extents position.
    type Old = (u64, u64, Option<Root>, Option<Root>, [u64; 6], Vec<u8>);
    let legacy: Old = (
        4096,
        10,
        Some(Root {
            height: 0,
            child: Child {
                count: 2,
                ..child()
            },
        }),
        None,
        [0; 6],
        vec![],
    );
    let old = postcard::to_allocvec(&legacy).unwrap();
    let mut root: FileRoot = postcard::from_bytes(&old).unwrap();
    assert!(root.packs.is_none());
    assert_eq!(postcard::to_allocvec(&root).unwrap(), old);
    root.packs = Some(summary);
    root.validate(1).unwrap();
    let new = postcard::to_allocvec(&root).unwrap();
    assert!(postcard::from_bytes::<Old>(&new).is_err());
    assert_eq!(postcard::from_bytes::<FileRoot>(&new).unwrap(), root);
    root.packs.as_mut().unwrap().slices = 3;
    assert!(root.validate(1).is_err());
    root.extents = None;
    assert!(root.validate(1).is_err());
}
