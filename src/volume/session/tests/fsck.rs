use super::*;
use crate::{
    format::{
        directory::Entry,
        inode::{self, DIRECTORY, FILE},
    },
    volume::{FsckOptions, GcOptions, SnapshotOptions},
};

async fn make_volume(server: &Server) -> Arc<Volume> {
    Volume::format(
        Connection::test_client(&server.endpoint),
        "fsck/".into(),
        b"fsck-pass",
        WriterPolicy {
            chunk_size: 128 * 1024,
            parallelism: 2,
            ..WriterPolicy::default()
        },
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn clean_volume_passes_fsck_and_repair_requires_offline_flag() {
    let server = Server::new();
    let v = make_volume(&server).await;
    let dir = v.create(v.root, "sub", DIRECTORY).await.unwrap();
    let file = v.create(dir.body.id, "hello.txt", FILE).await.unwrap();
    let mut f = v.file(file, &server.cache).unwrap();
    f.write(0, b"hello world").await.unwrap();
    f.commit().await.unwrap();
    drop(f);

    // repair without offline is rejected.
    assert!(matches!(
        v.fsck(FsckOptions {
            offline: false,
            repair: true,
            ..Default::default()
        })
        .await,
        Err(Error::Invalid)
    ));

    let report = v.fsck(FsckOptions::default()).await.unwrap();
    assert!(report.is_clean(), "{report:?}");
    assert_eq!(report.checked_inodes, 3);
    assert_eq!(report.repaired_directories, 0);
    assert_eq!(report.repaired_inodes, 0);
}

#[tokio::test]
async fn interrupted_rmdir_blocks_gc_until_fsck_repair_removes_deleted_dir_entry() {
    let server = Server::new();
    let v = make_volume(&server).await;
    let sub = v.create(v.root, "doomed", DIRECTORY).await.unwrap();

    // Simulate a crash between step 1 (retire child directory) and step 2
    // (remove directory entry from parent).
    let mut doomed = v.load(sub.body.id).await.unwrap();
    doomed.body.deleted = true;
    doomed.body.nlink = 0;
    doomed.body.generation += 1;
    v.publish(&doomed, &doomed.body, Some(&doomed.etag))
        .await
        .unwrap();

    // Before repair, offline GC aborts with Invalid.
    assert!(matches!(
        v.collect_garbage(GcOptions::default()).await,
        Err(Error::Invalid)
    ));
    // Capture is intentionally scan-free; checking a saved tree remains explicit.
    let saved = v
        .create_snapshot("before-fsck", SnapshotOptions::default())
        .await
        .unwrap();
    assert!(v.open_snapshot(saved.id).await.is_ok());
    v.delete_snapshot(saved.id, SnapshotOptions::default())
        .await
        .unwrap();

    // Read-only check detects the deleted directory entry without mutating S3.
    let before = server.state.objects.lock().unwrap().clone();
    let check = v.fsck(FsckOptions::default()).await.unwrap();
    assert_eq!(check.deleted_dir_entries, 1);
    assert_eq!(check.nlink_mismatches, 1); // root nlink was 3, expected 2 after removing doomed
    assert_eq!(check.repaired_directories, 0);
    assert!(
        fixture::without_reader_registration(server.state.objects.lock().unwrap().clone())
            == fixture::without_reader_registration(before),
        "read-only fsck must leave every content object unchanged"
    );

    // Offline repair removes the stale entry and fixes root's nlink.
    let repaired = v
        .fsck(FsckOptions {
            offline: true,
            repair: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(repaired.deleted_dir_entries, 1);
    assert_eq!(repaired.repaired_directories, 1);
    assert!(v.lookup(v.root, "doomed").await.unwrap().is_none());
    assert_eq!(v.load(v.root).await.unwrap().body.nlink, 2);

    // Post-repair: fsck is clean, GC reclaims the retired directory, and snapshots work.
    assert!(v.fsck(FsckOptions::default()).await.unwrap().is_clean());
    let gc = v
        .collect_garbage(GcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(gc.deleted_objects, 1);
    v.create_snapshot(
        "after-fsck",
        SnapshotOptions {
            offline: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn interrupted_cross_dir_rename_dag_blocks_gc_until_fsck_repair_removes_duplicate_link() {
    let server = Server::new();
    let v = make_volume(&server).await;
    let dir_a = v.create(v.root, "a", DIRECTORY).await.unwrap();
    let dir_b = v.create(v.root, "b", DIRECTORY).await.unwrap();
    let moved = v.create(dir_a.body.id, "child", DIRECTORY).await.unwrap();
    let file = v.create(moved.body.id, "keep.txt", FILE).await.unwrap();
    let mut f = v.file(file, &server.cache).unwrap();
    f.write(0, b"precious").await.unwrap();
    f.commit().await.unwrap();
    drop(f);

    // Simulate crash between destination-first add in `b` and removal from `a`:
    // both `a/child` and `b/child` now reference the same directory inode.
    let mut b_loaded = v.load(dir_b.body.id).await.unwrap();
    let mut b_dir = v.directory(&b_loaded).await.unwrap();
    b_dir.entries.push(Entry {
        name: "child".into(),
        id: moved.body.id,
        kind: DIRECTORY,
    });
    b_loaded.body.content = v.build_directory(&b_loaded, &b_dir).await.unwrap();
    b_loaded.body.nlink = 3;
    b_loaded.body.generation += 1;
    v.publish(&b_loaded, &b_loaded.body, Some(&b_loaded.etag))
        .await
        .unwrap();

    // GC rejects the doubly-linked directory.
    assert!(matches!(
        v.collect_garbage(GcOptions::default()).await,
        Err(Error::Invalid)
    ));

    let repaired = v
        .fsck(FsckOptions {
            offline: true,
            repair: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(repaired.duplicate_dir_links, 1);
    assert_eq!(repaired.repaired_directories, 1);

    // BFS keeps `a/child` (lexicographically first) and removes duplicate `b/child`.
    assert!(v.lookup(dir_a.body.id, "child").await.unwrap().is_some());
    assert!(v.lookup(dir_b.body.id, "child").await.unwrap().is_none());
    assert_eq!(v.load(dir_b.body.id).await.unwrap().body.nlink, 2);

    // File data inside the directory remains intact and GC now succeeds.
    let keep = v.lookup(moved.body.id, "keep.txt").await.unwrap().unwrap();
    let mut f = v
        .file(v.load(keep.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(f.read(0, 8).await.unwrap(), b"precious");
    drop(f);
    assert!(v.fsck(FsckOptions::default()).await.unwrap().is_clean());
    v.collect_garbage(GcOptions {
        delete: true,
        ..Default::default()
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn repairs_directory_and_indexed_file_nlinks() {
    let server = Server::new();
    let (v, indexed_id) = super::scaling::large(&server).await;

    // Link the large indexed file into root twice, then drift its nlink to 99.
    v.edit_entry(
        v.root,
        "big-1",
        None,
        Some(Entry {
            name: "big-1".into(),
            id: indexed_id,
            kind: FILE,
        }),
    )
    .await
    .unwrap();
    v.edit_entry(
        v.root,
        "big-2",
        None,
        Some(Entry {
            name: "big-2".into(),
            id: indexed_id,
            kind: FILE,
        }),
    )
    .await
    .unwrap();
    let mut big = v.load(indexed_id).await.unwrap();
    assert!(matches!(big.body.content, inode::InodeContent::Indexed(_)));
    big.body.nlink = 99;
    big.body.generation += 1;
    v.publish(&big, &big.body, Some(&big.etag)).await.unwrap();

    // Add a dangling entry pointing to a nonexistent inode.
    let mut root = v.load(v.root).await.unwrap();
    let mut root_dir = v.directory(&root).await.unwrap();
    root_dir.entries.push(Entry {
        name: "ghost".into(),
        id: [0xee; 16],
        kind: FILE,
    });
    root_dir.entries.sort_by(|a, b| a.name.cmp(&b.name));
    root.body.content = v.build_directory(&root, &root_dir).await.unwrap();
    root.body.generation += 1;
    v.publish(&root, &root.body, Some(&root.etag))
        .await
        .unwrap();

    let report = v
        .fsck(FsckOptions {
            offline: true,
            repair: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(report.missing_entries, 1);
    assert_eq!(report.nlink_mismatches, 1);
    assert_eq!(report.repaired_directories, 1);
    assert_eq!(report.repaired_inodes, 1);
    assert!(report.unrepairable_issues.is_empty());

    assert!(v.lookup(v.root, "ghost").await.unwrap().is_none());
    let big_after = v.load(indexed_id).await.unwrap();
    // `scaling::large` links the file once, plus `big-1` and `big-2` = 3 links.
    assert_eq!(big_after.body.nlink, 3);
    assert!(matches!(
        big_after.body.content,
        inode::InodeContent::Indexed(_)
    ));

    // Verify the indexed file is still fully readable and passes GC.
    let mut f = v.file(big_after, &server.cache).unwrap();
    assert_eq!(f.read(0, 128).await.unwrap(), vec![0u8; 128]);
    drop(f);
    assert!(v.fsck(FsckOptions::default()).await.unwrap().is_clean());
    v.collect_garbage(GcOptions {
        delete: true,
        ..Default::default()
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn fsck_reports_missing_data_pack_without_blocking_nlink_repair() {
    let server = Server::new();
    let v = make_volume(&server).await;
    let file = v.create(v.root, "data.bin", FILE).await.unwrap();
    let file_id = file.body.id;
    let mut f = v.file(file, &server.cache).unwrap();
    f.write(0, &vec![7u8; 200_000]).await.unwrap();
    f.commit().await.unwrap();
    drop(f);

    // Delete the backing data pack directly from S3 to simulate storage loss.
    let pack_key = server
        .state
        .objects
        .lock()
        .unwrap()
        .keys()
        .find(|k| k.starts_with("fsck/packs/"))
        .unwrap()
        .clone();
    server.state.objects.lock().unwrap().remove(&pack_key);

    let report = v.fsck(FsckOptions::default()).await.unwrap();
    assert_eq!(report.unrepairable_issues.len(), 1);
    assert!(report.unrepairable_issues[0].contains(&pack_key));
    assert!(!report.is_clean());

    // A data error does not hide namespace links. Repair metadata without
    // dropping the file's content or silently truncating its size.
    let loaded = v.load(file_id).await.unwrap();
    let mut body = loaded.body.clone();
    body.nlink = 99;
    body.generation += 1;
    v.publish(&loaded, &body, Some(&loaded.etag)).await.unwrap();
    let repaired = v
        .fsck(FsckOptions {
            offline: true,
            repair: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert_eq!(repaired.unrepairable_issues.len(), 1);
    assert_eq!(repaired.repaired_inodes, 1);
    let after = v.load(file_id).await.unwrap();
    assert_eq!(after.body.nlink, 1);
    assert_eq!(after.body.size().unwrap(), 200_000);
    assert!(matches!(after.body.content, inode::InodeContent::Chunks(_)));
}

#[tokio::test]
async fn unreadable_inode_preserves_parent_nlink() {
    let server = Server::new();
    let v = make_volume(&server).await;
    let sub = v.create(v.root, "sub", DIRECTORY).await.unwrap();
    // Corrupt the canonical revision (both bundled and external forms), not
    // just the healthy bundle's redundant external copy.
    let key = v.inode_name(&sub.body.id).unwrap();
    let mut stored = v
        .store
        .get(&key, inode::MAX_INODE_SIZE)
        .await
        .unwrap()
        .unwrap();
    stored.bytes[0] ^= 1;
    v.store
        .put(&key, stored.bytes, Some(&stored.etag))
        .await
        .unwrap();
    assert_eq!(v.load(v.root).await.unwrap().body.nlink, 3);
    let report = v
        .fsck(FsckOptions {
            offline: true,
            repair: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!report.unrepairable_issues.is_empty());
    assert_eq!(report.nlink_mismatches, 0);
    assert_eq!(report.repaired_directories, 0);
    assert_eq!(v.load(v.root).await.unwrap().body.nlink, 3);
}

#[tokio::test]
async fn kind_mismatches_preserve_files_and_subtrees_through_gc() {
    // Exercise both directions, including a mismatched directory whose payload
    // must still be traversed to keep its descendants and their link counts.
    for actual_kind in [FILE, DIRECTORY] {
        let server = Server::new();
        let v = make_volume(&server).await;
        let target = v.create(v.root, "keep", actual_kind).await.unwrap();
        let file = if actual_kind == DIRECTORY {
            v.create(target.body.id, "child", FILE).await.unwrap()
        } else {
            target.clone()
        };
        let file_id = file.body.id;
        let data = vec![7u8; 200_000];
        let mut f = v.file(file, &server.cache).unwrap();
        f.write(0, &data).await.unwrap();
        f.commit().await.unwrap();
        drop(f);
        let mut root = v.load(v.root).await.unwrap();
        let mut dir = v.directory(&root).await.unwrap();
        dir.entries[0].kind = if actual_kind == FILE { DIRECTORY } else { FILE };
        root.body.content = v.build_directory(&root, &dir).await.unwrap();
        root.body.generation += 1;
        v.publish(&root, &root.body, Some(&root.etag))
            .await
            .unwrap();
        let before = server.state.objects.lock().unwrap().clone();
        let check = v.fsck(FsckOptions::default()).await.unwrap();
        assert_eq!(check.kind_mismatch_entries, 1);
        assert!(
            fixture::without_reader_registration(server.state.objects.lock().unwrap().clone())
                == fixture::without_reader_registration(before),
            "read-only fsck must leave every content object unchanged"
        );
        let report = v
            .fsck(FsckOptions {
                offline: true,
                repair: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert_eq!(report.kind_mismatch_entries, 1);
        assert_eq!(report.repaired_directories, 1);
        let entry = v.lookup(v.root, "keep").await.unwrap().unwrap();
        assert_eq!(entry.id, target.body.id);
        assert_eq!(entry.kind, actual_kind);
        assert!(v.fsck(FsckOptions::default()).await.unwrap().is_clean());
        v.collect_garbage(GcOptions {
            delete: true,
            ..Default::default()
        })
        .await
        .unwrap();
        let mut f = v
            .file(v.load(file_id).await.unwrap(), &server.cache)
            .unwrap();
        assert_eq!(f.read(0, data.len()).await.unwrap(), data);
    }
}

#[tokio::test]
async fn unreadable_directory_preserves_directory_and_file_nlinks() {
    let server = Server::new();
    let v = make_volume(&server).await;
    let sub = v.create(v.root, "sub", DIRECTORY).await.unwrap();
    let file = v.create(v.root, "keep", FILE).await.unwrap();
    v.link(file.body.id, sub.body.id, "alias").await.unwrap();
    v.create(sub.body.id, "nested", DIRECTORY).await.unwrap();
    let mut broken = v.load(sub.body.id).await.unwrap();
    broken.body.content = inode::InodeContent::Inline(vec![0]);
    broken.body.generation += 1;
    v.publish(&broken, &broken.body, Some(&broken.etag))
        .await
        .unwrap();
    assert_eq!(v.load(file.body.id).await.unwrap().body.nlink, 2);
    assert_eq!(v.load(sub.body.id).await.unwrap().body.nlink, 3);
    // Independently safe lease repair still writes metadata in this run.
    let report = v
        .fsck(FsckOptions {
            offline: true,
            repair: true,
            ..Default::default()
        })
        .await
        .unwrap();
    assert!(!report.unrepairable_issues.is_empty());
    assert_eq!(report.nlink_mismatches, 0);
    assert_eq!(report.repaired_inodes, 0);
    assert_eq!(report.repaired_directories, 0);
    assert_eq!(v.load(file.body.id).await.unwrap().body.nlink, 2);
    assert_eq!(v.load(sub.body.id).await.unwrap().body.nlink, 3);
}
