use super::*;

#[tokio::test]
async fn separated_patches_share_one_uuid_pack_and_keep_nonce_in_record_headers() {
    let server = Server::new();
    let (v, mut file) = server.file_with_single_record_packs(8 * 1024 * 1024).await;
    let mut expected = vec![7; 1024 * 1024];
    file.write(0, &expected).await.unwrap();
    file.commit().await.unwrap();
    file = v
        .file(v.load(file.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    let puts = server.state.pack_puts.load(Ordering::SeqCst);
    let bytes = server.state.chunk_put_bytes.load(Ordering::SeqCst);
    for i in 0..32 {
        let offset = i * 8192 + 1;
        let patch = vec![i as u8; 4096];
        file.write(offset as u64, &patch).await.unwrap();
        expected[offset..offset + 4096].copy_from_slice(&patch);
    }
    file.commit().await.unwrap();
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst) - puts, 1);
    assert_eq!(
        server.state.chunk_put_bytes.load(Ordering::SeqCst) - bytes,
        32 * (4096 + 24 + 16)
    );
    assert!(server.state.chunk_gets.lock().unwrap().is_empty());
    let refs = pieces(&file.base.body);
    let patches: Vec<_> = refs.iter().filter(|p| p.chunk_len == 4096).collect();
    assert_eq!(patches.len(), 32);
    assert!(patches.iter().all(|p| p.object == patches[0].object));
    let name = v.data_name(&patches[0].object);
    {
        let objects = server.state.objects.lock().unwrap();
        let pack = &objects[&name].0;
        let a = patches[0].record_offset as usize;
        let b = patches[1].record_offset as usize;
        assert_ne!(&pack[a..a + 24], &pack[b..b + 24]);
    }
    let mut reader = v
        .file(v.load(file.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, expected.len()).await.unwrap(), expected);
}

#[tokio::test]
async fn concurrent_inodes_use_independent_objects_and_each_reads_its_own_authenticated_record() {
    let server = Server::new();
    let (v, mut a) = server.file_with_single_record_packs(1024 * 1024).await;
    let mut b = v
        .file(
            v.create_inode([5; 16], FILE, Default::default())
                .await
                .unwrap(),
            &server.cache,
        )
        .unwrap();
    a.write(0, &vec![1; 96 * 1024]).await.unwrap();
    b.write(0, &vec![2; 96 * 1024]).await.unwrap();
    let puts = server.state.pack_puts.load(Ordering::SeqCst);
    let (x, y) = tokio::join!(a.commit(), b.commit());
    x.unwrap();
    y.unwrap();
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst) - puts, 2);
    let pa = pieces(&a.base.body).remove(0);
    let pb = pieces(&b.base.body).remove(0);
    assert_ne!(pa.object, pb.object);
    assert_eq!(pa.record_offset, 0);
    assert_eq!(pb.record_offset, 0);
    let before = server.state.pack_get_bytes.load(Ordering::SeqCst);
    let mut reader = v
        .file(v.load(b.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, 96 * 1024).await.unwrap(), vec![2; 96 * 1024]);
    assert_eq!(
        server.state.pack_get_bytes.load(Ordering::SeqCst) - before,
        96 * 1024 + 40
    );
    // The physical address alone is not a capability: retain A's key while
    // pointing at B's record. Copying B's secret context would grant access.
    let mut forged = a.base.clone();
    let InodeContent::Chunks(content) = &mut forged.body.content else {
        panic!()
    };
    let data = content.extents[0].data.clone();
    content.extents[0] = pb;
    content.extents[0].data = data;
    let mut forged = v.file(forged, &server.cache).unwrap();
    assert!(forged.read(0, 1).await.is_err());
}

#[tokio::test]
async fn one_inode_cas_failure_does_not_delete_data_or_fail_the_other_inode() {
    let server = Server::new();
    let (v, mut a) = server.file_with_single_record_packs(1024 * 1024).await;
    let mut b = v
        .file(
            v.create_inode([5; 16], FILE, Default::default())
                .await
                .unwrap(),
            &server.cache,
        )
        .unwrap();
    a.write(0, &vec![3; 96 * 1024]).await.unwrap();
    b.write(0, &vec![4; 96 * 1024]).await.unwrap();
    b.base
        .object_extensions
        .push(crate::format::header::Extension {
            kind: 0x8ffe,
            required: false,
            value: vec![42; 3072],
        });
    *server.state.deny_put_once.lock().unwrap() = Some((v.inode_name(&b.base.body.id).unwrap(), 1));
    let puts = server.state.pack_puts.load(Ordering::SeqCst);
    let (x, y) = tokio::join!(a.commit(), b.commit());
    x.unwrap();
    assert!(y.is_err());
    assert!(!a.is_dirty());
    assert!(b.is_dirty());
    let object = pieces(&a.base.body)[0].object;
    assert!(
        server
            .state
            .objects
            .lock()
            .unwrap()
            .contains_key(&v.data_name(&object))
    );
    assert_eq!(server.state.delete_started.load(Ordering::SeqCst), 0);
    b.commit().await.unwrap();
    assert_ne!(pieces(&b.base.body)[0].object, object);
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst) - puts, 2);
    let mut reader = v
        .file(v.load(b.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, 96 * 1024).await.unwrap(), vec![4; 96 * 1024]);
}

#[tokio::test]
async fn independent_upload_failures_preserve_each_inodes_local_bytes() {
    let server = Server::new();
    let (v, mut a) = server.file_with_single_record_packs(1024 * 1024).await;
    let mut b = v
        .file(
            v.create_inode([5; 16], FILE, Default::default())
                .await
                .unwrap(),
            &server.cache,
        )
        .unwrap();
    a.write(0, &vec![5; 96 * 1024]).await.unwrap();
    b.write(0, &vec![6; 96 * 1024]).await.unwrap();
    server.state.deny_chunks.store(true, Ordering::SeqCst);
    let (x, y) = tokio::join!(a.commit(), b.commit());
    assert!(x.is_err());
    assert!(y.is_err());
    assert_eq!(
        v.load(a.base.body.id).await.unwrap().body.size().unwrap(),
        0
    );
    assert_eq!(
        v.load(b.base.body.id).await.unwrap().body.size().unwrap(),
        0
    );
    assert_eq!(a.read(0, 1).await.unwrap(), [5]);
    assert_eq!(b.read(0, 1).await.unwrap(), [6]);
    server.state.deny_chunks.store(false, Ordering::SeqCst);
    let (x, y) = tokio::join!(a.commit(), b.commit());
    x.unwrap();
    y.unwrap();
    assert_ne!(
        pieces(&a.base.body)[0].object,
        pieces(&b.base.body)[0].object
    );
}

#[tokio::test]
async fn larger_pack_combines_full_records_and_holds_reservations_through_upload() {
    let server = Server::new();
    let chunk_size = 128 * 1024;
    let pack_size = 4 * chunk_size;
    let (v, mut file) = server
        .file_with_policy(WriterPolicy {
            chunk_size,
            pack_size,
            parallelism: 2,
        })
        .await;
    let memory_before = v.resources.usage().0;
    *server.state.block.lock().unwrap() = true;
    let expected: Vec<_> = (0..pack_size).map(|i| (i / chunk_size) as u8).collect();
    file.write(0, &expected).await.unwrap();
    wait_for(|| server.state.started.load(Ordering::SeqCst) == 1).await;
    // All four record reservations cover snapshots, temporary encryption and
    // the assembled pack, and must survive until the blocked PUT finishes.
    assert!(v.resources.usage().0 >= memory_before + 3 * pack_size as u64);
    assert!(matches!(
        v.resources.work_memory(512 * 1024 * 1024),
        Err(Error::NoMemory)
    ));
    server.release();
    file.commit().await.unwrap();
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 1);
    let refs = pieces(&file.base.body);
    assert_eq!(refs.len(), 4);
    for (i, p) in refs.iter().enumerate() {
        assert_eq!(p.chunk_len as usize, chunk_size);
        assert_eq!(p.object, refs[0].object);
        assert_eq!(p.record_offset as usize, i * (chunk_size + 40));
    }
    assert!(v.resources.usage().0 < memory_before + pack_size as u64);
    let mut reader = v
        .file(v.load(file.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, expected.len()).await.unwrap(), expected);
}

#[tokio::test]
async fn invalid_pack_sizes_are_rejected_before_storage_access() {
    let server = Server::new();
    for (pack_size, message) in [
        (64 * 1024, "must be at least record size"),
        (
            crate::format::data_chunk::MAX_CHUNK_PLAINTEXT + 1,
            "must not exceed 64 MiB",
        ),
    ] {
        let result = Volume::format(
            Connection::test_client(&server.endpoint),
            "unit/".into(),
            b"password",
            WriterPolicy {
                chunk_size: 128 * 1024,
                pack_size,
                parallelism: 2,
            },
        )
        .await;
        let Err(error) = result else {
            panic!("invalid pack size accepted")
        };
        assert!(error.to_string().contains(message));
    }
    assert_eq!(server.state.payload_gets.load(Ordering::SeqCst), 0);
    assert_eq!(server.state.serial.load(Ordering::SeqCst), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn paced_small_writes_fill_a_pack_before_upload() {
    for pack_mib in [16, 32, 64] {
        let server = Server::new();
        let chunk_size = 8 * 1024 * 1024;
        let pack_size = pack_mib * 1024 * 1024;
        let (v, mut file) = server
            .file_with_policy(WriterPolicy {
                chunk_size,
                pack_size,
                parallelism: 2,
            })
            .await;
        let bytes = vec![73; 1024 * 1024];
        let started = std::time::Instant::now();
        let mut peak_memory = 0;
        for i in 0..64 {
            file.write(i * bytes.len() as u64, &bytes).await.unwrap();
            peak_memory = peak_memory.max(v.resources.usage().0);
            // Let the runtime run uploads between realistic FUSE-sized writes.
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        file.commit().await.unwrap();
        let puts = server.state.pack_puts.load(Ordering::SeqCst);
        eprintln!(
            "paced 64 MiB, pack {pack_mib} MiB: {puts} data PUTs, peak reserved {peak_memory} bytes, elapsed {:?}",
            started.elapsed()
        );
        let refs = pieces(&file.base.body);
        assert_eq!(refs.len(), 8);
        assert!(refs.iter().all(|p| p.chunk_len as usize == chunk_size));
        let mut reader = v
            .file(v.load(file.base.body.id).await.unwrap(), &server.cache)
            .unwrap();
        for i in 0..64 {
            assert_eq!(
                reader
                    .read(i * bytes.len() as u64, bytes.len())
                    .await
                    .unwrap(),
                bytes
            );
        }
        assert_eq!(puts, 64 / pack_mib);
    }
}

#[tokio::test]
async fn commit_flushes_a_partial_pack_without_waiting_for_more_writes() {
    let server = Server::new();
    let (v, mut file) = server
        .file_with_policy(WriterPolicy {
            chunk_size: 128 * 1024,
            pack_size: 512 * 1024,
            parallelism: 2,
        })
        .await;
    file.write(0, &vec![9; 128 * 1024]).await.unwrap();
    tokio::time::sleep(Duration::from_millis(10)).await;
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 0);
    tokio::time::timeout(Duration::from_secs(5), file.commit())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 1);
    let mut reader = v
        .file(v.load(file.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(
        reader.read(0, 128 * 1024).await.unwrap(),
        vec![9; 128 * 1024]
    );
}

#[tokio::test]
async fn a_full_upload_window_flushes_an_unjoinable_partial_pack_before_waiting() {
    let server = Server::new();
    let chunk = 128 * 1024;
    // Only two full records fit, leaving unused space in each pack.
    let (v, mut file) = server
        .file_with_policy(WriterPolicy {
            chunk_size: chunk,
            pack_size: 2 * chunk + chunk / 2,
            parallelism: 2,
        })
        .await;
    let id = file.base.body.id;
    *server.state.block.lock().unwrap() = true;
    let writer = tokio::spawn(async move {
        file.write(0, &vec![3; 5 * chunk]).await.unwrap();
        file
    });
    wait_for(|| server.state.started.load(Ordering::SeqCst) == 2).await;
    assert!(!writer.is_finished());
    assert_eq!(v.load(id).await.unwrap().body.size().unwrap(), 0);
    server.release();
    let mut file = tokio::time::timeout(Duration::from_secs(5), writer)
        .await
        .unwrap()
        .unwrap();
    file.commit().await.unwrap();
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 3);
    let mut reader = v.file(v.load(id).await.unwrap(), &server.cache).unwrap();
    assert_eq!(reader.read(0, 5 * chunk).await.unwrap(), vec![3; 5 * chunk]);
}

#[tokio::test]
async fn memory_pressure_flushes_partial_packs_and_backpressures_writes() {
    let server = Server::new();
    let chunk = 128 * 1024;
    let (v, mut file) = server
        .file_with_policy(WriterPolicy {
            chunk_size: chunk,
            pack_size: 4 * chunk,
            parallelism: 2,
        })
        .await;
    v.resources
        .configure(crate::volume::resources::Limits {
            memory_bytes: 1152 * 1024,
            spool_bytes: 4 * 1024 * 1024,
        })
        .unwrap();
    file.write(0, &vec![1; chunk]).await.unwrap();
    *server.state.block.lock().unwrap() = true;
    let writer = tokio::spawn(async move {
        for i in 1..8 {
            file.write((i * chunk) as u64, &vec![1; chunk])
                .await
                .unwrap();
        }
        file.commit().await.unwrap();
        file
    });
    wait_for(|| server.state.started.load(Ordering::SeqCst) == 1).await;
    assert!(!writer.is_finished());
    assert!(v.resources.usage().0 <= 1152 * 1024);
    server.release();
    let file = tokio::time::timeout(Duration::from_secs(5), writer)
        .await
        .unwrap()
        .unwrap();
    assert!(server.state.pack_puts.load(Ordering::SeqCst) > 1);
    assert!(v.resources.usage().0 < chunk as u64);
    let mut reader = v
        .file(v.load(file.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, 8 * chunk).await.unwrap(), vec![1; 8 * chunk]);
}

#[tokio::test]
async fn memory_waits_for_another_inode_and_keeps_its_upload_failure_separate() {
    let server = Server::new();
    let chunk = 128 * 1024;
    let (v, mut a) = server
        .file_with_policy(WriterPolicy {
            chunk_size: chunk,
            pack_size: 4 * chunk,
            parallelism: 2,
        })
        .await;
    let mut b = v
        .file(
            v.create_inode([5; 16], FILE, Default::default())
                .await
                .unwrap(),
            &server.cache,
        )
        .unwrap();
    v.resources
        .configure(crate::volume::resources::Limits {
            memory_bytes: 1024 * 1024,
            spool_bytes: 4 * 1024 * 1024,
        })
        .unwrap();
    a.write(0, &vec![1; chunk]).await.unwrap();
    let object = a.uploads.staged_pieces().next().unwrap().object;
    *server.state.deny_put_once.lock().unwrap() = Some((v.data_name(&object), 1));
    let started = server.state.started.load(Ordering::SeqCst);
    *server.state.block.lock().unwrap() = true;
    let writer = tokio::spawn(async move {
        b.write(0, &vec![2; chunk]).await.unwrap();
        b.commit().await.unwrap();
        b
    });
    wait_for(|| server.state.started.load(Ordering::SeqCst) == started + 1).await;
    assert!(!writer.is_finished());
    server.release();
    let b = tokio::time::timeout(Duration::from_secs(5), writer)
        .await
        .unwrap()
        .unwrap();
    assert!(a.commit().await.is_err());
    a.commit().await.unwrap();
    for (file, byte) in [(a, 1), (b, 2)] {
        let mut reader = v
            .file(v.load(file.base.body.id).await.unwrap(), &server.cache)
            .unwrap();
        assert_eq!(reader.read(0, chunk).await.unwrap(), vec![byte; chunk]);
    }
}

#[tokio::test]
async fn memory_pressure_waits_for_running_upload_before_flushing_the_next_pack() {
    let server = Server::new();
    let chunk = 128 * 1024;
    let (v, mut file) = server
        .file_with_policy(WriterPolicy {
            chunk_size: chunk,
            pack_size: 4 * chunk,
            parallelism: 2,
        })
        .await;
    v.resources
        .configure(crate::volume::resources::Limits {
            memory_bytes: 3 * 1024 * 1024,
            spool_bytes: 4 * 1024 * 1024,
        })
        .unwrap();
    *server.state.block.lock().unwrap() = true;
    let writer = tokio::spawn(async move {
        for i in 0..8 {
            file.write((i * chunk) as u64, &vec![4; chunk])
                .await
                .unwrap();
        }
        file.commit().await.unwrap();
        file
    });
    wait_for(|| server.state.started.load(Ordering::SeqCst) == 1).await;
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert!(!writer.is_finished());
    // The second pack stays pending while the first upload can free room.
    assert_eq!(server.state.started.load(Ordering::SeqCst), 1);
    server.release();
    let file = tokio::time::timeout(Duration::from_secs(5), writer)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(server.state.pack_puts.load(Ordering::SeqCst), 2);
    let mut reader = v
        .file(v.load(file.base.body.id).await.unwrap(), &server.cache)
        .unwrap();
    assert_eq!(reader.read(0, 8 * chunk).await.unwrap(), vec![4; 8 * chunk]);
}
