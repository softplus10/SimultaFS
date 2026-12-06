//! Offline namespace consistency checker and repairer.
//!
//! Detects and repairs invalid namespace state that blocks offline GC
//! and snapshots (dangling references to deleted directories, doubly-linked
//! directories from interrupted cross-directory renames, missing/mismatched
//! directory entries and drifted link counts).
//! Never deletes data packs; run offline GC after repair to reclaim orphans.
use super::{Error, Loaded, Result, Volume, gc::Inventory, pieces};
use crate::{
    crypto::{encryption, kdf},
    format::{
        directory::Directory,
        header::{Header, ProtectedConfig},
        inode::{self, InodeContent},
    },
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

#[derive(Clone, Copy, Debug)]
pub struct FsckOptions {
    /// Assert all clients, mappings, uploaders, GC and other administrators are stopped.
    pub offline: bool,
    /// Apply namespace and link-count repairs. False runs a read-only check.
    pub repair: bool,
    /// Bound the inventory scan; fail before modifying anything if exceeded.
    pub max_objects: usize,
}
impl Default for FsckOptions {
    fn default() -> Self {
        Self {
            offline: false,
            repair: false,
            max_objects: 100_000,
        }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FsckReport {
    pub listed_objects: usize,
    pub checked_inodes: usize,
    pub deleted_dir_entries: usize,
    pub missing_entries: usize,
    pub kind_mismatch_entries: usize,
    pub duplicate_dir_links: usize,
    pub nlink_mismatches: usize,
    pub unrepairable_issues: Vec<String>,
    pub repaired_directories: usize,
    pub repaired_inodes: usize,
}
impl FsckReport {
    pub fn repairable_issues(&self) -> usize {
        self.deleted_dir_entries
            + self.missing_entries
            + self.kind_mismatch_entries
            + self.duplicate_dir_links
            + self.nlink_mismatches
    }
    pub fn issues_found(&self) -> usize {
        self.repairable_issues() + self.unrepairable_issues.len()
    }
    pub fn is_clean(&self) -> bool {
        self.issues_found() == 0
    }
}

impl Volume {
    async fn validate_fsck_header(&self, inventory: &Inventory) -> Result<()> {
        let header_key = format!("{}header", self.prefix);
        let stored = self
            .store
            .get(&header_key, crate::format::header::MAX_SIZE)
            .await?
            .ok_or(Error::Missing)?;
        let header = Header::decode(&stored.bytes)?;
        if header.filesystem_id != self.fs_id {
            return Err(Error::Conflict);
        }
        let key = kdf::derive(&self.master, &self.fs_id, kdf::Purpose::Header)?;
        let plain = encryption::open(&header.protected, &key, &header.protected_aad()?)?;
        let config = ProtectedConfig::decode(&plain)?;
        if config.root_inode != self.root || config.naming != self.names {
            return Err(Error::Conflict);
        }
        if inventory
            .get(&header_key)
            .is_none_or(|o| o.etag != stored.etag)
        {
            return Err(Error::Conflict);
        }
        let catalog = self.read_snapshot_catalog().await?;
        let catalog_key = self.snapshot_catalog_name();
        if inventory
            .get(&catalog_key)
            .is_none_or(|o| o.etag != catalog.etag)
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    async fn check_file_references(
        &self,
        loaded: &Loaded,
        inventory: &Inventory,
        unrepairable: &mut Vec<String>,
    ) {
        let id = uuid::Uuid::from_bytes(loaded.body.id);
        let mut hydrated = loaded.clone();
        if let Err(error) = self.hydrate_file(&mut hydrated).await {
            unrepairable.push(format!("file {id}: failed to load file index: {error}"));
            return;
        }
        match self.index_page_names(&hydrated) {
            Ok(pages) => {
                for page in pages {
                    if !inventory.contains_key(&page) {
                        unrepairable.push(format!("file {id}: missing index page {page}"));
                    }
                }
            }
            Err(error) => {
                unrepairable.push(format!("file {id}: invalid index page names: {error}"));
                return;
            }
        }
        if let InodeContent::Chunks(_) = &hydrated.body.content {
            let nonce_size = match encryption::nonce_size(&hydrated.suite) {
                Ok(n) => n as u64,
                Err(error) => {
                    unrepairable.push(format!("file {id}: invalid cipher suite: {error}"));
                    return;
                }
            };
            let mut missing_packs = BTreeSet::new();
            for piece in pieces(&hydrated.body) {
                let pack_key = self.data_name(&piece.object);
                let Some(object) = inventory.get(&pack_key) else {
                    if missing_packs.insert(pack_key.clone()) {
                        unrepairable.push(format!("file {id}: missing data pack {pack_key}"));
                    }
                    continue;
                };
                let end = u64::from(piece.record_offset)
                    + u64::from(piece.chunk_len)
                    + nonce_size
                    + encryption::TAG_SIZE as u64;
                if end > object.size || object.size > crate::format::data_chunk::MAX_PACK_BYTES {
                    unrepairable.push(format!(
                        "file {id}: data record out of bounds in {pack_key} (end={end}, size={})",
                        object.size
                    ));
                }
            }
        }
    }

    /// Inspect live namespace consistency and optionally repair broken entries,
    /// drifted link counts while all clients are stopped.
    async fn fsck_inner(&self, options: FsckOptions) -> Result<FsckReport> {
        if options.max_objects == 0 || (options.repair && !options.offline) {
            return Err(Error::Invalid);
        }
        let inventory = self.gc_inventory(options.max_objects).await?;
        self.validate_fsck_header(&inventory).await?;

        let mut report = FsckReport {
            listed_objects: inventory.len(),
            ..Default::default()
        };

        let root_name = self.inode_name(&self.root)?;
        let root_loaded = self.load(self.root).await?;
        if root_loaded.body.kind != inode::DIRECTORY || root_loaded.body.deleted {
            return Err(Error::Invalid);
        }
        if inventory
            .get(&root_name)
            .is_none_or(|o| o.etag != root_loaded.etag)
        {
            return Err(Error::Conflict);
        }
        let mut traversal_complete = true;
        let mut visited_dirs = BTreeSet::from([self.root]);
        let mut queue = VecDeque::from([self.root]);
        let mut dir_inodes: BTreeMap<[u8; 16], Loaded> = BTreeMap::from([(self.root, root_loaded)]);
        let mut non_dir_inodes: BTreeMap<[u8; 16], Loaded> = BTreeMap::new();
        let mut incoming_links: BTreeMap<[u8; 16], u32> = BTreeMap::new();
        let mut child_subdirs: BTreeMap<[u8; 16], u32> = BTreeMap::new();
        let mut dir_repairs: BTreeMap<[u8; 16], Directory> = BTreeMap::new();

        while let Some(dir_id) = queue.pop_front() {
            let dir_loaded = &dir_inodes[&dir_id];
            let (directory, pages) = match self.directory_pages(dir_loaded).await {
                Ok(result) => result,
                Err(error) => {
                    traversal_complete = false;
                    report.unrepairable_issues.push(format!(
                        "directory {}: failed to read directory payload: {error}",
                        uuid::Uuid::from_bytes(dir_id)
                    ));
                    continue;
                }
            };
            for page in pages {
                if !inventory.contains_key(&page) {
                    traversal_complete = false;
                    report.unrepairable_issues.push(format!(
                        "directory {}: missing directory page {page}",
                        uuid::Uuid::from_bytes(dir_id)
                    ));
                }
            }

            let original_len = directory.entries.len();
            let mut surviving = Vec::with_capacity(original_len);
            let mut subdir_count = 0u32;
            let mut kind_changed = false;

            for mut entry in directory.entries {
                let child_name = self.inode_name(&entry.id)?;
                let Some(listed) = inventory.get(&child_name) else {
                    report.missing_entries += 1;
                    continue;
                };

                // Reuse already-loaded inode when inspecting hard-linked files/symlinks
                // or duplicate directory references.
                let already_dir = dir_inodes.contains_key(&entry.id);
                let already_non_dir = non_dir_inodes.contains_key(&entry.id);
                let loaded_child = if !already_dir && !already_non_dir {
                    match self.load(entry.id).await {
                        Ok(child) => {
                            if child.etag != listed.etag {
                                return Err(Error::Conflict);
                            }
                            Some(child)
                        }
                        Err(Error::Missing) => {
                            report.missing_entries += 1;
                            continue;
                        }
                        Err(error) => {
                            traversal_complete = false;
                            report.unrepairable_issues.push(format!(
                                "entry {:?} ({}): failed to load inode: {error}",
                                entry.name,
                                uuid::Uuid::from_bytes(entry.id)
                            ));
                            surviving.push(entry);
                            continue;
                        }
                    }
                } else {
                    None
                };

                let child_ref = if let Some(ref child) = loaded_child {
                    child
                } else if already_dir {
                    &dir_inodes[&entry.id]
                } else {
                    &non_dir_inodes[&entry.id]
                };

                if child_ref.body.kind != entry.kind {
                    report.kind_mismatch_entries += 1;
                    entry.kind = child_ref.body.kind;
                    kind_changed = true;
                }

                match child_ref.body.kind {
                    inode::DIRECTORY => {
                        if child_ref.body.deleted {
                            report.deleted_dir_entries += 1;
                            continue;
                        }
                        if !visited_dirs.insert(entry.id) {
                            report.duplicate_dir_links += 1;
                            continue;
                        }
                        if let Some(child) = loaded_child {
                            dir_inodes.insert(entry.id, child);
                        }
                        subdir_count = subdir_count.checked_add(1).ok_or(Error::TooLarge)?;
                        queue.push_back(entry.id);
                        surviving.push(entry);
                    }
                    inode::FILE | inode::SYMLINK => {
                        if let Some(child) = loaded_child {
                            if child.body.kind == inode::FILE {
                                self.check_file_references(
                                    &child,
                                    &inventory,
                                    &mut report.unrepairable_issues,
                                )
                                .await;
                            }
                            non_dir_inodes.insert(entry.id, child);
                        }
                        let links = incoming_links.entry(entry.id).or_insert(0);
                        *links = links.checked_add(1).ok_or(Error::TooLarge)?;
                        surviving.push(entry);
                    }
                    _ => {
                        report.kind_mismatch_entries += 1;
                    }
                }
            }

            child_subdirs.insert(dir_id, subdir_count);
            if kind_changed || surviving.len() != original_len {
                dir_repairs.insert(dir_id, Directory { entries: surviving });
            }
        }

        report.checked_inodes = dir_inodes.len() + non_dir_inodes.len();

        let mut dir_nlink_fixes = BTreeMap::new();
        let mut non_dir_nlink_fixes = BTreeMap::new();
        // Link counts require a complete namespace walk. A failed directory or
        // inode read can hide both subdirectories and hard links anywhere in it.
        if traversal_complete {
            for (&dir_id, loaded) in &dir_inodes {
                let expected = 2u32
                    .checked_add(child_subdirs.get(&dir_id).copied().unwrap_or(0))
                    .ok_or(Error::TooLarge)?;
                if loaded.body.nlink != expected {
                    report.nlink_mismatches += 1;
                    dir_nlink_fixes.insert(dir_id, expected);
                }
            }

            for (&id, loaded) in &non_dir_inodes {
                let expected = incoming_links.get(&id).copied().unwrap_or(0);
                if loaded.body.nlink != expected {
                    report.nlink_mismatches += 1;
                    non_dir_nlink_fixes.insert(id, expected);
                }
            }
        }

        if !options.repair || report.repairable_issues() == 0 {
            return Ok(report);
        }

        // Re-verify inventory before issuing any writes. Fail closed on observed
        // concurrent activity; this is an offline guard, not an online lock.
        if inventory != self.gc_inventory(options.max_objects).await? {
            return Err(Error::Conflict);
        }

        for (&dir_id, loaded) in &dir_inodes {
            let new_dir = dir_repairs.get(&dir_id);
            let new_nlink = dir_nlink_fixes.get(&dir_id).copied();
            if new_dir.is_none() && new_nlink.is_none() {
                continue;
            }
            let mut body = loaded.body.clone();
            let retired = if let Some(directory) = new_dir {
                let (content, retired) = self.prepare_directory(loaded, directory).await?;
                body.content = content;
                retired
            } else {
                Vec::new()
            };
            if let Some(nlink) = new_nlink {
                body.nlink = nlink;
            }
            body.generation = body.generation.checked_add(1).ok_or(Error::TooLarge)?;
            self.publish_raw(loaded, &body, Some(&loaded.etag)).await?;
            if !retired.is_empty() {
                self.delete_objects(retired).await;
            }
            report.repaired_directories += 1;
        }

        for (id, expected_nlink) in non_dir_nlink_fixes {
            let loaded = &non_dir_inodes[&id];
            let mut body = loaded.body.clone();
            body.nlink = expected_nlink;
            body.generation = body.generation.checked_add(1).ok_or(Error::TooLarge)?;
            self.publish_raw(loaded, &body, Some(&loaded.etag)).await?;
            report.repaired_inodes += 1;
        }

        Ok(report)
    }
}

impl Volume {
    pub async fn fsck(&self, options: FsckOptions) -> Result<FsckReport> {
        self.transaction_once(|v| async move { v.fsck_inner(options).await })
            .await
    }
}
