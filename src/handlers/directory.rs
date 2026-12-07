//! Directory and namespace FUSE handlers.
// These signatures intentionally mirror the FUSE callbacks.
#![allow(clippy::too_many_arguments)]
use super::state::*;
use fuser::*;
use simultafs::{
    format::{directory::Entry, inode},
    volume::Error,
};
use std::ffi::OsStr;
// Let a file manager consume attributes delivered by READDIRPLUS. A zero TTL
// would expire them before its immediately following stat and repeat the GETs.
impl S3Filesystem {
    pub(super) fn handle_lookup(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        reply: ReplyEntry,
    ) {
        reply_entry(reply, None, || {
            let node = self.node(parent)?;
            let name = name.to_str().ok_or(Error::Invalid)?;
            let (entry, loaded) = self
                .runtime
                .block_on(self.volume.lookup_with_inode(node.id, name))?
                .ok_or(Error::Missing)?;
            let ino = self.register(parent, &entry)?;
            let result = self.loaded_attr(ino, &loaded);
            if result.is_err() {
                self.forget_node(ino, 1);
            }
            result
        });
    }
    pub(super) fn handle_mkdir(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        mode: u32,
        umask: u32,
        owner: Owner,
        reply: ReplyEntry,
    ) {
        reply_entry(reply, Some(&TTL), || {
            let p = self.node(parent)?;
            let name = name.to_str().ok_or(Error::Invalid)?;
            let loaded = self
                .runtime
                .block_on(self.volume.create_inheriting_metadata(
                    p.id,
                    name,
                    inode::DIRECTORY,
                    simultafs::format::metadata::Metadata::new(
                        owner.uid,
                        owner.gid,
                        (mode & !umask & 0o7777) as u16,
                    ),
                ))?;
            let ino = self.register(
                parent,
                &Entry {
                    name: name.into(),
                    id: loaded.body.id,
                    kind: inode::DIRECTORY,
                },
            )?;
            self.attr(
                ino,
                inode::DIRECTORY,
                0,
                &loaded.body.metadata,
                loaded.body.nlink,
                allocation_size(&loaded.body),
            )
        });
    }
    pub(super) fn handle_unlink(
        &self,
        _req: &Request,
        parent: INodeNo,
        name: &OsStr,
        reply: ReplyEmpty,
    ) {
        reply_empty(reply, || {
            let p = self.node(parent)?;
            self.runtime.block_on(
                self.volume
                    .unlink(p.id, name.to_str().ok_or(Error::Invalid)?),
            )
        });
    }
    pub(super) fn handle_rmdir(&self, parent: INodeNo, name: &OsStr, reply: ReplyEmpty) {
        reply_empty(reply, || {
            self.runtime.block_on(
                self.volume
                    .rmdir(self.node(parent)?.id, name.to_str().ok_or(Error::Invalid)?),
            )
        });
    }
    pub(super) fn handle_rename(
        &self,
        parent: INodeNo,
        name: &OsStr,
        newparent: INodeNo,
        newname: &OsStr,
        flags: RenameFlags,
        reply: ReplyEmpty,
    ) {
        reply_empty(reply, || {
            if flags.bits() & !libc::RENAME_NOREPLACE != 0 {
                return Err(Error::Unsupported);
            }
            let moved = self.runtime.block_on(self.volume.rename_entry(
                self.node(parent)?.id,
                name.to_str().ok_or(Error::Invalid)?,
                self.node(newparent)?.id,
                newname.to_str().ok_or(Error::Invalid)?,
                flags.bits() != 0,
            ))?;
            if moved.kind == inode::DIRECTORY {
                self.reparent_node(moved.id, newparent);
            }
            Ok(())
        });
    }
    pub(super) fn handle_link(
        &self,
        ino: INodeNo,
        parent: INodeNo,
        name: &OsStr,
        reply: ReplyEntry,
    ) {
        reply_entry(reply, Some(&TTL), || {
            let l = self.runtime.block_on(self.volume.link(
                self.node(ino)?.id,
                self.node(parent)?.id,
                name.to_str().ok_or(Error::Invalid)?,
            ))?;
            let number = self.register(
                parent,
                &Entry {
                    name: name.to_str().ok_or(Error::Invalid)?.into(),
                    id: l.body.id,
                    kind: l.body.kind,
                },
            )?;
            self.getattr_inner(number)
        });
    }
    pub(super) fn handle_symlink(
        &self,
        parent: INodeNo,
        name: &OsStr,
        target: &std::path::Path,
        owner: Owner,
        reply: ReplyEntry,
    ) {
        use std::os::unix::ffi::OsStrExt;
        reply_entry(reply, Some(&TTL), || {
            let name = name.to_str().ok_or(Error::Invalid)?;
            let l = self.runtime.block_on(self.volume.symlink(
                self.node(parent)?.id,
                name,
                target.as_os_str().as_bytes(),
                self.creation_metadata(self.node(parent)?.id, owner, 0o777, 0, inode::SYMLINK)?,
            ))?;
            let number = self.register(
                parent,
                &Entry {
                    name: name.into(),
                    id: l.body.id,
                    kind: inode::SYMLINK,
                },
            )?;
            self.getattr_inner(number)
        });
    }
    pub(super) fn handle_readlink(&self, ino: INodeNo, reply: ReplyData) {
        reply_data(reply, || {
            self.runtime
                .block_on(self.volume.readlink(self.node(ino)?.id))
        });
    }
    pub(super) fn handle_opendir(
        &self,
        _req: &Request,
        ino: INodeNo,
        _flags: OpenFlags,
        reply: ReplyOpen,
    ) {
        reply_open(reply, FopenFlags::empty(), || {
            let node = self.node(ino)?;
            let loaded = self.runtime.block_on(self.volume.load(node.id))?;
            if loaded.body.kind != inode::DIRECTORY {
                return Err(Error::NotDirectory);
            }
            let memory = std::sync::Arc::new(self.volume.resources.memory(1280)?);
            self.open_dir_handle(ino, &node, memory)
        });
    }
    pub(super) fn handle_readdir(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        reply: ReplyDirectory,
    ) {
        let mut reply = Some(reply);
        let result = (|| {
            let mut cursor = self.dir_cursor(fh)?;
            if cursor.offset != offset {
                cursor.offset = 0;
                cursor.after = None;
            }
            // Seeking backwards or to an arbitrary cookie replays bounded batches.
            while cursor.offset < offset {
                if cursor.offset < 2 {
                    cursor.offset += 1;
                    continue;
                }
                let batch = self.runtime.block_on(self.volume.directory_after(
                    cursor.id,
                    cursor.after.as_deref(),
                    128,
                ))?;
                if batch.is_empty() {
                    reply.take().unwrap().ok();
                    return Ok(());
                }
                for entry in batch {
                    if cursor.offset == offset {
                        break;
                    }
                    cursor.after = Some(entry.name);
                    cursor.offset += 1;
                }
            }
            while cursor.offset < 2 {
                let (ino, name) = if cursor.offset == 0 {
                    (cursor.ino, ".")
                } else {
                    (self.current_parent(cursor.ino)?, "..")
                };
                if reply
                    .as_mut()
                    .unwrap()
                    .add(ino, cursor.offset + 1, FileType::Directory, name)
                {
                    self.save_dir_cursor(fh, cursor);
                    reply.take().unwrap().ok();
                    return Ok(());
                }
                cursor.offset += 1;
            }
            let entries = self.runtime.block_on(self.volume.directory_after(
                cursor.id,
                cursor.after.as_deref(),
                128,
            ))?;
            for entry in entries {
                let number = self.register_node(cursor.ino, &entry, false)?;
                if reply.as_mut().unwrap().add(
                    number,
                    cursor.offset + 1,
                    file_type(entry.kind),
                    &entry.name,
                ) {
                    break;
                }
                cursor.offset += 1;
                cursor.after = Some(entry.name);
            }
            self.save_dir_cursor(fh, cursor);
            reply.take().unwrap().ok();
            Ok::<_, Error>(())
        })();
        if let Err(e) = result {
            reply.take().unwrap().error(errno(e));
        }
    }
    pub(super) fn handle_readdirplus(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        offset: u64,
        reply: ReplyDirectoryPlus,
    ) {
        let mut reply = Some(reply);
        // Register lookup references only for entries actually returned. Keep
        // unreturned references refundable if a later attribute fails.
        let mut registered = Vec::new();
        let result = (|| {
            let mut cursor = self.dir_cursor(fh)?;
            if cursor.offset != offset {
                cursor.offset = 0;
                cursor.after = None;
            }
            while cursor.offset < offset {
                if cursor.offset < 2 {
                    cursor.offset += 1;
                    continue;
                }
                let entries = self.runtime.block_on(self.volume.directory_after(
                    cursor.id,
                    cursor.after.as_deref(),
                    128,
                ))?;
                if entries.is_empty() {
                    reply.take().unwrap().ok();
                    return Ok(());
                }
                for entry in entries {
                    if cursor.offset == offset {
                        break;
                    }
                    cursor.after = Some(entry.name);
                    cursor.offset += 1;
                }
            }
            while cursor.offset < 2 {
                let (ino, name) = if cursor.offset == 0 {
                    (cursor.ino, ".")
                } else {
                    (self.current_parent(cursor.ino)?, "..")
                };
                let attr = self.getattr_inner(ino)?;
                if reply.as_mut().unwrap().add(
                    ino,
                    cursor.offset + 1,
                    name,
                    &DIRECTORY_TTL,
                    &attr,
                    Generation(0),
                ) {
                    self.save_dir_cursor(fh, cursor);
                    reply.take().unwrap().ok();
                    return Ok(());
                }
                cursor.offset += 1;
            }
            // Bound both memory and speculative requests, even for tiny FUSE
            // buffers. Attributes are fetched in parallel, without extra parent
            // lookups for each child. Normal CAS validation remains unchanged.
            let entries = self.runtime.block_on(self.volume.directory_after(
                cursor.id,
                cursor.after.as_deref(),
                self.volume.writer.parallelism.min(8),
            ))?;
            let loaded = self.runtime.block_on(async {
                let mut jobs = tokio::task::JoinSet::new();
                for (i, entry) in entries.iter().enumerate() {
                    let volume = self.volume.clone();
                    let id = entry.id;
                    jobs.spawn(async move { (i, volume.load(id).await) });
                }
                let mut loaded = vec![None; entries.len()];
                while let Some(result) = jobs.join_next().await {
                    let (i, result) = result?;
                    match result {
                        Ok(value) => loaded[i] = Some(value),
                        Err(Error::Missing) => {} // concurrent unlink
                        Err(e) => return Err(e),
                    }
                }
                Ok::<_, Error>(loaded)
            })?;
            for (entry, loaded) in entries.into_iter().zip(loaded) {
                if let Some(loaded) = loaded {
                    let ino = self.register(cursor.ino, &entry)?;
                    registered.push(ino);
                    let attr = self.loaded_attr(ino, &loaded)?;
                    if reply.as_mut().unwrap().add(
                        ino,
                        cursor.offset + 1,
                        &entry.name,
                        &DIRECTORY_TTL,
                        &attr,
                        Generation(0),
                    ) {
                        self.forget_node(ino, 1);
                        registered.pop();
                        break;
                    }
                }
                cursor.offset += 1;
                cursor.after = Some(entry.name);
            }
            self.save_dir_cursor(fh, cursor);
            reply.take().unwrap().ok();
            Ok::<_, Error>(())
        })();
        if let Err(e) = result {
            for ino in registered {
                self.forget_node(ino, 1);
            }
            reply.take().unwrap().error(errno(e));
        }
    }
    pub(super) fn handle_releasedir(
        &self,
        _req: &Request,
        _ino: INodeNo,
        fh: FileHandle,
        _flags: OpenFlags,
        reply: ReplyEmpty,
    ) {
        self.release_dir_handle(fh);
        reply.ok();
    }
    pub(super) fn handle_fsyncdir(
        &self,
        _req: &Request,
        _ino: INodeNo,
        _fh: FileHandle,
        _datasync: bool,
        reply: ReplyEmpty,
    ) {
        reply_empty(reply, || {
            self.runtime.block_on(async {
                self.writeback.sync_all().await?;
                self.commits.barrier().await
            })
        });
    }
}
