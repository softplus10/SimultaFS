use super::{
    S3Filesystem,
    state::{errno, reply_empty},
};
use fuser::{Errno, INodeNo, ReplyEmpty, ReplyXattr, Request};
use simultafs::{
    format::metadata::Timestamp,
    volume::{Error, XattrSetMode},
};
use std::{ffi::OsStr, os::unix::ffi::OsStrExt};

fn reply_xattr(reply: ReplyXattr, size: u32, result: Result<Vec<u8>, Error>) {
    match result {
        Ok(data) if size == 0 => reply.size(data.len() as u32),
        Ok(data) if data.len() <= size as usize => reply.data(&data),
        Ok(_) => reply.error(Errno::ERANGE),
        Err(error) => reply.error(errno(error)),
    }
}

impl S3Filesystem {
    fn note_xattr_change(&self, id: [u8; 16], changed: Timestamp) {
        if let Some(session) = self.active_session(&id) {
            let mut session = session.lock().unwrap();
            let current = session.metadata.ctime;
            if (changed.seconds, changed.nanos) > (current.seconds, current.nanos) {
                session.metadata.ctime = changed;
            }
        }
    }

    pub(super) fn handle_getxattr(&self, ino: INodeNo, name: &OsStr, size: u32, reply: ReplyXattr) {
        let result = self.node(ino).and_then(|node| {
            self.runtime
                .block_on(self.volume.get_xattr(node.id, name.as_bytes()))
        });
        reply_xattr(reply, size, result);
    }

    pub(super) fn handle_listxattr(&self, ino: INodeNo, size: u32, reply: ReplyXattr) {
        let result = self.node(ino).and_then(|node| {
            let names = self.runtime.block_on(self.volume.list_xattrs(node.id))?;
            let mut bytes = Vec::new();
            for name in names {
                bytes.extend(name);
                bytes.push(0);
            }
            Ok(bytes)
        });
        reply_xattr(reply, size, result);
    }

    pub(super) fn handle_setxattr(
        &self,
        req: &Request,
        ino: INodeNo,
        name: &OsStr,
        value: &[u8],
        flags: i32,
        reply: ReplyEmpty,
    ) {
        let mode = match flags {
            0 => XattrSetMode::Set,
            libc::XATTR_CREATE => XattrSetMode::Create,
            libc::XATTR_REPLACE => XattrSetMode::Replace,
            _ => return reply.error(Errno::EINVAL),
        };
        reply_empty(reply, || {
            let node = self.node(ino)?;
            let name = name.as_bytes();
            let changed = if matches!(
                name,
                b"system.posix_acl_access" | b"system.posix_acl_default"
            ) {
                let group = if name == b"system.posix_acl_access" {
                    Some(
                        self.runtime
                            .block_on(self.volume.load(node.id))?
                            .body
                            .metadata
                            .gid,
                    )
                } else {
                    None
                };
                let actor = super::permissions::actor(req, group)?;
                self.runtime
                    .block_on(self.volume.set_acl(node.id, name, value, mode, actor))?
            } else {
                self.runtime
                    .block_on(self.volume.set_xattr(node.id, name, value, mode))?
            };
            self.note_xattr_change(node.id, changed);
            Ok(())
        });
    }

    pub(super) fn handle_removexattr(
        &self,
        req: &Request,
        ino: INodeNo,
        name: &OsStr,
        reply: ReplyEmpty,
    ) {
        reply_empty(reply, || {
            let node = self.node(ino)?;
            let name = name.as_bytes();
            let changed = if matches!(
                name,
                b"system.posix_acl_access" | b"system.posix_acl_default"
            ) {
                let uid = req.uid().ok_or(Error::Permission)?;
                self.runtime
                    .block_on(self.volume.remove_acl(node.id, name, uid))?
            } else {
                self.runtime
                    .block_on(self.volume.remove_xattr(node.id, name))?
            };
            self.note_xattr_change(node.id, changed);
            Ok(())
        });
    }
}
