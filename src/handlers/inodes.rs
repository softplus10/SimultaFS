//! FUSE inode-number table, lookup/open refcounting, and bounded eviction.
use fuser::INodeNo;
use simultafs::{
    format::{directory::Entry, inode},
    volume::Error,
};
use std::collections::HashMap;

/// Stable st_ino for non-root nodes, including evicted conflict sessions.
pub(crate) fn inode_number(id: [u8; 16]) -> u64 {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(id);
    2 + (u64::from_le_bytes(digest[..8].try_into().unwrap()) % (i64::MAX as u64 - 1))
}

#[derive(Clone)]
pub(super) struct Node {
    pub(super) id: [u8; 16],
    pub(super) kind: u8,
    pub(super) parent: u64,
    lookups: u64,
    opens: usize,
}

pub(super) struct InodeTable {
    nodes: HashMap<u64, Node>,
    ids: HashMap<[u8; 16], u64>,
    max_nodes: usize,
}

impl InodeTable {
    pub fn new(root_id: [u8; 16], max_nodes: usize) -> Self {
        let root = Node {
            id: root_id,
            kind: inode::DIRECTORY,
            parent: 1,
            lookups: 1,
            opens: 0,
        };
        Self {
            nodes: HashMap::from([(1, root)]),
            ids: HashMap::from([(root_id, 1)]),
            max_nodes,
        }
    }

    pub fn set_limit(&mut self, limit: usize) {
        self.max_nodes = limit;
    }

    pub fn get(&self, ino: INodeNo) -> Result<Node, Error> {
        self.nodes.get(&ino.0).cloned().ok_or(Error::Missing)
    }

    pub fn register(
        &mut self,
        parent: INodeNo,
        entry: &Entry,
        lookup: bool,
    ) -> Result<INodeNo, Error> {
        if let Some(&ino) = self.ids.get(&entry.id) {
            let n = self.nodes.get_mut(&ino).ok_or(Error::Missing)?;
            if entry.kind == inode::DIRECTORY {
                n.parent = parent.0;
            }
            if lookup {
                n.lookups = n.lookups.checked_add(1).ok_or(Error::TooLarge)?;
            }
            return Ok(INodeNo(ino));
        }
        if self.nodes.len() >= self.max_nodes {
            let stale = self.nodes.iter().find_map(|(&ino, n)| {
                (ino != 1 && n.lookups == 0 && n.opens == 0).then_some((ino, n.id))
            });
            if let Some((ino, id)) = stale {
                self.nodes.remove(&ino);
                self.ids.remove(&id);
            } else {
                return Err(Error::NoMemory);
            }
        }
        // Keep st_ino stable after FORGET/cache eviction. The 128-bit object
        // identity remains authoritative; never alias an observed hash collision.
        let ino = inode_number(entry.id);
        if self.nodes.get(&ino).is_some_and(|n| n.id != entry.id) {
            return Err(Error::Other("FUSE inode-number hash collision".into()));
        }
        self.ids.insert(entry.id, ino);
        self.nodes.insert(
            ino,
            Node {
                id: entry.id,
                kind: entry.kind,
                parent: parent.0,
                lookups: u64::from(lookup),
                opens: 0,
            },
        );
        Ok(INodeNo(ino))
    }

    pub fn forget(&mut self, ino: INodeNo, count: u64) {
        if ino.0 == 1 {
            return;
        }
        if let Some(n) = self.nodes.get_mut(&ino.0) {
            n.lookups = n.lookups.saturating_sub(count);
            if n.lookups == 0 && n.opens == 0 {
                let id = n.id;
                self.nodes.remove(&ino.0);
                self.ids.remove(&id);
            }
        }
    }

    pub fn pin(&mut self, ino: INodeNo) -> Result<(), Error> {
        self.nodes.get_mut(&ino.0).ok_or(Error::Missing)?.opens += 1;
        Ok(())
    }

    pub fn unpin(&mut self, ino: INodeNo) {
        if let Some(n) = self.nodes.get_mut(&ino.0) {
            n.opens = n.opens.saturating_sub(1);
            if ino.0 != 1 && n.opens == 0 && n.lookups == 0 {
                let id = n.id;
                self.nodes.remove(&ino.0);
                self.ids.remove(&id);
            }
        }
    }

    pub fn reparent(&mut self, id: [u8; 16], parent: INodeNo) {
        if let Some(&ino) = self.ids.get(&id)
            && let Some(n) = self.nodes.get_mut(&ino)
            && n.kind == inode::DIRECTORY
        {
            n.parent = parent.0;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reparent_updates_directory_parent_without_affecting_files() {
        let mut table = InodeTable::new([1; 16], 16);
        let dir_a = table
            .register(
                INodeNo(1),
                &Entry {
                    name: "a".into(),
                    id: [2; 16],
                    kind: inode::DIRECTORY,
                },
                true,
            )
            .unwrap();
        let dir_b = table
            .register(
                INodeNo(1),
                &Entry {
                    name: "b".into(),
                    id: [3; 16],
                    kind: inode::DIRECTORY,
                },
                true,
            )
            .unwrap();
        let child_dir = table
            .register(
                dir_a,
                &Entry {
                    name: "sub".into(),
                    id: [4; 16],
                    kind: inode::DIRECTORY,
                },
                true,
            )
            .unwrap();
        let file = table
            .register(
                dir_a,
                &Entry {
                    name: "f".into(),
                    id: [5; 16],
                    kind: inode::FILE,
                },
                true,
            )
            .unwrap();
        assert_eq!(table.get(child_dir).unwrap().parent, dir_a.0);
        table.reparent([4; 16], dir_b);
        assert_eq!(table.get(child_dir).unwrap().parent, dir_b.0);
        // Files keep their original parent entry untouched.
        table.reparent([5; 16], dir_b);
        assert_eq!(table.get(file).unwrap().parent, dir_a.0);
    }
}
