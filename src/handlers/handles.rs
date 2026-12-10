//! Open file/directory handle table and per-inode working-session registry.
use fuser::{FileHandle, INodeNo, OpenFlags};
use simultafs::volume::{Error, FileSession, resources::Memory};
use std::{
    collections::{BTreeMap, HashMap},
    sync::{Arc, Mutex, Weak},
};

pub(super) type Session = Arc<Mutex<FileSession>>;

pub(super) struct OpenFile {
    pub(super) session: Session,
    pub(super) id: [u8; 16],
    generation: Option<u64>,
    pub(super) ino: u64,
    flags: OpenFlags,
    _memory: Memory,
}

struct LocalFile {
    session: Weak<Mutex<FileSession>>,
    generations: BTreeMap<u64, usize>,
    handles: usize,
}

#[derive(Clone)]
pub(super) struct DirCursor {
    pub id: [u8; 16],
    pub ino: INodeNo,
    pub offset: u64,
    pub after: Option<String>,
    pub _memory: Arc<Memory>,
}

pub(super) struct HandleTable {
    next_handle: u64,
    handles: HashMap<u64, OpenFile>,
    // Handles own the working state. Weak entries let the last close release
    // its spool while serializing concurrent opens onto one state per inode.
    files: HashMap<[u8; 16], LocalFile>,
    directories: HashMap<u64, DirCursor>,
    max_files: usize,
}

impl HandleTable {
    pub fn new(max_files: usize) -> Self {
        Self {
            next_handle: 1,
            handles: HashMap::new(),
            files: HashMap::new(),
            directories: HashMap::new(),
            max_files,
        }
    }

    pub fn set_limit(&mut self, limit: usize) {
        self.max_files = limit;
    }

    pub fn active_session(&self, id: &[u8; 16]) -> Option<Session> {
        self.files.get(id).and_then(|file| file.session.upgrade())
    }

    pub fn ensure_file_capacity(&mut self) -> bool {
        if self.files.len() < self.max_files {
            return true;
        }
        self.files
            .retain(|_, file| file.handles != 0 || file.session.strong_count() != 0);
        self.files.len() < self.max_files
    }

    pub fn register_local_file(&mut self, id: [u8; 16], session: &Session) {
        self.files.insert(
            id,
            LocalFile {
                session: Arc::downgrade(session),
                generations: BTreeMap::new(),
                handles: 0,
            },
        );
    }

    pub fn insert_file_handle(
        &mut self,
        id: [u8; 16],
        ino: INodeNo,
        session: Session,
        generation: Option<u64>,
        flags: OpenFlags,
        memory: Memory,
    ) -> FileHandle {
        let fh = self.next_handle;
        self.next_handle += 1;
        let local = self.files.get_mut(&id).expect("active local file");
        local.handles += 1;
        if let Some(generation) = generation {
            *local.generations.entry(generation).or_default() += 1;
        }
        self.handles.insert(
            fh,
            OpenFile {
                session,
                id,
                generation,
                ino: ino.0,
                flags,
                _memory: memory,
            },
        );
        FileHandle(fh)
    }

    pub fn file_session(&self, fh: FileHandle) -> Result<Session, Error> {
        self.handles
            .get(&fh.0)
            .map(|handle| handle.session.clone())
            .ok_or(Error::Missing)
    }

    pub fn copy_handle(&self, ino: INodeNo, fh: FileHandle) -> Result<(Session, OpenFlags), Error> {
        self.handles
            .get(&fh.0)
            .filter(|handle| handle.ino == ino.0)
            .map(|handle| (handle.session.clone(), handle.flags))
            .ok_or_else(|| std::io::Error::from_raw_os_error(libc::EBADF).into())
    }

    pub fn writeback_handle(&self, fh: FileHandle) -> Result<([u8; 16], Session), Error> {
        self.handles
            .get(&fh.0)
            .map(|h| (h.id, h.session.clone()))
            .ok_or(Error::Missing)
    }

    pub fn cache_handle(&self, fh: FileHandle) -> Result<(Session, u64), Error> {
        let handle = self.handles.get(&fh.0).ok_or(Error::Missing)?;
        // The kernel may choose another writable mapping's FH for a dirty
        // page. Fence against the oldest mmap-capable (O_RDWR) open, rather
        // than the guessed FH. Read-only/private mappings cannot dirty the file.
        let generation = *self
            .files
            .get(&handle.id)
            .and_then(|file| file.generations.first_key_value())
            .ok_or(Error::Missing)?
            .0;
        Ok((handle.session.clone(), generation))
    }

    pub fn remove_file_handle(&mut self, fh: FileHandle) -> Option<(OpenFile, bool)> {
        let handle = self.handles.remove(&fh.0)?;
        let last = if let Some(file) = self.files.get_mut(&handle.id) {
            file.handles -= 1;
            if let Some(generation) = handle.generation
                && let Some(count) = file.generations.get_mut(&generation)
            {
                *count -= 1;
                if *count == 0 {
                    file.generations.remove(&generation);
                }
            }
            file.handles == 0
        } else {
            false
        };
        Some((handle, last))
    }

    pub fn prune_local_file_if_last(&mut self, id: [u8; 16], session: &Session) {
        if self.files.get(&id).is_some_and(|file| file.handles == 0)
            && Arc::strong_count(session) == 1
        {
            self.files.remove(&id);
        }
    }

    pub fn insert_dir(&mut self, cursor: DirCursor) -> FileHandle {
        let fh = self.next_handle;
        self.next_handle += 1;
        self.directories.insert(fh, cursor);
        FileHandle(fh)
    }

    pub fn dir_cursor(&self, fh: FileHandle) -> Result<DirCursor, Error> {
        self.directories.get(&fh.0).cloned().ok_or(Error::Missing)
    }

    pub fn save_dir_cursor(&mut self, fh: FileHandle, cursor: DirCursor) {
        self.directories.insert(fh.0, cursor);
    }

    pub fn remove_dir(&mut self, fh: FileHandle) -> Option<DirCursor> {
        self.directories.remove(&fh.0)
    }
}
