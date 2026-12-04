use super::hashmap::HashMap;

pub struct FileSystem {
    pub inode_table: HashMap<u64, Inode>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Inode {
    pub size: u64,
    pub kind: Kind,
    pub mode: u16,

    pub uid: u32,
    pub gid: u32,
    pub nlink: u32,

    pub atime_sec: i64,
    pub mtime_sec: i64,
    pub ctime_sec: i64,

    pub atime_nsec: u32,
    pub mtime_nsec: u32,
    pub ctime_nsec: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Text,
    Binary,
}
