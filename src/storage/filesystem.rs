use super::hashmap::HashMap;

pub struct FileSystem {
    pub inode_table: HashMap<u64, u64>,
}
