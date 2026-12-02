use super::super::{Flags, InitConfig, LockType, SUPPORTED_PROTOCOL_MINOR, request};
use super::{
    Attr, AttrResult, BmapResult, CopyFileRangeResult, CreateResult, DirEntry, EntryResult,
    IoctlResult, LockResult, LseekResult, MAX_REPLY_PAYLOAD_LEN, OpenResult, Payload, PollResult,
    ReadResult, ReaddirPlusResult, ReaddirResult, ReadlinkResult, StatfsResult, StatxResult,
    WriteResult, XattrResult,
};
use nix::{
    errno::Errno,
    libc::{S_IFDIR, S_IFMT},
};

pub(in super::super) fn serialize_reply(
    payload: Payload,
    protocol_version: Option<u32>,
    capabilities: Option<Flags>,
    dirent_name_max: usize,
) -> Result<Vec<u8>, Errno> {
    let protocol_version = protocol_version.ok_or(Errno::EPROTO)?;
    let capabilities = capabilities.ok_or(Errno::EPROTO)?;
    let mut bytes = Vec::new();
    match payload {
        Payload::Empty => bytes = serialize_empty(),
        Payload::Entry(entry) => {
            serialize_entry(&mut bytes, &entry, protocol_version, capabilities)?
        }
        Payload::Attr(attr) => serialize_attr(&mut bytes, &attr, protocol_version, capabilities)?,
        Payload::Readlink(readlink) => bytes = serialize_readlink(readlink),
        Payload::Open(open) => serialize_open(&mut bytes, &open, protocol_version, capabilities)?,
        Payload::Read(read) => bytes = serialize_read(read),
        Payload::Write(write) => serialize_write(&mut bytes, write),
        Payload::Statfs(statfs) => serialize_statfs(&mut bytes, &statfs, protocol_version),
        Payload::Xattr(xattr) => bytes = serialize_xattr(xattr),
        Payload::Readdir(readdir) => serialize_readdir(&mut bytes, &readdir, dirent_name_max)?,
        Payload::Lock(lock) => serialize_lock(&mut bytes, &lock)?,
        Payload::Create(create) => {
            serialize_create(&mut bytes, &create, protocol_version, capabilities)?
        }
        Payload::Bmap(bmap) => serialize_bmap(&mut bytes, bmap),
        Payload::Ioctl(ioctl) => serialize_ioctl(&mut bytes, ioctl)?,
        Payload::Poll(poll) => serialize_poll(&mut bytes, poll),
        Payload::ReaddirPlus(readdir) => serialize_readdir_plus(
            &mut bytes,
            &readdir,
            protocol_version,
            capabilities,
            dirent_name_max,
        )?,
        Payload::Lseek(lseek) => serialize_lseek(&mut bytes, lseek),
        Payload::Statx(statx) => serialize_statx(&mut bytes, statx),
        Payload::CopyFileRange64(copy) => serialize_copy_file_range64(&mut bytes, copy),
    }

    if bytes.len() > MAX_REPLY_PAYLOAD_LEN {
        return Err(Errno::EOVERFLOW);
    }
    Ok(bytes)
}

// After confirming major version 7, encode the INIT reply and return the selected config.
#[inline]
pub(in super::super) fn serialize_init(
    kernel: &request::InitPayload,
    mut config: InitConfig,
) -> (InitConfig, Vec<u8>) {
    const MIN_MAX_WRITE: u32 = 4096;

    let minor = kernel
        .minor
        .min(config.protocol_version)
        .min(SUPPORTED_PROTOCOL_MINOR);
    config.protocol_version = minor;
    let supported_flags = kernel.flags & Flags::at_minor(minor);
    config.flags &= supported_flags;
    if !supported_flags.contains(Flags::INIT_EXT) {
        config.flags &= Flags::from_bits_truncate(u64::from(u32::MAX));
    }
    config
        .flags
        .set(Flags::INIT_EXT, config.flags.bits() >> 32 != 0);

    config.max_write = if minor < 5 {
        MIN_MAX_WRITE
    } else {
        config.max_write.max(MIN_MAX_WRITE)
    };
    if minor < 6 {
        config.max_readahead = 0;
    }
    if minor < 13 {
        config.max_background = 0;
        config.congestion_threshold = 0;
    }
    if minor < 23 {
        config.time_gran = 0;
    }

    if !config.flags.contains(Flags::MAX_PAGES) {
        config.max_pages = 0;
    }
    if !config.flags.contains(Flags::MAP_ALIGNMENT) {
        config.map_alignment = 0;
    }
    if !config
        .flags
        .intersects(Flags::PASSTHROUGH | Flags::PASSTHROUGH_V2)
    {
        config.max_stack_depth = 0;
    }
    if !config.flags.contains(Flags::REQUEST_TIMEOUT) {
        config.request_timeout = 0;
    }

    let mut bytes = Vec::with_capacity(64);
    bytes.extend_from_slice(&7u32.to_ne_bytes());
    bytes.extend_from_slice(&minor.to_ne_bytes());
    if minor < 5 {
        return (config, bytes);
    }

    let flags = config.flags.bits();
    bytes.extend_from_slice(&config.max_readahead.to_ne_bytes());
    // This word is reserved in FUSE 7.5 and should be zero; the 7.5 kernel ignores any flag
    // bits written here. Technically there is an issue here because the FUSE 7.5 kernel marks
    // bits 8–20 as unused, but valid values may be filled in there; since the FUSE kernel
    // ignores this value, it's not a big deal, so I won't change it.
    bytes.extend_from_slice(&(flags as u32).to_ne_bytes());
    bytes.extend_from_slice(&config.max_background.to_ne_bytes());
    bytes.extend_from_slice(&config.congestion_threshold.to_ne_bytes());
    bytes.extend_from_slice(&config.max_write.to_ne_bytes());
    if minor < 23 {
        return (config, bytes);
    }

    let flags2 = (flags >> 32) as u32;
    bytes.extend_from_slice(&config.time_gran.to_ne_bytes());
    bytes.extend_from_slice(&config.max_pages.to_ne_bytes());
    bytes.extend_from_slice(&config.map_alignment.to_ne_bytes());
    bytes.extend_from_slice(&flags2.to_ne_bytes());
    bytes.extend_from_slice(&config.max_stack_depth.to_ne_bytes());
    bytes.extend_from_slice(&config.request_timeout.to_ne_bytes());
    bytes.extend_from_slice(&[0; 22]);
    (config, bytes)
}

#[inline]
fn serialize_empty() -> Vec<u8> {
    Vec::new()
}

#[inline]
fn serialize_entry(
    bytes: &mut Vec<u8>,
    entry: &EntryResult,
    protocol_version: u32,
    capabilities: Flags,
) -> Result<(), Errno> {
    bytes.extend_from_slice(&entry.nodeid.to_ne_bytes());
    bytes.extend_from_slice(&entry.generation.to_ne_bytes());
    bytes.extend_from_slice(&entry.entry_valid.to_ne_bytes());
    bytes.extend_from_slice(&entry.attr_valid.to_ne_bytes());
    bytes.extend_from_slice(&entry.entry_valid_nsec.to_ne_bytes());
    bytes.extend_from_slice(&entry.attr_valid_nsec.to_ne_bytes());
    serialize_inode_attr(bytes, &entry.attr, protocol_version, capabilities)
}

#[inline]
fn serialize_attr(
    bytes: &mut Vec<u8>,
    result: &AttrResult,
    protocol_version: u32,
    capabilities: Flags,
) -> Result<(), Errno> {
    bytes.extend_from_slice(&result.attr_valid.to_ne_bytes());
    bytes.extend_from_slice(&result.attr_valid_nsec.to_ne_bytes());
    bytes.extend_from_slice(&[0; 4]);
    serialize_inode_attr(bytes, &result.attr, protocol_version, capabilities)
}

#[inline]
fn serialize_inode_attr(
    bytes: &mut Vec<u8>,
    attr: &Attr,
    protocol_version: u32,
    capabilities: Flags,
) -> Result<(), Errno> {
    const FUSE_ATTR_SUBMOUNT: u32 = 1 << 0;

    if attr.flags & FUSE_ATTR_SUBMOUNT != 0
        && (protocol_version < 32
            || !capabilities.contains(Flags::SUBMOUNTS)
            || attr.mode & S_IFMT != S_IFDIR)
    {
        return Err(Errno::EIO);
    }

    bytes.extend_from_slice(&attr.ino.to_ne_bytes());
    bytes.extend_from_slice(&attr.size.to_ne_bytes());
    bytes.extend_from_slice(&attr.blocks.to_ne_bytes());
    bytes.extend_from_slice(&attr.atime.to_ne_bytes());
    bytes.extend_from_slice(&attr.mtime.to_ne_bytes());
    bytes.extend_from_slice(&attr.ctime.to_ne_bytes());
    bytes.extend_from_slice(&attr.atimensec.to_ne_bytes());
    bytes.extend_from_slice(&attr.mtimensec.to_ne_bytes());
    bytes.extend_from_slice(&attr.ctimensec.to_ne_bytes());
    bytes.extend_from_slice(&attr.mode.to_ne_bytes());
    bytes.extend_from_slice(&attr.nlink.to_ne_bytes());
    bytes.extend_from_slice(&attr.uid.to_ne_bytes());
    bytes.extend_from_slice(&attr.gid.to_ne_bytes());
    bytes.extend_from_slice(&attr.rdev.to_ne_bytes());
    if protocol_version >= 9 {
        let flags = if protocol_version >= 32 {
            attr.flags
        } else {
            0
        };
        bytes.extend_from_slice(&attr.blksize.to_ne_bytes());
        bytes.extend_from_slice(&flags.to_ne_bytes());
    }
    Ok(())
}

#[inline]
fn serialize_readlink(readlink: ReadlinkResult) -> Vec<u8> {
    readlink.target
}

#[inline]
fn serialize_open(
    bytes: &mut Vec<u8>,
    open: &OpenResult,
    protocol_version: u32,
    capabilities: Flags,
) -> Result<(), Errno> {
    const FOPEN_DIRECT_IO: u32 = 1 << 0;
    const FOPEN_NOFLUSH: u32 = 1 << 5;
    const FOPEN_PARALLEL_DIRECT_WRITES: u32 = 1 << 6;
    const FOPEN_PASSTHROUGH: u32 = 1 << 7;
    const FOPEN_PASSTHROUGH_MASK: u32 =
        FOPEN_PASSTHROUGH | FOPEN_DIRECT_IO | FOPEN_PARALLEL_DIRECT_WRITES | FOPEN_NOFLUSH;

    if open.backing_id_64 != 0 {
        return Err(Errno::EIO);
    }

    if open.open_flags & FOPEN_PASSTHROUGH != 0 {
        if protocol_version < 40
            || !capabilities.contains(Flags::PASSTHROUGH)
            || open.backing_id <= 0
            || open.open_flags & !FOPEN_PASSTHROUGH_MASK != 0
        {
            return Err(Errno::EIO);
        }
    } else if open.backing_id != 0 {
        return Err(Errno::EIO);
    }

    bytes.extend_from_slice(&open.fh.to_ne_bytes());
    bytes.extend_from_slice(&open.open_flags.to_ne_bytes());
    bytes.extend_from_slice(&open.backing_id.to_ne_bytes());
    Ok(())
}

#[inline]
fn serialize_read(read: ReadResult) -> Vec<u8> {
    read.data
}

#[inline]
fn serialize_write(bytes: &mut Vec<u8>, write: WriteResult) {
    bytes.extend_from_slice(&write.size.to_ne_bytes());
    bytes.extend_from_slice(&[0; 4]);
}

#[inline]
fn serialize_statfs(bytes: &mut Vec<u8>, statfs: &StatfsResult, protocol_version: u32) {
    let stats = &statfs.stats;
    bytes.extend_from_slice(&stats.blocks.to_ne_bytes());
    bytes.extend_from_slice(&stats.free_blocks.to_ne_bytes());
    bytes.extend_from_slice(&stats.available_blocks.to_ne_bytes());
    bytes.extend_from_slice(&stats.files.to_ne_bytes());
    bytes.extend_from_slice(&stats.free_inodes.to_ne_bytes());
    bytes.extend_from_slice(&stats.block_size.to_ne_bytes());
    bytes.extend_from_slice(&stats.namelen.to_ne_bytes());
    if protocol_version >= 4 {
        bytes.extend_from_slice(&stats.fragment_size.to_ne_bytes());
        bytes.extend_from_slice(&[0; 28]);
    }
}

#[inline]
fn serialize_xattr(xattr: XattrResult) -> Vec<u8> {
    match xattr {
        XattrResult::Size(size) => {
            let mut bytes = Vec::with_capacity(8);
            bytes.extend_from_slice(&size.to_ne_bytes());
            bytes.extend_from_slice(&[0; 4]);
            bytes
        }
        XattrResult::Data(data) => data,
    }
}

#[inline]
fn serialize_readdir(
    bytes: &mut Vec<u8>,
    readdir: &ReaddirResult,
    max_name_len: usize,
) -> Result<(), Errno> {
    for entry in &readdir.entries {
        serialize_dirent(bytes, entry, max_name_len)?;
    }
    Ok(())
}

#[inline]
fn serialize_lock(bytes: &mut Vec<u8>, result: &LockResult) -> Result<(), Errno> {
    let lock = &result.lock;
    if lock.lock_type != LockType::Unlock && (lock.start > lock.end || lock.end > i64::MAX as u64) {
        return Err(Errno::EIO);
    }
    bytes.extend_from_slice(&lock.start.to_ne_bytes());
    bytes.extend_from_slice(&lock.end.to_ne_bytes());
    bytes.extend_from_slice(&(lock.lock_type as u32).to_ne_bytes());
    bytes.extend_from_slice(&lock.pid.to_ne_bytes());
    Ok(())
}

#[inline]
fn serialize_create(
    bytes: &mut Vec<u8>,
    create: &CreateResult,
    protocol_version: u32,
    capabilities: Flags,
) -> Result<(), Errno> {
    serialize_entry(bytes, &create.entry, protocol_version, capabilities)?;
    serialize_open(bytes, &create.open, protocol_version, capabilities)
}

#[inline]
fn serialize_bmap(bytes: &mut Vec<u8>, bmap: BmapResult) {
    bytes.extend_from_slice(&bmap.block.to_ne_bytes());
}

#[inline]
fn serialize_ioctl(bytes: &mut Vec<u8>, ioctl: IoctlResult) -> Result<(), Errno> {
    const IOCTL_OUT_LEN: usize = 16;

    // Regular FUSE file and directory ioctls do not allow FUSE_IOCTL_RETRY.
    let IoctlResult::Complete { result, data } = ioctl else {
        return Err(Errno::EIO);
    };
    if data.len() > MAX_REPLY_PAYLOAD_LEN - IOCTL_OUT_LEN {
        return Err(Errno::EOVERFLOW);
    }
    bytes
        .try_reserve_exact(IOCTL_OUT_LEN + data.len())
        .map_err(|_| Errno::ENOMEM)?;
    bytes.extend_from_slice(&result.to_ne_bytes());
    bytes.extend_from_slice(&[0; 12]);
    bytes.extend_from_slice(&data);
    Ok(())
}

#[inline]
fn serialize_poll(bytes: &mut Vec<u8>, poll: PollResult) {
    bytes.extend_from_slice(&poll.revents.bits().to_ne_bytes());
    bytes.extend_from_slice(&[0; 4]);
}

#[inline]
fn serialize_readdir_plus(
    bytes: &mut Vec<u8>,
    readdir: &ReaddirPlusResult,
    protocol_version: u32,
    capabilities: Flags,
    max_name_len: usize,
) -> Result<(), Errno> {
    if protocol_version < 21 || !capabilities.contains(Flags::DO_READDIRPLUS) {
        return Err(Errno::EIO);
    }
    for entry in &readdir.entries {
        match &entry.entry {
            Some(inode) if inode.nodeid != 0 => {
                serialize_entry(bytes, inode, protocol_version, capabilities)?
            }
            Some(_) => return Err(Errno::EIO),
            None => bytes.extend_from_slice(&[0; 128]),
        }
        serialize_dirent(bytes, &entry.dirent, max_name_len)?;
    }
    Ok(())
}

#[inline]
fn serialize_lseek(bytes: &mut Vec<u8>, lseek: LseekResult) {
    bytes.extend_from_slice(&lseek.offset.to_ne_bytes());
}

#[inline]
fn serialize_statx(bytes: &mut Vec<u8>, statx: StatxResult) {
    bytes.extend_from_slice(&statx.attr_valid.to_ne_bytes());
    bytes.extend_from_slice(&statx.attr_valid_nsec.to_ne_bytes());
    bytes.extend_from_slice(&[0; 20]);

    let stat = statx.stat;
    bytes.extend_from_slice(&stat.mask.to_ne_bytes());
    bytes.extend_from_slice(&stat.blksize.to_ne_bytes());
    bytes.extend_from_slice(&stat.attributes.to_ne_bytes());
    bytes.extend_from_slice(&stat.nlink.to_ne_bytes());
    bytes.extend_from_slice(&stat.uid.to_ne_bytes());
    bytes.extend_from_slice(&stat.gid.to_ne_bytes());
    bytes.extend_from_slice(&stat.mode.to_ne_bytes());
    bytes.extend_from_slice(&[0; 2]);
    bytes.extend_from_slice(&stat.ino.to_ne_bytes());
    bytes.extend_from_slice(&stat.size.to_ne_bytes());
    bytes.extend_from_slice(&stat.blocks.to_ne_bytes());
    bytes.extend_from_slice(&stat.attributes_mask.to_ne_bytes());
    for time in [stat.atime, stat.btime, stat.ctime, stat.mtime] {
        bytes.extend_from_slice(&time.tv_sec.to_ne_bytes());
        bytes.extend_from_slice(&time.tv_nsec.to_ne_bytes());
        bytes.extend_from_slice(&[0; 4]);
    }
    bytes.extend_from_slice(&stat.rdev_major.to_ne_bytes());
    bytes.extend_from_slice(&stat.rdev_minor.to_ne_bytes());
    bytes.extend_from_slice(&stat.dev_major.to_ne_bytes());
    bytes.extend_from_slice(&stat.dev_minor.to_ne_bytes());
    bytes.extend_from_slice(&[0; 112]);
}

#[inline]
fn serialize_copy_file_range64(bytes: &mut Vec<u8>, copy: CopyFileRangeResult) {
    bytes.extend_from_slice(&copy.bytes_copied.to_ne_bytes());
}

#[inline]
fn serialize_dirent(
    bytes: &mut Vec<u8>,
    entry: &DirEntry,
    max_name_len: usize,
) -> Result<(), Errno> {
    const DIRENT_HEADER_LEN: usize = 24;

    if entry.name.is_empty()
        || entry.name.len() > max_name_len
        || entry.name.contains(&0)
        || entry.name.contains(&b'/')
    {
        return Err(Errno::EIO);
    }
    let name_len = u32::try_from(entry.name.len()).map_err(|_| Errno::EOVERFLOW)?;
    let record_end = bytes
        .len()
        .checked_add(DIRENT_HEADER_LEN)
        .and_then(|end| end.checked_add(entry.name.len()))
        .and_then(|end| end.checked_next_multiple_of(8))
        .filter(|&end| end <= MAX_REPLY_PAYLOAD_LEN)
        .ok_or(Errno::EOVERFLOW)?;

    bytes
        .try_reserve(record_end - bytes.len())
        .map_err(|_| Errno::ENOMEM)?;
    bytes.extend_from_slice(&entry.ino.to_ne_bytes());
    bytes.extend_from_slice(&entry.offset.to_ne_bytes());
    bytes.extend_from_slice(&name_len.to_ne_bytes());
    bytes.extend_from_slice(&entry.file_type.to_ne_bytes());
    bytes.extend_from_slice(&entry.name);
    bytes.resize(record_end, 0);
    Ok(())
}
