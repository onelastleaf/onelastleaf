use super::super::{
    ACCESS, BATCH_FORGET, BMAP, COPY_FILE_RANGE, COPY_FILE_RANGE_64, CREATE, DESTROY, FALLOCATE,
    FLUSH, FORGET, FSYNC, FSYNCDIR, Flags, GETATTR, GETLK, GETXATTR, INIT, INTERRUPT, IOCTL, LINK,
    LISTXATTR, LOOKUP, LSEEK, MKDIR, MKNOD, NOTIFY_REPLY, OPEN, OPENDIR, POLL, READ, READDIR,
    READDIRPLUS, READLINK, RELEASE, RELEASEDIR, REMOVEMAPPING, REMOVEXATTR, RENAME, RENAME2, RMDIR,
    SETATTR, SETLK, SETLKW, SETUPMAPPING, SETXATTR, STATFS, STATX, SYMLINK, SYNCFS, TMPFILE,
    UNLINK, WRITE, helper, session::ParseError,
};
use super::{Extensions, Header, Payload, REQUEST_HEADER_LEN, Request, SecurityContext};

pub(in super::super) fn parse_fuse_request<'a>(
    request: &'a [u8],
    protocol_version: Option<u32>,
    capabilities: Option<Flags>,
) -> Result<Request<'a>, ParseError> {
    let Some((request_header, request_remaining)) = request.split_at_checked(REQUEST_HEADER_LEN)
    else {
        return Err(ParseError::InsufficientLength);
    };
    let Some(header) = parse_fuse_request_head(request_header) else {
        return Err(ParseError::UnknownError);
    };

    if header.len as usize != request.len() {
        return Err(ParseError::InvalidLength);
    }

    let ext_index = usize::from(header.total_extlen) * 8;

    let payload_len = request_remaining
        .len()
        .checked_sub(ext_index)
        .ok_or(ParseError::InsufficientLength)?;

    let (request_payload, request_extensions) = request_remaining.split_at(payload_len);

    let has_security_ctx: bool =
        capabilities.is_some_and(|flags| flags.contains(Flags::SECURITY_CTX));

    if matches!(
        (protocol_version, header.opcode),
        (Some(36 | 37), 6 | 8 | 9 | 35) | (Some(37), 51)
    ) && has_security_ctx
        && header.total_extlen == 0
    {
        // The legacy layout places the security context after the fixed fields
        // and NUL-terminated strings of the request body.
        let (jumped_len, string_count) = match header.opcode {
            6 => (0, 2),            // SYMLINK has a link name and target.
            8 | 35 | 51 => (16, 1), // MKNOD, CREATE, and TMPFILE each have one name.
            9 => (8, 1),            // MKDIR has one name.
            opcode => return Err(ParseError::UnexpectedOpcode(opcode)),
        };

        // Find the end of the request payload.
        let mut cursor = helper::Cursor::new(request_payload);
        cursor.skip(jumped_len)?;
        for _ in 0..string_count {
            cursor.read_until_nul()?;
        }

        // Remaining bytes have security contexts.
        let payload_end = request_payload.len() - cursor.bytes.len();
        let (body, extension_bytes) = request_payload.split_at(payload_end);

        let payload =
            parse_fuse_request_payload(header.opcode, body, protocol_version, capabilities)?;
        let extensions =
            parse_fuse_request_extensions(extension_bytes).ok_or(ParseError::InvalidExtensions)?;

        // This layout requires a security context block and permits zero entries.
        if extensions.security_contexts.is_none() || extensions.supplementary_groups.is_some() {
            return Err(ParseError::UnexpectedExtensions);
        }

        Ok(Request {
            header,
            payload,
            extensions: Some(extensions),
        })
    } else {
        let payload: Payload = parse_fuse_request_payload(
            header.opcode,
            request_payload,
            protocol_version,
            capabilities,
        )?;

        let extensions = if request_extensions.is_empty() {
            None
        } else {
            Some(
                parse_fuse_request_extensions(request_extensions)
                    .ok_or(ParseError::InvalidExtensions)?,
            )
        };

        Ok(Request {
            header,
            payload,
            extensions,
        })
    }
}

fn parse_fuse_request_head(request_head: &[u8]) -> Option<Header> {
    if request_head.len() != 40 {
        return None;
    };

    Some(Header {
        len: u32::from_ne_bytes(request_head[0..4].try_into().unwrap()),
        opcode: u32::from_ne_bytes(request_head[4..8].try_into().unwrap()),
        unique: u64::from_ne_bytes(request_head[8..16].try_into().unwrap()),
        nodeid: u64::from_ne_bytes(request_head[16..24].try_into().unwrap()),
        uid: u32::from_ne_bytes(request_head[24..28].try_into().unwrap()),
        gid: u32::from_ne_bytes(request_head[28..32].try_into().unwrap()),
        pid: u32::from_ne_bytes(request_head[32..36].try_into().unwrap()),
        total_extlen: u16::from_ne_bytes(request_head[36..38].try_into().unwrap()),
    })
}

fn parse_fuse_request_payload<'a>(
    opcode: u32,
    request_payload: &'a [u8],
    protocol_version: Option<u32>,
    capabilities: Option<Flags>,
) -> Result<Payload<'a>, ParseError> {
    let (protocol_version, capabilities) = match (protocol_version, capabilities) {
        // If protocol_version and capabilities all None, so it must before initialized
        (None, None) => {
            if opcode == INIT {
                return Payload::parse_init(request_payload);
            } else {
                return Err(ParseError::RequestBeforeInit);
            }
        }

        (Some(version), Some(flags)) => (version, flags),

        _ => return Err(ParseError::InvalidState),
    };

    match opcode {
        READLINK | STATFS | DESTROY if !request_payload.is_empty() => {
            Err(ParseError::ExcessiveLength)
        }
        LOOKUP => Payload::parse_lookup(request_payload),
        FORGET => Payload::parse_forget(request_payload),
        GETATTR => Payload::parse_getattr(request_payload, protocol_version),
        SETATTR => Payload::parse_setattr(request_payload, protocol_version),
        READLINK => Payload::parse_readlink(),
        SYMLINK => Payload::parse_symlink(request_payload),
        MKNOD => Payload::parse_mknod(request_payload, protocol_version),
        MKDIR => Payload::parse_mkdir(request_payload, protocol_version),
        UNLINK => Payload::parse_unlink(request_payload),
        RMDIR => Payload::parse_rmdir(request_payload),
        RENAME => Payload::parse_rename(request_payload),
        LINK => Payload::parse_link(request_payload),
        OPEN => Payload::parse_open(request_payload),
        READ => Payload::parse_read(request_payload, protocol_version),
        WRITE => Payload::parse_write(request_payload, protocol_version),
        STATFS => Payload::parse_statfs(),
        RELEASE => Payload::parse_release(request_payload, protocol_version),
        FSYNC => Payload::parse_fsync(request_payload),
        SETXATTR => Payload::parse_setxattr(request_payload, capabilities),
        GETXATTR => Payload::parse_getxattr(request_payload),
        LISTXATTR => Payload::parse_listxattr(request_payload),
        REMOVEXATTR => Payload::parse_removexattr(request_payload),
        FLUSH => Payload::parse_flush(request_payload, protocol_version),
        OPENDIR => Payload::parse_opendir(request_payload),
        READDIR => Payload::parse_readdir(request_payload, protocol_version),
        RELEASEDIR => Payload::parse_releasedir(request_payload, protocol_version),
        FSYNCDIR => Payload::parse_fsyncdir(request_payload),
        GETLK => Payload::parse_getlk(request_payload, protocol_version),
        SETLK => Payload::parse_setlk(request_payload, protocol_version),
        SETLKW => Payload::parse_setlkw(request_payload, protocol_version),
        ACCESS => Payload::parse_access(request_payload),
        CREATE => Payload::parse_create(request_payload, protocol_version),
        INTERRUPT => Payload::parse_interrupt(request_payload),
        BMAP => Payload::parse_bmap(request_payload),
        DESTROY => Payload::parse_destroy(),
        IOCTL => Payload::parse_ioctl(request_payload),
        POLL => Payload::parse_poll(request_payload, protocol_version),
        NOTIFY_REPLY => Payload::parse_notify_reply(request_payload),
        BATCH_FORGET => Payload::parse_batch_forget(request_payload),
        FALLOCATE => Payload::parse_fallocate(request_payload),
        READDIRPLUS => Payload::parse_readdir_plus(request_payload),
        RENAME2 => Payload::parse_rename2(request_payload),
        LSEEK => Payload::parse_lseek(request_payload),
        COPY_FILE_RANGE => Payload::parse_copy_file_range(request_payload),
        SETUPMAPPING => Payload::parse_setupmapping(request_payload),
        REMOVEMAPPING => Payload::parse_removemapping(request_payload),
        SYNCFS => Payload::parse_syncfs(request_payload),
        TMPFILE => Payload::parse_tmpfile(request_payload),
        STATX => Payload::parse_statx(request_payload),
        COPY_FILE_RANGE_64 => Payload::parse_copy_file_range64(request_payload),
        _ => Err(ParseError::UnsupportedOpcode(opcode)),
    }
}

fn parse_fuse_request_extensions<'a>(request_extensions: &'a [u8]) -> Option<Extensions<'a>> {
    const FUSE_MAX_NR_SECCTX: u32 = 31;
    const FUSE_EXT_GROUPS: u32 = 32;

    let mut cursor = helper::Cursor::new(request_extensions);
    let mut extensions = Extensions {
        security_contexts: None,
        supplementary_groups: None,
    };

    while !cursor.finish() {
        let size = cursor.u32().ok()? as usize;
        let kind = cursor.u32().ok()?;
        if !size.is_multiple_of(8) {
            return None;
        }
        let mut extension = helper::Cursor::new(cursor.take(size.checked_sub(8)?).ok()?);

        match kind {
            0..=FUSE_MAX_NR_SECCTX if extensions.security_contexts.is_none() => {
                let mut contexts = Vec::with_capacity(kind as usize);
                for _ in 0..kind {
                    let label_len = extension.u32().ok()? as usize;
                    extension.skip(4).ok()?;
                    let name = extension.read_until_nul().ok()?;
                    let label = extension.take(label_len).ok()?;

                    let entry_len = 8 + name.len() + 1 + label_len;
                    extension
                        .skip(entry_len.next_multiple_of(8) - entry_len)
                        .ok()?;
                    contexts.push(SecurityContext { name, label });
                }
                extensions.security_contexts = Some(contexts);
            }
            FUSE_EXT_GROUPS if extensions.supplementary_groups.is_none() => {
                let group_count = extension.u32().ok()? as usize;
                let groups_len = group_count.checked_mul(4)?;
                let groups = extension.take(groups_len).ok()?;
                let data_len = 4 + groups_len;
                extension
                    .skip(data_len.next_multiple_of(8) - data_len)
                    .ok()?;

                let (groups, _) = groups.as_chunks::<4>();
                extensions.supplementary_groups =
                    Some(groups.iter().copied().map(u32::from_ne_bytes).collect());
            }
            _ => return None,
        }

        if !extension.finish() {
            return None;
        }
    }

    Some(extensions)
}
