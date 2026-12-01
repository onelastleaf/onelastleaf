pub use super::mount::MountOptions;

use super::{
    ACCESS, BATCH_FORGET, BMAP, COPY_FILE_RANGE, COPY_FILE_RANGE_64, CREATE, DESTROY, FALLOCATE,
    FLUSH, FORGET, FSYNC, FSYNCDIR, GETATTR, GETLK, GETXATTR, INIT, INTERRUPT, IOCTL, LINK,
    LISTXATTR, LOOKUP, LSEEK, MKDIR, MKNOD, NOTIFY_REPLY, OPEN, OPENDIR, POLL, READ, READDIR,
    READDIRPLUS, READLINK, RELEASE, RELEASEDIR, REMOVEMAPPING, REMOVEXATTR, RENAME, RENAME2, RMDIR,
    SETATTR, SETLK, SETLKW, SETUPMAPPING, SETXATTR, STATFS, STATX, SYMLINK, SYNCFS, TMPFILE,
    UNLINK, WRITE,
};
use super::{Flags, helper, mount::Mount, reply, request};
use nix::{
    errno::Errno,
    libc::{PATH_MAX, S_IFDIR, S_IFMT},
    poll::{PollFd, PollFlags, PollTimeout, poll},
    sys::eventfd::{EfdFlags, EventFd},
    sys::utsname::uname,
    unistd::read,
};
use std::{
    fs::File,
    io::{self, IoSlice, Read, Write},
    os::fd::AsFd,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    path::PathBuf,
    sync::{Arc, mpsc, nonpoison::Mutex},
    thread::{self, JoinHandle},
};

use super::{FileSystem, InitConfig, LockType, SUPPORTED_PROTOCOL_MINOR};

pub(super) const REQUEST_HEADER_LEN: usize = 40;
const REPLY_HEADER_LEN: usize = 16;
// fuse_out_header.len includes both the header and the payload.
const MAX_REPLY_PAYLOAD_LEN: usize = u32::MAX as usize - REPLY_HEADER_LEN;
const LEGACY_DIRENT_NAME_MAX: usize = 1024;
// Linux's FUSE_MIN_READ_BUFFER is the minimum read buffer size for /dev/fuse.
const MIN_READ_BUFFER_LEN: usize = 8192;
// Why this constant? First, we need to understand that for a daemon to read requests from the
// kernel, it must preallocate a buffer. Even though it doesn't know how large the next request will
// be, it has to impose a size limit, and anything exceeding that size must be rejected. This cannot
// be changed.
//
// But how is this maximum size set? Where does it come from? The answer is that it is determined
// jointly by the `max_write` parameter and an extra space called ROOM (this constant lol). For
// example, if `max_write` is set to 4 KiB and the extra space ROOM is set to 4 KiB, the total
// buffer reserved is 8 KiB.
//
// Naturally, one might ask: what if there is a request larger than this 8 KiB? For example,
// `FUSE_SETXATTR` can exceed 8 KiB; the maximum request size for `FUSE_SETXATTR` is 65,840 bytes.
// The answer, of course, is that there's not much you can do. The kernel will simply reject the
// userspace process that issued this request. That userspace process will fail outright. In effect,
// the responsibility is shifted to the caller.
const READ_BUFFER_HEADER_ROOM: usize = 4096;

pub(super) type PendingReply = (u64, Result<reply::Payload, Errno>);

enum RequestLoopExit {
    Unmounted,
    Disconnected,
}

pub struct Session<FS: FileSystem> {
    filesystem: Arc<FS>,
    mount_point: PathBuf,
    mount_options: MountOptions,
    protocol_version: Option<u32>,
    capabilities: Option<Flags>,
    dirent_name_max: usize,
}

pub struct Handle {
    pub thread: JoinHandle<io::Result<()>>,
    pub state: Arc<Mutex<HandleState>>,
}

impl Handle {
    /// Look up the current visible mount point of the running session.
    ///
    /// Returns [`io::ErrorKind::NotFound`] during initialization, after the session stops, or
    /// when the mount has disappeared or is covered by another mount.
    pub fn mount_point(&self) -> io::Result<PathBuf> {
        let mounted = self.state.lock().mount.clone();
        let mounted = mounted.ok_or(Errno::ENOENT)?;
        match mounted.current_mount_point() {
            Ok(Some(path)) => Ok(path),
            Ok(None) => Err(Errno::ENOENT.into()),
            Err((_, error)) => Err(error),
        }
    }

    /// Ask the session thread to stop and clean up its mount.
    ///
    /// **Did the request go through?** `Ok(())` means the request was recorded. A wakeup was
    /// sent, or one was already waiting. `Err(error)` means the wakeup failed. The request is
    /// still recorded.
    ///
    /// **What happened to the mount?** Call `handle.thread.join()` to wait for the thread.
    /// If it returns `Ok(Ok(()))`, the session stopped and closed its FUSE device. There are
    /// three cases.
    ///
    /// - The session's mount was on top. The session removed it from the path.
    /// - The session's mount was already gone. There was nothing to unmount.
    /// - Another mount hid the session's mount. The session left both in place.
    ///
    /// What if someone removes the top mount later? The old FUSE mount can show up again.
    /// Operations that need the stopped session will fail.
    ///
    /// **What if the session fails?** If `join()` returns `Ok(Err(error))`, the session
    /// returned an error. For example, it could not read the mount table or unmount its
    /// filesystem. The `error` field of [`HandleState`] gives you the kind of session error.
    /// If the request loop panics, the session closes the FUSE device and attempts to unmount.
    /// `join()` itself returns `Err` with the original panic. Check `error` for any cleanup
    /// failure.
    pub fn request_unmount(&self) -> io::Result<()> {
        let wake_fd = {
            let mut state = self.state.lock();
            state.unmount_requested = true;
            Arc::clone(&state.wake_fd)
        };

        match wake_fd.write(1) {
            Ok(_) | Err(Errno::EAGAIN) => Ok(()),
            Err(error) => Err(error.into()),
        }
    }
}

pub struct HandleState {
    pub status: Status,
    pub error: Option<SessionError>,
    pub negotiated_config: Option<Flags>,
    mount: Option<Arc<Mount>>,
    unmount_requested: bool,
    wake_fd: Arc<EventFd>,
}

impl HandleState {
    fn stop_with_error(&mut self, error: SessionError) {
        self.status = Status::Stopped;
        self.error = Some(error);
        self.mount = None;
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Initializing,
    Running,
    Stopped,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SessionError {
    NoFuseFile,
    ResolveMountPointFailed,
    MountPermissionDenied,
    MountPointBusy,
    MountSyscallFailed,
    ReadMountInfoFailed,
    ParseMountInfoFailed,
    AmbiguousMountSource,
    CannotReadFuse,
    ShortRead,
    CannotWriteFuse,
    CannotParseRequest,
    InitFailed,
    RequestLoopSetupFailed,
    PollFailed,
    WakeFdFailed,
    UnmountFailed,
    Panicked,
    UnknownError,
}

impl std::fmt::Display for SessionError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(match self {
            Self::NoFuseFile => {
                "/dev/fuse cannot be opened. Please check possible permission settings."
            }
            Self::ResolveMountPointFailed => "Failed to resolve the FUSE mount point.",
            Self::MountPermissionDenied => "Permission denied while mounting the FUSE filesystem.",
            Self::MountPointBusy => "The FUSE mount point is busy.",
            Self::MountSyscallFailed => "The mount system call failed.",
            Self::ReadMountInfoFailed => "Failed to read /proc/self/mountinfo.",
            Self::ParseMountInfoFailed => "Failed to parse /proc/self/mountinfo.",
            Self::AmbiguousMountSource => {
                "Multiple FUSE root mounts use the session's mount `fsname`. This is impossible, unless bind mount."
            },
            Self::CannotReadFuse => {
                "Failed to read data from /dev/fuse; the Linux kernel may have encountered a runtime issue."
            }
            Self::ShortRead => "Read from /dev/fuse returned an incomplete request header.",
            Self::CannotWriteFuse => "Failed to write a reply to /dev/fuse.",
            Self::CannotParseRequest => {
                "Failed to parse the FUSE protocol request; the Linux kernel may have encountered a runtime issue."
            }
            Self::InitFailed => "Failed to initialize the FUSE session.",
            Self::RequestLoopSetupFailed => "Failed to prepare the FUSE request loop.",
            Self::PollFailed => "Failed to wait for FUSE session events.",
            Self::WakeFdFailed => "The FUSE session wakeup file descriptor failed.",
            Self::UnmountFailed => "Failed to unmount the FUSE filesystem.",
            Self::Panicked => "The FUSE session thread panicked.",
            Self::UnknownError => {
                "The FUSE protocol stack failed to run because it encountered an unexpected error."
            }
        })
    }
}

impl std::error::Error for SessionError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParseError {
    // The request length is too short
    InsufficientLength,

    // The request length is too long
    ExcessiveLength,

    // The request length can't be this length, no matter long or short
    InvalidLength,

    // It's pretty self-explanatory. Its name bro
    RequestBeforeInit,

    // Some internal invariants have been violated
    InvalidState,

    // Maybe this opcode is used in newer kernel, but we haven't support yet
    UnsupportedOpcode(u32),

    // This opcode is totally unexpected, it shouldn't appear in such place
    UnexpectedOpcode(u32),

    // There is never this LockType: not F_RDLCK, F_WRLCK or F_UNLCK
    InvalidLockType(u32),

    // We just can't decode the extensions bytes in request
    InvalidExtensions,

    // We can decode the extensions bytes, but its parse result doesn't make sense
    UnexpectedExtensions,

    // We don't know what happen
    UnknownError,
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InsufficientLength => formatter.write_str("FUSE request is too short"),
            Self::ExcessiveLength => formatter.write_str("FUSE request is too long"),
            Self::InvalidLength => {
                formatter.write_str("FUSE request length does not match its header")
            }
            Self::RequestBeforeInit => {
                formatter.write_str("received a non-INIT request before FUSE initialization")
            }
            Self::InvalidState => {
                formatter.write_str("FUSE session has inconsistent initialization state")
            }
            Self::UnsupportedOpcode(opcode) => {
                write!(formatter, "unsupported FUSE opcode {opcode}")
            }
            Self::UnexpectedOpcode(opcode) => write!(formatter, "unexpected FUSE opcode {opcode}"),
            Self::InvalidLockType(lock_type) => {
                write!(formatter, "invalid FUSE lock type {lock_type}")
            }
            Self::InvalidExtensions => formatter.write_str("malformed FUSE request extensions"),
            Self::UnexpectedExtensions => {
                formatter.write_str("FUSE request extensions do not match the expected layout")
            }
            Self::UnknownError => formatter.write_str("unknown error while parsing a FUSE request"),
        }
    }
}

impl std::error::Error for ParseError {}

impl<FS: FileSystem> Session<FS> {
    pub fn new(
        filesystem: Arc<FS>,
        mount_point: impl Into<PathBuf>,
        mount_options: MountOptions,
    ) -> Self {
        let dirent_name_max = uname()
            .ok()
            .and_then(|kernel| kernel.release().to_str().map(Self::dirent_name_limit))
            .unwrap_or(LEGACY_DIRENT_NAME_MAX);
        Self {
            filesystem,
            mount_point: mount_point.into(),
            mount_options,
            protocol_version: None,
            capabilities: None,
            dirent_name_max,
        }
    }

    fn dirent_name_limit(kernel_release: &str) -> usize {
        // Split the release returned by uname at version dots and suffix separators.
        // For example, 6.18.2-gentoo-dist starts with the components "6" and "18".
        let mut version = kernel_release.split(['.', '-', '+']);

        // Parse the first component as the major version. A missing or invalid part yields None.
        let major = version.next().and_then(|part| part.parse::<u32>().ok());

        // Parse the second component as the minor version. Later components are unused.
        let minor = version.next().and_then(|part| part.parse::<u32>().ok());

        // Select the directory entry name limit by comparing the numeric version pair.
        match (major, minor) {
            // Linux 6.15 raised FUSE_NAME_MAX for directory records to PATH_MAX - 1.
            (Some(major), Some(minor)) if (major, minor) >= (6, 15) => PATH_MAX as usize - 1,
            // Use 1024 bytes for older kernels or releases that could not be parsed.
            _ => LEGACY_DIRENT_NAME_MAX,
        }
    }

    pub fn spawn(self) -> io::Result<Handle>
    where
        FS: Send + 'static,
    {
        let wake_fd = Arc::new(EventFd::from_flags(
            EfdFlags::EFD_CLOEXEC | EfdFlags::EFD_NONBLOCK,
        )?);
        let state = Arc::new(Mutex::new(HandleState {
            status: Status::Initializing,
            error: None,
            negotiated_config: None,
            mount: None,
            unmount_requested: false,
            wake_fd,
        }));

        let state_in_thread = Arc::clone(&state);

        let thread = thread::Builder::new().spawn(move || self.run(&state_in_thread))?;

        Ok(Handle { thread, state })
    }

    fn run(mut self, state: &Mutex<HandleState>) -> io::Result<()> {
        let filesystem_name = match catch_unwind(AssertUnwindSafe(|| self.filesystem.get_name())) {
            Ok(name) => name,
            Err(payload) => {
                state.lock().stop_with_error(SessionError::Panicked);
                resume_unwind(payload);
            }
        };

        let (mounted, mut fuse_file) =
            match Mount::new(&self.mount_point, &filesystem_name, self.mount_options) {
                Ok(mounted) => mounted,
                Err((reason, error)) => {
                    state.lock().stop_with_error(reason);
                    return Err(error);
                }
            };

        // Receive the INIT packet from the Linux kernel.
        let mut buffer = vec![0u8; MIN_READ_BUFFER_LEN];

        let size = loop {
            match fuse_file.read(&mut buffer) {
                Ok(size) => break size,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => {
                    state.lock().stop_with_error(SessionError::CannotReadFuse);
                    return Err(mounted.rollback(fuse_file, error));
                }
            }
        };

        buffer.truncate(size);

        let request = match self.parse_fuse_request(&buffer) {
            Ok(request) => request,
            Err(error) => {
                state
                    .lock()
                    .stop_with_error(SessionError::CannotParseRequest);
                let error = io::Error::new(io::ErrorKind::InvalidData, error);
                return Err(mounted.rollback(fuse_file, error));
            }
        };

        // Partial move happened here.
        let request::Payload::Init(init_payload) = request.payload else {
            state
                .lock()
                .stop_with_error(SessionError::CannotParseRequest);
            let error = ParseError::UnexpectedOpcode(request.header.opcode);
            let error = io::Error::new(io::ErrorKind::InvalidData, error);
            return Err(mounted.rollback(fuse_file, error));
        };

        if init_payload.major != 7 {
            state.lock().stop_with_error(SessionError::InitFailed);
            let error = io::Error::new(
                io::ErrorKind::Unsupported,
                format!(
                    "unsupported FUSE protocol major version {}",
                    init_payload.major
                ),
            );
            return Err(mounted.rollback(fuse_file, error));
        }

        let mut init_config = match catch_unwind(AssertUnwindSafe(|| self.filesystem.init())) {
            Ok(Ok(config)) => config,
            Ok(Err(errno)) => {
                state.lock().stop_with_error(SessionError::InitFailed);
                return Err(mounted.rollback(fuse_file, errno.into()));
            }
            Err(payload) => {
                drop(fuse_file);
                let reason = match mounted.unmount() {
                    Ok(()) => SessionError::Panicked,
                    Err((reason, _)) => reason,
                };
                state.lock().stop_with_error(reason);
                resume_unwind(payload);
            }
        };

        let init_unique = request.header.unique;
        let mounted = Arc::new(mounted);

        // After successful initialization, complete negotiation and process requests.
        // Ensure cleanup runs even if either step fails.
        let run_result = catch_unwind(AssertUnwindSafe(|| {
            let writeback_cache =
                (init_config.flags & init_payload.flags).contains(Flags::WRITEBACK_CACHE);
            if !(1..=2).contains(&init_config.max_stack_depth) || writeback_cache {
                init_config
                    .flags
                    .remove(Flags::PASSTHROUGH | Flags::PASSTHROUGH_V2);
                init_config.max_stack_depth = 0;
            }

            let (selected_config, init_reply) = Self::serialize_init(&init_payload, init_config);

            // Linux rejects INIT if FUSE_ALLOW_IDMAP is set without VFS permission checks. Either
            // default_permissions at mount time or FUSE_POSIX_ACL in the INIT reply enables them.
            let default_permissions = self.mount_options.default_permissions
                || selected_config.flags.contains(Flags::POSIX_ACL);
            if selected_config.flags.contains(Flags::ALLOW_IDMAP) && !default_permissions {
                let error = io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "FUSE_ALLOW_IDMAP requires default_permissions or FUSE_POSIX_ACL",
                );
                return Err((SessionError::InitFailed, error));
            }

            Self::write_reply(&fuse_file, init_unique, Ok(init_reply.as_slice()))
                .map_err(|error| (SessionError::InitFailed, error))?;

            self.protocol_version = Some(selected_config.protocol_version);
            self.capabilities = Some(selected_config.flags);
            self.run_request_loop(&fuse_file, &mounted, state, selected_config, buffer)
        }));
        let (result, run_panic) = match run_result {
            Ok(Ok(exit)) => {
                let result = match exit {
                    RequestLoopExit::Unmounted => Ok(()),
                    RequestLoopExit::Disconnected => mounted.unmount(),
                };
                drop(fuse_file);
                (result, None)
            }
            Ok(Err((reason, error))) => (Err((reason, mounted.rollback(fuse_file, error))), None),
            Err(payload) => {
                drop(fuse_file);
                (mounted.unmount(), Some(payload))
            }
        };

        // Even if destroy panics, update HandleState before letting the thread finish unwinding.
        let destroy_result = catch_unwind(AssertUnwindSafe(|| self.filesystem.destroy()));
        let panic = match (run_panic, destroy_result) {
            (Some(payload), Err(destroy_panic)) => {
                // Keep the first panic. Dropping the second panic payload can itself panic.
                std::mem::forget(destroy_panic);
                Some(payload)
            }
            (Some(payload), Ok(())) | (None, Err(payload)) => Some(payload),
            (None, Ok(())) => None,
        };
        if let Some(payload) = panic {
            let reason = match result {
                Ok(()) => SessionError::Panicked,
                Err((reason, _)) => reason,
            };
            state.lock().stop_with_error(reason);
            resume_unwind(payload);
        }

        let mut state = state.lock();
        state.status = Status::Stopped;
        state.mount = None;
        match result {
            Ok(()) => {
                state.error = None;
                Ok(())
            }
            Err((reason, error)) => {
                state.error = Some(reason);
                Err(error)
            }
        }
    }

    fn run_request_loop(
        &self,
        fuse_file: &File,
        mounted: &Arc<Mount>,
        state: &Mutex<HandleState>,
        config: InitConfig,
        mut buffer: Vec<u8>,
    ) -> Result<RequestLoopExit, (SessionError, io::Error)> {
        // TODO: io_uring support, includes OVER_IO_URING, HAS_IO_URING_BUFPOOL, and
        // FOPEN_IO_URING_ZERO_COPY
        enum SessionEvent {
            UnmountRequested,
            RepliesReady,
            FuseReady(PollFlags),
        }

        // Reuse the INIT buffer and make room for the target buffer size.
        // The target size is negotiated `max_write` + ROOM.
        // Prepare the read buffer max size.
        let setup_error = |errno: Errno| (SessionError::RequestLoopSetupFailed, errno.into());
        let buffer_len = (config.max_write as usize)
            .checked_add(READ_BUFFER_HEADER_ROOM)
            .ok_or_else(|| setup_error(Errno::EOVERFLOW))?
            .max(MIN_READ_BUFFER_LEN);
        // if INIT buffer is enough, reuse it; otherwise, resize it.
        buffer
            .try_reserve_exact(buffer_len.saturating_sub(buffer.len()))
            .map_err(|_| setup_error(Errno::ENOMEM))?;
        buffer.resize(buffer_len, 0);

        // Keep the reply queue open for deferred completions until the request loop exits.
        let (reply_sender, reply_receiver) = mpsc::channel::<PendingReply>();

        // Publish readiness once setup is complete. Clone the wake fd so polling can proceed after
        // releasing the shared state lock.
        let wake_fd = {
            let mut state = state.lock();
            state.negotiated_config = Some(config.flags);
            state.mount = Some(Arc::clone(mounted));
            state.status = Status::Running;
            Arc::clone(&state.wake_fd)
        };
        let mut fds = [
            PollFd::new(fuse_file.as_fd(), PollFlags::POLLIN),
            PollFd::new(wake_fd.as_fd(), PollFlags::POLLIN),
        ];

        loop {
            // Sleep until a FUSE request or a wakeup arrives. Resume waiting if a signal interrupts
            // poll.
            match poll(&mut fds, PollTimeout::NONE) {
                Ok(_) => {}
                Err(Errno::EINTR) => continue,
                Err(errno) => return Err((SessionError::PollFailed, errno.into())),
            }

            let wake_events = fds[1].revents().unwrap_or(PollFlags::empty());
            if wake_events.intersects(PollFlags::POLLERR | PollFlags::POLLHUP | PollFlags::POLLNVAL)
            {
                return Err((SessionError::WakeFdFailed, Errno::EIO.into()));
            }
            let wake_ready = wake_events.contains(PollFlags::POLLIN);
            if wake_ready {
                match wake_fd.read() {
                    Ok(_) | Err(Errno::EAGAIN) => {}
                    Err(errno) => return Err((SessionError::WakeFdFailed, errno.into())),
                }
            }
            let wake_event = if state.lock().unmount_requested {
                Some(SessionEvent::UnmountRequested)
            } else {
                wake_ready.then_some(SessionEvent::RepliesReady)
            };

            let fuse_events = fds[0].revents().unwrap_or(PollFlags::empty());
            let fuse_event =
                (!fuse_events.is_empty()).then_some(SessionEvent::FuseReady(fuse_events));

            // Both descriptors can be ready in the same poll. Handle the wake fd first.
            for event in [wake_event, fuse_event].into_iter().flatten() {
                match event {
                    SessionEvent::UnmountRequested => {
                        return mounted.unmount().map(|()| RequestLoopExit::Unmounted);
                    }
                    SessionEvent::RepliesReady => {
                        while let Ok((unique, result)) = reply_receiver.try_recv() {
                            let serialized =
                                result.and_then(|payload| self.serialize_reply(payload));
                            let reply = match &serialized {
                                Ok(bytes) => Ok(bytes.as_slice()),
                                Err(errno) => Err(*errno),
                            };
                            match Self::write_reply(fuse_file, unique, reply) {
                                Ok(()) => {}
                                // The request is no longer pending in the kernel.
                                Err(error)
                                    if error.raw_os_error() == Some(Errno::ENOENT as i32) => {}
                                Err(error) => return Err((SessionError::CannotWriteFuse, error)),
                            }
                        }
                    }
                    SessionEvent::FuseReady(events) => {
                        if events.contains(PollFlags::POLLNVAL) {
                            return Err((SessionError::PollFailed, Errno::EBADF.into()));
                        }
                        if events.intersects(PollFlags::POLLERR | PollFlags::POLLHUP) {
                            return Ok(RequestLoopExit::Disconnected);
                        }
                        if !events.contains(PollFlags::POLLIN) {
                            continue;
                        }

                        // - A read shorter than the 40-byte header stops the loop with ShortRead
                        //   and EIO.
                        // - A read of at least 40 bytes goes to the request parser.
                        // - ENODEV or ECONNABORTED means the FUSE connection has ended. Stop the
                        //   loop.
                        // - Wait on poll again after EAGAIN (empty queue) or EINTR (interrupted
                        //   read).
                        // - Any other errno stops the loop with CannotReadFuse.
                        let size = match read(fuse_file, &mut buffer) {
                            Ok(size) if size < 40 => {
                                return Err((SessionError::ShortRead, Errno::EIO.into()));
                            }
                            Ok(size) => size,
                            Err(Errno::ENODEV | Errno::ECONNABORTED) => {
                                return Ok(RequestLoopExit::Disconnected);
                            }
                            Err(Errno::EAGAIN | Errno::EINTR) => continue,
                            Err(errno) => return Err((SessionError::CannotReadFuse, errno.into())),
                        };
                        // Dispatch while the request still borrows the read buffer.
                        self.parse_fuse_request(&buffer[..size])
                            .and_then(|request| {
                                self.dispatch_request(request, &reply_sender, &wake_fd)
                            })
                            .map_err(|error| {
                                (
                                    SessionError::CannotParseRequest,
                                    io::Error::new(io::ErrorKind::InvalidData, error),
                                )
                            })?;
                    }
                }
            }
        }
    }

    fn dispatch_request(
        &self,
        request: request::Request<'_>,
        reply_sender: &mpsc::Sender<PendingReply>,
        wake_fd: &Arc<EventFd>,
    ) -> Result<(), ParseError> {
        fn make_reply<const OP: u32>(
            unique: u64,
            sender: &mpsc::Sender<PendingReply>,
            wake_fd: &Arc<EventFd>,
        ) -> reply::Reply<OP> {
            reply::Reply::new(unique, sender.clone(), Arc::clone(wake_fd))
        }

        let request::Request {
            header,
            payload,
            extensions,
        } = request;
        let unique = header.unique;
        let filesystem = &self.filesystem;

        match payload {
            request::Payload::Init(_) => return Err(ParseError::UnexpectedOpcode(header.opcode)),
            request::Payload::Lookup(payload) => {
                filesystem.lookup(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Forget(payload) => filesystem.forget(header, payload),
            request::Payload::Getattr(payload) => {
                filesystem.getattr(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Setattr(payload) => {
                filesystem.setattr(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Readlink => {
                filesystem.readlink(header, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Symlink(payload) => filesystem.symlink(
                header,
                payload,
                extensions,
                make_reply(unique, reply_sender, wake_fd),
            ),
            request::Payload::Mknod(payload) => filesystem.mknod(
                header,
                payload,
                extensions,
                make_reply(unique, reply_sender, wake_fd),
            ),
            request::Payload::Mkdir(payload) => filesystem.mkdir(
                header,
                payload,
                extensions,
                make_reply(unique, reply_sender, wake_fd),
            ),
            request::Payload::Unlink(payload) => {
                filesystem.unlink(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Rmdir(payload) => {
                filesystem.rmdir(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Rename(payload) => {
                filesystem.rename(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Link(payload) => {
                filesystem.link(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Open(payload) => {
                filesystem.open(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Read(payload) => {
                filesystem.read(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Write(payload) => {
                filesystem.write(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Statfs => {
                filesystem.statfs(header, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Release(payload) => {
                filesystem.release(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Fsync(payload) => {
                filesystem.fsync(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Setxattr(payload) => {
                filesystem.setxattr(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Getxattr(payload) => {
                filesystem.getxattr(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Listxattr(payload) => {
                filesystem.listxattr(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Removexattr(payload) => {
                filesystem.removexattr(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Flush(payload) => {
                filesystem.flush(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Opendir(payload) => {
                filesystem.opendir(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Readdir(payload) => {
                filesystem.readdir(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Releasedir(payload) => {
                filesystem.releasedir(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Fsyncdir(payload) => {
                filesystem.fsyncdir(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Getlk(payload) => {
                filesystem.getlk(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Setlk(payload) => {
                filesystem.setlk(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Setlkw(payload) => {
                filesystem.setlkw(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Access(payload) => {
                filesystem.access(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Create(payload) => filesystem.create(
                header,
                payload,
                extensions,
                make_reply(unique, reply_sender, wake_fd),
            ),
            request::Payload::Interrupt(payload) => filesystem.interrupt(header, payload),
            request::Payload::Bmap(payload) => {
                filesystem.bmap(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Destroy => {
                // The kernel closes the connection after the acknowledgment. run calls destroy
                // when the loop exits.
                if reply_sender
                    .send((unique, Ok(reply::Payload::Empty)))
                    .is_ok()
                {
                    let _ = wake_fd.write(1);
                }
            }
            request::Payload::Ioctl(payload) => {
                filesystem.ioctl(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Poll(payload) => {
                filesystem.poll(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::NotifyReply(payload) => filesystem.notify_reply(header, payload),
            request::Payload::BatchForget(payload) => filesystem.batch_forget(header, payload),
            request::Payload::Fallocate(payload) => {
                filesystem.fallocate(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::ReaddirPlus(payload) => {
                filesystem.readdir_plus(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Rename2(payload) => {
                filesystem.rename2(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Lseek(payload) => {
                filesystem.lseek(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::CopyFileRange(payload) => filesystem.copy_file_range(
                header,
                payload,
                make_reply(unique, reply_sender, wake_fd),
            ),
            request::Payload::Setupmapping(payload) => {
                filesystem.setupmapping(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Removemapping(payload) => {
                filesystem.removemapping(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Syncfs => {
                filesystem.syncfs(header, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::Tmpfile(payload) => filesystem.tmpfile(
                header,
                payload,
                extensions,
                make_reply(unique, reply_sender, wake_fd),
            ),
            request::Payload::Statx(payload) => {
                filesystem.statx(header, payload, make_reply(unique, reply_sender, wake_fd))
            }
            request::Payload::CopyFileRange64(payload) => filesystem.copy_file_range64(
                header,
                payload,
                make_reply(unique, reply_sender, wake_fd),
            ),
        }
        Ok(())
    }

    fn parse_fuse_request<'a>(
        &self,
        request: &'a [u8],
    ) -> Result<request::Request<'a>, ParseError> {
        let Some((request_header, request_remaining)) =
            request.split_at_checked(REQUEST_HEADER_LEN)
        else {
            return Err(ParseError::InsufficientLength);
        };
        let Some(header) = Self::parse_fuse_request_head(request_header) else {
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

        let has_security_ctx: bool = self
            .capabilities
            .is_some_and(|flags| flags.contains(Flags::SECURITY_CTX));

        if matches!(
            (self.protocol_version, header.opcode),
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

            let payload = self.parse_fuse_request_payload(header.opcode, body)?;
            let extensions = Self::parse_fuse_request_extensions(extension_bytes)
                .ok_or(ParseError::InvalidExtensions)?;

            // This layout requires a security context block and permits zero entries.
            if extensions.security_contexts.is_none() || extensions.supplementary_groups.is_some() {
                return Err(ParseError::UnexpectedExtensions);
            }

            Ok(request::Request {
                header,
                payload,
                extensions: Some(extensions),
            })
        } else {
            let payload: request::Payload =
                self.parse_fuse_request_payload(header.opcode, request_payload)?;

            let extensions = if request_extensions.is_empty() {
                None
            } else {
                Some(
                    Self::parse_fuse_request_extensions(request_extensions)
                        .ok_or(ParseError::InvalidExtensions)?,
                )
            };

            Ok(request::Request {
                header,
                payload,
                extensions,
            })
        }
    }

    fn parse_fuse_request_head(request_head: &[u8]) -> Option<request::Header> {
        if request_head.len() != 40 {
            return None;
        };

        Some(request::Header {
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
        &self,
        opcode: u32,
        request_payload: &'a [u8],
    ) -> Result<request::Payload<'a>, ParseError> {
        let (protocol_version, capabilities) =
            match (self.protocol_version, self.capabilities.as_ref()) {
                // If protocol_version and capabilities all None, so it must before initialized
                (None, None) => {
                    if opcode == INIT {
                        return request::Payload::parse_init(request_payload);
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
            LOOKUP => request::Payload::parse_lookup(request_payload),
            FORGET => request::Payload::parse_forget(request_payload),
            GETATTR => request::Payload::parse_getattr(request_payload, protocol_version),
            SETATTR => request::Payload::parse_setattr(request_payload, protocol_version),
            READLINK => request::Payload::parse_readlink(),
            SYMLINK => request::Payload::parse_symlink(request_payload),
            MKNOD => request::Payload::parse_mknod(request_payload, protocol_version),
            MKDIR => request::Payload::parse_mkdir(request_payload, protocol_version),
            UNLINK => request::Payload::parse_unlink(request_payload),
            RMDIR => request::Payload::parse_rmdir(request_payload),
            RENAME => request::Payload::parse_rename(request_payload),
            LINK => request::Payload::parse_link(request_payload),
            OPEN => request::Payload::parse_open(request_payload),
            READ => request::Payload::parse_read(request_payload, protocol_version),
            WRITE => request::Payload::parse_write(request_payload, protocol_version),
            STATFS => request::Payload::parse_statfs(),
            RELEASE => request::Payload::parse_release(request_payload, protocol_version),
            FSYNC => request::Payload::parse_fsync(request_payload),
            SETXATTR => request::Payload::parse_setxattr(request_payload, *capabilities),
            GETXATTR => request::Payload::parse_getxattr(request_payload),
            LISTXATTR => request::Payload::parse_listxattr(request_payload),
            REMOVEXATTR => request::Payload::parse_removexattr(request_payload),
            FLUSH => request::Payload::parse_flush(request_payload, protocol_version),
            OPENDIR => request::Payload::parse_opendir(request_payload),
            READDIR => request::Payload::parse_readdir(request_payload, protocol_version),
            RELEASEDIR => request::Payload::parse_releasedir(request_payload, protocol_version),
            FSYNCDIR => request::Payload::parse_fsyncdir(request_payload),
            GETLK => request::Payload::parse_getlk(request_payload, protocol_version),
            SETLK => request::Payload::parse_setlk(request_payload, protocol_version),
            SETLKW => request::Payload::parse_setlkw(request_payload, protocol_version),
            ACCESS => request::Payload::parse_access(request_payload),
            CREATE => request::Payload::parse_create(request_payload, protocol_version),
            INTERRUPT => request::Payload::parse_interrupt(request_payload),
            BMAP => request::Payload::parse_bmap(request_payload),
            DESTROY => request::Payload::parse_destroy(),
            IOCTL => request::Payload::parse_ioctl(request_payload),
            POLL => request::Payload::parse_poll(request_payload, protocol_version),
            NOTIFY_REPLY => request::Payload::parse_notify_reply(request_payload),
            BATCH_FORGET => request::Payload::parse_batch_forget(request_payload),
            FALLOCATE => request::Payload::parse_fallocate(request_payload),
            READDIRPLUS => request::Payload::parse_readdir_plus(request_payload),
            RENAME2 => request::Payload::parse_rename2(request_payload),
            LSEEK => request::Payload::parse_lseek(request_payload),
            COPY_FILE_RANGE => request::Payload::parse_copy_file_range(request_payload),
            SETUPMAPPING => request::Payload::parse_setupmapping(request_payload),
            REMOVEMAPPING => request::Payload::parse_removemapping(request_payload),
            SYNCFS => request::Payload::parse_syncfs(request_payload),
            TMPFILE => request::Payload::parse_tmpfile(request_payload),
            STATX => request::Payload::parse_statx(request_payload),
            COPY_FILE_RANGE_64 => request::Payload::parse_copy_file_range64(request_payload),
            _ => Err(ParseError::UnsupportedOpcode(opcode)),
        }
    }

    fn parse_fuse_request_extensions<'a>(
        request_extensions: &'a [u8],
    ) -> Option<request::Extensions<'a>> {
        const FUSE_MAX_NR_SECCTX: u32 = 31;
        const FUSE_EXT_GROUPS: u32 = 32;

        let mut cursor = helper::Cursor::new(request_extensions);
        let mut extensions = request::Extensions {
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
                        contexts.push(request::SecurityContext { name, label });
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

    fn serialize_reply(&self, payload: reply::Payload) -> Result<Vec<u8>, Errno> {
        use reply::Payload;

        let protocol_version = self.protocol_version.ok_or(Errno::EPROTO)?;
        let capabilities = self.capabilities.ok_or(Errno::EPROTO)?;
        let mut bytes = Vec::new();
        match payload {
            Payload::Empty => bytes = Self::serialize_empty(),
            Payload::Entry(entry) => {
                Self::serialize_entry(&mut bytes, &entry, protocol_version, capabilities)?
            }
            Payload::Attr(attr) => {
                Self::serialize_attr(&mut bytes, &attr, protocol_version, capabilities)?
            }
            Payload::Readlink(readlink) => bytes = Self::serialize_readlink(readlink),
            Payload::Open(open) => {
                Self::serialize_open(&mut bytes, &open, protocol_version, capabilities)?
            }
            Payload::Read(read) => bytes = Self::serialize_read(read),
            Payload::Write(write) => Self::serialize_write(&mut bytes, write),
            Payload::Statfs(statfs) => {
                Self::serialize_statfs(&mut bytes, &statfs, protocol_version)
            }
            Payload::Xattr(xattr) => bytes = Self::serialize_xattr(xattr),
            Payload::Readdir(readdir) => {
                Self::serialize_readdir(&mut bytes, &readdir, self.dirent_name_max)?
            }
            Payload::Lock(lock) => Self::serialize_lock(&mut bytes, &lock)?,
            Payload::Create(create) => {
                Self::serialize_create(&mut bytes, &create, protocol_version, capabilities)?
            }
            Payload::Bmap(bmap) => Self::serialize_bmap(&mut bytes, bmap),
            Payload::Ioctl(ioctl) => Self::serialize_ioctl(&mut bytes, ioctl)?,
            Payload::Poll(poll) => Self::serialize_poll(&mut bytes, poll),
            Payload::ReaddirPlus(readdir) => Self::serialize_readdir_plus(
                &mut bytes,
                &readdir,
                protocol_version,
                capabilities,
                self.dirent_name_max,
            )?,
            Payload::Lseek(lseek) => Self::serialize_lseek(&mut bytes, lseek),
            Payload::Statx(statx) => Self::serialize_statx(&mut bytes, statx),
            Payload::CopyFileRange64(copy) => Self::serialize_copy_file_range64(&mut bytes, copy),
        }

        if bytes.len() > MAX_REPLY_PAYLOAD_LEN {
            return Err(Errno::EOVERFLOW);
        }
        Ok(bytes)
    }

    // After confirming major version 7, encode the INIT reply and return the selected config.
    #[inline]
    fn serialize_init(
        kernel: &request::InitPayload,
        mut config: InitConfig,
    ) -> (InitConfig, Vec<u8>) {
        const MIN_MAX_WRITE: u32 = 4096;

        let minor = kernel
            .minor
            .min(config.protocol_version)
            .min(SUPPORTED_PROTOCOL_MINOR);
        config.protocol_version = minor;
        config.flags &= kernel.flags & Flags::at_minor(minor);
        if !config.flags.contains(Flags::INIT_EXT) {
            config.flags &= Flags::from_bits_truncate(u64::from(u32::MAX));
        }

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
        entry: &reply::EntryResult,
        protocol_version: u32,
        capabilities: Flags,
    ) -> Result<(), Errno> {
        bytes.extend_from_slice(&entry.nodeid.to_ne_bytes());
        bytes.extend_from_slice(&entry.generation.to_ne_bytes());
        bytes.extend_from_slice(&entry.entry_valid.to_ne_bytes());
        bytes.extend_from_slice(&entry.attr_valid.to_ne_bytes());
        bytes.extend_from_slice(&entry.entry_valid_nsec.to_ne_bytes());
        bytes.extend_from_slice(&entry.attr_valid_nsec.to_ne_bytes());
        Self::serialize_inode_attr(bytes, &entry.attr, protocol_version, capabilities)
    }

    #[inline]
    fn serialize_attr(
        bytes: &mut Vec<u8>,
        result: &reply::AttrResult,
        protocol_version: u32,
        capabilities: Flags,
    ) -> Result<(), Errno> {
        bytes.extend_from_slice(&result.attr_valid.to_ne_bytes());
        bytes.extend_from_slice(&result.attr_valid_nsec.to_ne_bytes());
        bytes.extend_from_slice(&[0; 4]);
        Self::serialize_inode_attr(bytes, &result.attr, protocol_version, capabilities)
    }

    #[inline]
    fn serialize_inode_attr(
        bytes: &mut Vec<u8>,
        attr: &reply::Attr,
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
    fn serialize_readlink(readlink: reply::ReadlinkResult) -> Vec<u8> {
        readlink.target
    }

    #[inline]
    fn serialize_open(
        bytes: &mut Vec<u8>,
        open: &reply::OpenResult,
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
    fn serialize_read(read: reply::ReadResult) -> Vec<u8> {
        read.data
    }

    #[inline]
    fn serialize_write(bytes: &mut Vec<u8>, write: reply::WriteResult) {
        bytes.extend_from_slice(&write.size.to_ne_bytes());
        bytes.extend_from_slice(&[0; 4]);
    }

    #[inline]
    fn serialize_statfs(bytes: &mut Vec<u8>, statfs: &reply::StatfsResult, protocol_version: u32) {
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
    fn serialize_xattr(xattr: reply::XattrResult) -> Vec<u8> {
        match xattr {
            reply::XattrResult::Size(size) => {
                let mut bytes = Vec::with_capacity(8);
                bytes.extend_from_slice(&size.to_ne_bytes());
                bytes.extend_from_slice(&[0; 4]);
                bytes
            }
            reply::XattrResult::Data(data) => data,
        }
    }

    #[inline]
    fn serialize_readdir(
        bytes: &mut Vec<u8>,
        readdir: &reply::ReaddirResult,
        max_name_len: usize,
    ) -> Result<(), Errno> {
        for entry in &readdir.entries {
            Self::serialize_dirent(bytes, entry, max_name_len)?;
        }
        Ok(())
    }

    #[inline]
    fn serialize_lock(bytes: &mut Vec<u8>, result: &reply::LockResult) -> Result<(), Errno> {
        let lock = &result.lock;
        if lock.lock_type != LockType::Unlock
            && (lock.start > lock.end || lock.end > i64::MAX as u64)
        {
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
        create: &reply::CreateResult,
        protocol_version: u32,
        capabilities: Flags,
    ) -> Result<(), Errno> {
        Self::serialize_entry(bytes, &create.entry, protocol_version, capabilities)?;
        Self::serialize_open(bytes, &create.open, protocol_version, capabilities)
    }

    #[inline]
    fn serialize_bmap(bytes: &mut Vec<u8>, bmap: reply::BmapResult) {
        bytes.extend_from_slice(&bmap.block.to_ne_bytes());
    }

    #[inline]
    fn serialize_ioctl(bytes: &mut Vec<u8>, ioctl: reply::IoctlResult) -> Result<(), Errno> {
        const IOCTL_OUT_LEN: usize = 16;

        // Regular FUSE file and directory ioctls do not allow FUSE_IOCTL_RETRY.
        let reply::IoctlResult::Complete { result, data } = ioctl else {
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
    fn serialize_poll(bytes: &mut Vec<u8>, poll: reply::PollResult) {
        bytes.extend_from_slice(&poll.revents.bits().to_ne_bytes());
        bytes.extend_from_slice(&[0; 4]);
    }

    #[inline]
    fn serialize_readdir_plus(
        bytes: &mut Vec<u8>,
        readdir: &reply::ReaddirPlusResult,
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
                    Self::serialize_entry(bytes, inode, protocol_version, capabilities)?
                }
                Some(_) => return Err(Errno::EIO),
                None => bytes.extend_from_slice(&[0; 128]),
            }
            Self::serialize_dirent(bytes, &entry.dirent, max_name_len)?;
        }
        Ok(())
    }

    #[inline]
    fn serialize_lseek(bytes: &mut Vec<u8>, lseek: reply::LseekResult) {
        bytes.extend_from_slice(&lseek.offset.to_ne_bytes());
    }

    #[inline]
    fn serialize_statx(bytes: &mut Vec<u8>, statx: reply::StatxResult) {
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
    fn serialize_copy_file_range64(bytes: &mut Vec<u8>, copy: reply::CopyFileRangeResult) {
        bytes.extend_from_slice(&copy.bytes_copied.to_ne_bytes());
    }

    #[inline]
    fn serialize_dirent(
        bytes: &mut Vec<u8>,
        entry: &reply::DirEntry,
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

    fn write_reply(
        mut fuse_file: &File,
        unique: u64,
        result: Result<&[u8], Errno>,
    ) -> io::Result<()> {
        let (error, payload): (i32, &[u8]) = match result {
            Ok(payload) => (0, payload),
            // UnknownErrno has value zero, which FUSE interprets as success.
            Err(Errno::UnknownErrno) => (-(Errno::EIO as i32), &[]),
            Err(errno) => (-(errno as i32), &[]),
        };

        if payload.len() > MAX_REPLY_PAYLOAD_LEN {
            return Err(Errno::EOVERFLOW.into());
        }
        let len = REPLY_HEADER_LEN + payload.len();

        let mut header = [0; REPLY_HEADER_LEN];
        header[..4].copy_from_slice(&(len as u32).to_ne_bytes());
        header[4..8].copy_from_slice(&error.to_ne_bytes());
        header[8..].copy_from_slice(&unique.to_ne_bytes());

        // Each write to /dev/fuse carries a complete reply.
        let slices = [IoSlice::new(&header), IoSlice::new(payload)];
        let written = loop {
            match fuse_file.write_vectored(&slices) {
                Ok(written) => break written,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error),
            }
        };
        if written != len {
            return Err(io::Error::other(format!(
                "short FUSE reply write: wrote {written} of {len} bytes"
            )));
        }

        Ok(())
    }
}
