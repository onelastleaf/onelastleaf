pub use super::mount::MountOptions;

use super::{
    FileSystem, Flags, InitConfig,
    dispatch::dispatch_request,
    mount::Mount,
    reply::{self, MAX_REPLY_PAYLOAD_LEN, REPLY_HEADER_LEN},
    request,
};
use nix::{
    errno::Errno,
    libc::PATH_MAX,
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

        let request =
            match request::parse_fuse_request(&buffer, self.protocol_version, self.capabilities) {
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

            let (selected_config, init_reply) = reply::serialize_init(&init_payload, init_config);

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
                            let serialized = result.and_then(|payload| {
                                reply::serialize_reply(
                                    payload,
                                    self.protocol_version,
                                    self.capabilities,
                                    self.dirent_name_max,
                                )
                            });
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
                        request::parse_fuse_request(
                            &buffer[..size],
                            self.protocol_version,
                            self.capabilities,
                        )
                        .and_then(|request| {
                            dispatch_request(
                                self.filesystem.as_ref(),
                                request,
                                &reply_sender,
                                &wake_fd,
                            )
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
