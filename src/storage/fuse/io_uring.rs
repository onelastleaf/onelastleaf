use super::{
    FileSystem, Flags, InitConfig,
    dispatch::dispatch_request,
    helper::{calculate_retry_delay, duration_to_poll_timeout},
    reply::{self, MAX_REPLY_PAYLOAD_LEN, REPLY_HEADER_LEN},
    request::{self, REQUEST_HEADER_LEN},
    session::{ParseError, PendingReply},
};
use crate::storage::hashmap::HashMap;
use ::io_uring::{IoUring, cqueue, opcode, squeue, types};
use nix::{
    errno::Errno,
    fcntl::OFlag,
    libc,
    poll::{PollFd, PollFlags, PollTimeout, poll},
    sys::eventfd::{EfdFlags, EventFd},
    unistd::{pipe2, read},
};
use std::{
    cell::UnsafeCell,
    fmt,
    fs::File,
    io,
    mem::{ManuallyDrop, MaybeUninit, size_of},
    os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd},
    ptr, slice,
    sync::{Arc, mpsc},
    time::Instant,
};

const FUSE_IO_URING_CMD_REGISTER: u32 = 1;
const FUSE_IO_URING_CMD_COMMIT_AND_FETCH: u32 = 2;
const URING_QUEUE_DEPTH: usize = 8;
const URING_OPCODE_HEADER_LEN: usize = 128;
const URING_REQUEST_PREFIX_LEN: usize = REQUEST_HEADER_LEN + URING_OPCODE_HEADER_LEN;
const URING_MAX_RETRIES: u8 = 8;
const URING_MIN_PAYLOAD_LEN: usize = 8192;
const FUSE_DEFAULT_MAX_PAGES: usize = 32;
const FUSE_FIXED_FILE: types::Fixed = types::Fixed(0);

#[derive(Debug)]
pub enum UringError {
    ReadPossibleCpus(io::Error),
    InvalidPossibleCpus,
    TooManyQueues,
    SetAffinity { qid: u16, error: Errno },
    SetupQueue { qid: u16, error: io::Error },
    RunQueue { qid: u16, error: io::Error },
    StopWorker { qid: u16, error: Errno },
    WorkerExited { qid: u16 },
}

impl fmt::Display for UringError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::ReadPossibleCpus(error) => {
                write!(formatter, "cannot read possible CPUs: {error}")
            }
            Self::InvalidPossibleCpus => formatter.write_str("invalid possible CPU list"),
            Self::TooManyQueues => formatter.write_str("FUSE io_uring queue IDs exceed u16"),
            Self::SetAffinity { qid, error } => {
                write!(
                    formatter,
                    "cannot set affinity for FUSE io_uring queue {qid}: {error}"
                )
            }
            Self::SetupQueue { qid, error } => {
                write!(
                    formatter,
                    "cannot set up FUSE io_uring queue {qid}: {error}"
                )
            }
            Self::RunQueue { qid, error } => {
                write!(formatter, "FUSE io_uring queue {qid} failed: {error}")
            }
            Self::StopWorker { qid, error } => {
                write!(
                    formatter,
                    "cannot wake FUSE io_uring worker {qid} to stop: {error}"
                )
            }
            Self::WorkerExited { qid } => {
                write!(formatter, "FUSE io_uring worker {qid} exited unexpectedly")
            }
        }
    }
}

impl std::error::Error for UringError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::ReadPossibleCpus(error)
            | Self::SetupQueue { error, .. }
            | Self::RunQueue { error, .. } => Some(error),
            Self::SetAffinity { error, .. } | Self::StopWorker { error, .. } => Some(error),
            Self::InvalidPossibleCpus | Self::TooManyQueues | Self::WorkerExited { .. } => None,
        }
    }
}

impl From<UringError> for io::Error {
    fn from(error: UringError) -> Self {
        let kind = match &error {
            UringError::ReadPossibleCpus(error)
            | UringError::SetupQueue { error, .. }
            | UringError::RunQueue { error, .. } => error.kind(),
            UringError::SetAffinity { error, .. } | UringError::StopWorker { error, .. } => {
                io::Error::from(*error).kind()
            }
            UringError::InvalidPossibleCpus => io::ErrorKind::InvalidData,
            UringError::TooManyQueues => io::ErrorKind::Unsupported,
            UringError::WorkerExited { .. } => io::ErrorKind::UnexpectedEof,
        };
        Self::new(kind, error)
    }
}

#[repr(C)]
struct UringRequestHeader {
    in_out: [u8; 128],
    opcode_input: [u8; URING_OPCODE_HEADER_LEN],
    flags: u64,
    commit_id: u64,
    payload_len: u32,
    offset: u32,
    reserved: u64,
}

struct UringQueue {
    headers: [UnsafeCell<UringRequestHeader>; URING_QUEUE_DEPTH],
    buffer: Box<[UnsafeCell<u8>]>,
    iovecs: [[libc::iovec; 2]; URING_QUEUE_DEPTH],
    slot_len: usize,
}

impl UringQueue {
    fn new(payload_len: usize) -> io::Result<Box<Self>> {
        let slot_len = URING_REQUEST_PREFIX_LEN
            .checked_add(payload_len)
            .ok_or(Errno::EOVERFLOW)?;
        let buffer_len = slot_len
            .checked_mul(URING_QUEUE_DEPTH)
            .ok_or(Errno::EOVERFLOW)?;
        let mut buffer = Vec::new();
        buffer
            .try_reserve_exact(buffer_len)
            .map_err(|_| Errno::ENOMEM)?;
        buffer.resize_with(buffer_len, || UnsafeCell::new(0));
        let headers = std::array::from_fn(|_| {
            UnsafeCell::new(UringRequestHeader {
                in_out: [0; 128],
                opcode_input: [0; URING_OPCODE_HEADER_LEN],
                flags: 0,
                commit_id: 0,
                payload_len: 0,
                offset: 0,
                reserved: 0,
            })
        });
        let iovecs = [[libc::iovec {
            iov_base: ptr::null_mut(),
            iov_len: 0,
        }; 2]; URING_QUEUE_DEPTH];
        Ok(Box::new(Self {
            headers,
            buffer: buffer.into_boxed_slice(),
            iovecs,
            slot_len,
        }))
    }

    fn prepare_iovecs(&mut self) {
        for index in 0..self.iovecs.len() {
            let payload = &self.slot_buffer(index)[URING_REQUEST_PREFIX_LEN..];
            self.iovecs[index] = [
                libc::iovec {
                    iov_base: self.headers[index].get().cast(),
                    iov_len: size_of::<UringRequestHeader>(),
                },
                libc::iovec {
                    iov_base: payload.as_ptr().cast_mut().cast(),
                    iov_len: payload.len(),
                },
            ];
        }
    }

    fn slot_buffer(&self, index: usize) -> &[UnsafeCell<u8>] {
        let start = index * self.slot_len;
        &self.buffer[start..start + self.slot_len]
    }

    // Requires a successful CQE and exclusive access to the slot. Keep the slot in userspace and
    // its buffers unmodified until the returned slice is no longer in use.
    unsafe fn request_bytes(&self, index: usize) -> Result<&[u8], ParseError> {
        let buffer = self.slot_buffer(index);
        // SAFETY: The successful CQE transfers access to the slot back to the ring owner.
        let header = unsafe { &*self.headers[index].get() };
        if header.flags != 0 {
            return Err(ParseError::UnknownError);
        }
        let request_len = u32::from_ne_bytes(header.in_out[..4].try_into().unwrap()) as usize;
        let payload_len = header.payload_len as usize;
        let prefix_len = request_len
            .checked_sub(payload_len)
            .filter(|len| (REQUEST_HEADER_LEN..=URING_REQUEST_PREFIX_LEN).contains(len))
            .ok_or(ParseError::InvalidLength)?;
        if payload_len > buffer.len() - URING_REQUEST_PREFIX_LEN {
            return Err(ParseError::InvalidLength);
        }
        let start = URING_REQUEST_PREFIX_LEN - prefix_len;
        // Fill the reserved prefix in front of the payload to reuse the contiguous parser.
        unsafe {
            let frame = buffer.as_ptr().cast::<u8>().cast_mut().add(start);
            ptr::copy_nonoverlapping(header.in_out.as_ptr(), frame, REQUEST_HEADER_LEN);
            ptr::copy_nonoverlapping(
                header.opcode_input.as_ptr(),
                frame.add(REQUEST_HEADER_LEN),
                prefix_len - REQUEST_HEADER_LEN,
            );
            Ok(slice::from_raw_parts(frame, request_len))
        }
    }
}

#[derive(Clone, Copy)]
enum SlotCommand {
    Register,
    CommitAndFetch(u64),
}

#[derive(Clone, Copy)]
enum SlotState {
    Unregistered,
    InFlight {
        user_data: u64,
        command: SlotCommand,
        retries: u8,
    },
    WaitingForReply {
        unique: u64,
        commit_id: u64,
    },
}

pub(super) struct FuseUring {
    // Present until Drop takes ownership to close it.
    ring: Option<IoUring<squeue::Entry128>>,
    queue: ManuallyDrop<Box<UringQueue>>,
    released: OwnedFd,
    qid: u16,
    states: [SlotState; URING_QUEUE_DEPTH],
    next_user_data: u64,
    submit_retry: Option<(Instant, u8)>,
    pending: HashMap<u64, usize, URING_QUEUE_DEPTH, 2, 1>,
    reply_sender: mpsc::Sender<PendingReply>,
    reply_receiver: mpsc::Receiver<PendingReply>,
}

impl Drop for FuseUring {
    fn drop(&mut self) {
        drop(self.ring.take());

        // The ring's fixed file table keeps the pipe's only writer open until the kernel
        // finishes cancelling commands. Block until the read end reports EOF.
        loop {
            match read(&self.released, &mut [0]) {
                Ok(0) => break,
                Ok(_) | Err(Errno::EINTR) => continue,
                // Keep the queue allocated if the kernel may still hold its addresses.
                Err(_) => return,
            }
        }
        // SAFETY: EOF confirms that the kernel has finished using the queue.
        unsafe { ManuallyDrop::drop(&mut self.queue) };
    }
}

impl AsFd for FuseUring {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.ring.as_ref().unwrap().as_fd()
    }
}

impl FuseUring {
    pub(super) fn new(fuse_file: &File, config: InitConfig, qid: u16) -> io::Result<Self> {
        // SAFETY: sysconf with _SC_PAGESIZE has no pointer arguments or preconditions.
        let page_size = unsafe { libc::sysconf(libc::_SC_PAGESIZE) };
        if page_size <= 0 {
            return Err(io::Error::other("cannot determine the Linux page size"));
        }
        let max_pages = if config.flags.contains(Flags::MAX_PAGES) {
            usize::from(config.max_pages.max(1))
        } else {
            FUSE_DEFAULT_MAX_PAGES
        };
        let payload_len = (page_size as usize)
            .checked_mul(max_pages)
            .ok_or(Errno::EOVERFLOW)?
            .max(config.max_write as usize)
            .max(URING_MIN_PAYLOAD_LEN);
        let queue = UringQueue::new(payload_len)?;
        let ring = IoUring::builder().build(URING_QUEUE_DEPTH as u32)?;
        let (released, writer) = pipe2(OFlag::O_CLOEXEC)?;
        ring.submitter()
            .register_files(&[fuse_file.as_raw_fd(), writer.as_raw_fd()])?;
        drop(writer);
        let (reply_sender, reply_receiver) = mpsc::channel();
        let pending = HashMap::new(1);
        Ok(Self {
            ring: Some(ring),
            queue: ManuallyDrop::new(queue),
            released,
            qid,
            states: [SlotState::Unregistered; URING_QUEUE_DEPTH],
            next_user_data: 0,
            submit_retry: None,
            pending,
            reply_sender,
            reply_receiver,
        })
    }

    // Submit the initial registrations without waiting for requests.
    pub(super) fn register(&mut self) -> io::Result<()> {
        if self
            .states
            .iter()
            .any(|state| !matches!(state, SlotState::Unregistered))
        {
            return Err(Errno::EALREADY.into());
        }
        self.queue.prepare_iovecs();
        for index in 0..URING_QUEUE_DEPTH {
            self.enqueue(index, SlotCommand::Register, 0)?;
        }
        self.submit()
    }

    // Return successfully after the worker's stop fd becomes readable.
    pub(super) fn run(
        &mut self,
        filesystem: &impl FileSystem,
        config: InitConfig,
        dirent_name_max: usize,
        stop_fd: &EventFd,
    ) -> io::Result<()> {
        let wake_fd = Arc::new(EventFd::from_flags(
            EfdFlags::EFD_CLOEXEC | EfdFlags::EFD_NONBLOCK,
        )?);
        loop {
            let mut fds = [
                PollFd::new(stop_fd.as_fd(), PollFlags::POLLIN),
                PollFd::new(wake_fd.as_fd(), PollFlags::POLLIN),
                PollFd::new(self.as_fd(), PollFlags::POLLIN),
            ];
            match poll(&mut fds, self.submit_retry_timeout()) {
                Ok(_) => {}
                Err(Errno::EINTR) => continue,
                Err(error) => return Err(error.into()),
            }

            let stop_events = fds[0].revents().unwrap_or(PollFlags::empty());
            Self::check_poll_events(stop_events)?;
            if stop_events.contains(PollFlags::POLLIN) {
                return Ok(());
            }

            let wake_events = fds[1].revents().unwrap_or(PollFlags::empty());
            Self::check_poll_events(wake_events)?;
            if wake_events.contains(PollFlags::POLLIN) {
                match wake_fd.read() {
                    Ok(_) | Err(Errno::EAGAIN | Errno::EINTR) => {}
                    Err(error) => return Err(error.into()),
                }
            }

            let ring_events = fds[2].revents().unwrap_or(PollFlags::empty());

            self.handle_events(filesystem, config, dirent_name_max, &wake_fd, ring_events)?;
        }
    }

    pub(super) fn submit_retry_timeout(&self) -> PollTimeout {
        self.submit_retry
            .map_or(PollTimeout::NONE, |(retry_at, _)| {
                duration_to_poll_timeout(retry_at.saturating_duration_since(Instant::now()))
            })
    }

    // Handle ring completions, ready replies, or a due submission retry.
    pub(super) fn handle_events(
        &mut self,
        filesystem: &impl FileSystem,
        config: InitConfig,
        dirent_name_max: usize,
        wake_fd: &Arc<EventFd>,
        ring_events: PollFlags,
    ) -> io::Result<()> {
        Self::check_poll_events(ring_events)?;

        // Dealing with the first thing: submitting ready reply.
        while let Ok((unique, result)) = self.reply_receiver.try_recv() {
            let index = self.pending.remove(&unique).ok_or_else(|| {
                io::Error::other(format!("no FUSE io_uring slot for reply {unique}"))
            })?;
            let payload = result.and_then(|payload| {
                reply::serialize_reply(
                    payload,
                    Some(config.protocol_version),
                    Some(config.flags),
                    dirent_name_max,
                )
            });
            self.queue_reply(index, unique, payload.as_deref().map_err(|error| *error))?;
        }
        self.submit()?;

        // Dealing with the second thing: dispatching CQE
        let mut completion_storage = [const { MaybeUninit::uninit() }; URING_QUEUE_DEPTH];
        let completions = {
            let mut completion_queue = self.ring.as_mut().unwrap().completion();
            let dropped_cqe_count = completion_queue.overflow();
            if dropped_cqe_count != 0 {
                return Err(io::Error::other(format!(
                    "FUSE io_uring dropped {dropped_cqe_count} CQEs"
                )));
            }
            let count = completion_queue.len();
            if count > URING_QUEUE_DEPTH {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("FUSE io_uring has {count} CQEs for {URING_QUEUE_DEPTH} slots"),
                ));
            }
            completion_queue.fill(&mut completion_storage)
        };
        for completion in completions.iter() {
            self.read_and_dispatch_request(completion, filesystem, config, wake_fd)?;
        }
        self.submit()
    }

    fn check_poll_events(events: PollFlags) -> io::Result<()> {
        if events.contains(PollFlags::POLLNVAL) {
            return Err(Errno::EBADF.into());
        }
        if events.intersects(PollFlags::POLLERR | PollFlags::POLLHUP) {
            return Err(Errno::EIO.into());
        }
        Ok(())
    }

    fn read_and_dispatch_request(
        &mut self,
        completion: &cqueue::Entry,
        filesystem: &impl FileSystem,
        config: InitConfig,
        wake_fd: &Arc<EventFd>,
    ) -> io::Result<()> {
        let token = completion.user_data();
        let index = (token % URING_QUEUE_DEPTH as u64) as usize;
        let SlotState::InFlight {
            user_data,
            command,
            retries,
        } = self.states[index]
        else {
            return Err(Self::unexpected_completion(index, token));
        };
        let result = completion.result();
        if token != user_data || cqueue::more(completion.flags()) || !(-4095..=0).contains(&result)
        {
            return Err(Self::unexpected_completion(index, token));
        }

        if result < 0 {
            let errno = -result;
            return match (Errno::from_raw(errno), command) {
                // Linux may reject a command before it reaches the FUSE handler.
                (Errno::EAGAIN | Errno::EINTR, _) if retries < URING_MAX_RETRIES => {
                    self.enqueue(index, command, retries + 1)
                }
                (Errno::EAGAIN | Errno::EINTR, SlotCommand::Register) => {
                    self.states[index] = SlotState::Unregistered;
                    if self
                        .states
                        .iter()
                        .all(|state| matches!(state, SlotState::Unregistered))
                    {
                        return Err(io::Error::other(
                            "no FUSE io_uring slots survived registration",
                        ));
                    }
                    Ok(())
                }
                (Errno::ENOENT, SlotCommand::CommitAndFetch(commit_id)) => Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!(
                        "kernel could not find FUSE io_uring commit ID {commit_id} for slot {index}"
                    ),
                )),
                // A failed REGISTER can disable io_uring for the whole FUSE connection.
                _ => Err(io::Error::from_raw_os_error(errno)),
            };
        }

        let queue = &self.queue;
        // SAFETY: A successful CQE transfers access to this slot until its next SQE is published.
        let header = unsafe { &*queue.headers[index].get() };
        let unique = u64::from_ne_bytes(header.in_out[8..16].try_into().unwrap());
        let commit_id = header.commit_id;
        if unique == 0 || commit_id == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "FUSE io_uring slot {index} received unique {unique} and commit ID {commit_id}"
                ),
            ));
        }
        self.states[index] = SlotState::WaitingForReply { unique, commit_id };

        // SAFETY: No command can write to this slot while parsing or dispatch borrows the buffer.
        let request = unsafe { queue.request_bytes(index) }.and_then(|bytes| {
            request::parse_fuse_request(bytes, Some(config.protocol_version), Some(config.flags))
        });
        let result = match request {
            Ok(request) => {
                let expects_reply = !matches!(
                    request.payload,
                    request::Payload::Forget(_)
                        | request::Payload::BatchForget(_)
                        | request::Payload::Interrupt(_)
                        | request::Payload::NotifyReply(_)
                );
                if expects_reply {
                    self.pending.insert(unique, index).map_err(|error| {
                        io::Error::other(format!(
                            "cannot track FUSE io_uring request {unique}: {error:?}"
                        ))
                    })?;
                }
                let result = dispatch_request(filesystem, request, &self.reply_sender, wake_fd);
                if expects_reply {
                    if result.is_ok() {
                        return Ok(());
                    }
                    self.pending.remove(&unique);
                }
                result
            }
            Err(error) => Err(error),
        };
        match result {
            // COMMIT_AND_FETCH returns the slot even for an opcode with no userspace reply.
            Ok(()) => self.queue_reply(index, unique, Ok(&[])),
            Err(ParseError::UnsupportedOpcode(_) | ParseError::UnexpectedOpcode(_)) => {
                self.queue_reply(index, unique, Err(Errno::ENOSYS))
            }
            Err(_) => self.queue_reply(index, unique, Err(Errno::EPROTO)),
        }
    }

    fn unexpected_completion(index: usize, token: u64) -> io::Error {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("unexpected FUSE io_uring completion {token} for slot {index}"),
        )
    }

    fn enqueue(&mut self, index: usize, command: SlotCommand, retries: u8) -> io::Result<()> {
        let mut cmd = [0; 80];
        cmd[16..18].copy_from_slice(&self.qid.to_ne_bytes());
        let entry = match command {
            SlotCommand::Register => {
                opcode::UringCmd80::new(FUSE_FIXED_FILE, FUSE_IO_URING_CMD_REGISTER)
                    .cmd(cmd)
                    .addr(Some(self.queue.iovecs[index].as_ptr() as u64))
                    .len(2)
                    .build()
            }
            SlotCommand::CommitAndFetch(commit_id) => {
                cmd[8..16].copy_from_slice(&commit_id.to_ne_bytes());
                opcode::UringCmd80::new(FUSE_FIXED_FILE, FUSE_IO_URING_CMD_COMMIT_AND_FETCH)
                    .cmd(cmd)
                    .build()
            }
        };
        let user_data = self.next_user_data + index as u64;
        let entry = entry.user_data(user_data);
        let ring = self.ring.as_mut().unwrap();
        // SAFETY: The buffers and fixed file remain alive until all submitted commands quiesce.
        unsafe { ring.submission().push(&entry) }
            .map_err(|_| io::Error::other("FUSE io_uring submission queue is full"))?;
        self.states[index] = SlotState::InFlight {
            user_data,
            command,
            retries,
        };
        self.next_user_data = self.next_user_data.wrapping_add(URING_QUEUE_DEPTH as u64);
        Ok(())
    }

    fn submit(&mut self) -> io::Result<()> {
        let mut retries = match self.submit_retry {
            Some((retry_at, _)) if retry_at > Instant::now() => return Ok(()),
            Some((_, retries)) => retries,
            None => 0,
        };
        self.submit_retry = None;
        let ring = self.ring.as_mut().unwrap();
        loop {
            let sq = ring.submission();
            if sq.dropped() != 0 {
                return Err(io::Error::other("FUSE io_uring dropped a submission"));
            }
            if sq.is_empty() {
                return Ok(());
            }
            drop(sq);
            match ring.submit() {
                Ok(submitted) if submitted != 0 => retries = 0,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) if error.raw_os_error() != Some(Errno::EAGAIN as i32) => {
                    return Err(error);
                }
                _ if retries == URING_MAX_RETRIES => return Err(Errno::EAGAIN.into()),
                _ => {
                    self.submit_retry =
                        Some((Instant::now() + calculate_retry_delay(retries), retries + 1));
                    return Ok(());
                }
            }
        }
    }

    fn queue_reply(
        &mut self,
        index: usize,
        unique: u64,
        result: Result<&[u8], Errno>,
    ) -> io::Result<()> {
        let SlotState::WaitingForReply {
            unique: pending_unique,
            commit_id,
        } = self.states[index]
        else {
            return Err(io::Error::other(format!(
                "FUSE io_uring slot {index} is not waiting for a reply"
            )));
        };
        if unique != pending_unique {
            return Err(io::Error::other(format!(
                "FUSE io_uring slot {index} is waiting for reply {pending_unique}, got {unique}"
            )));
        }

        let queue = &self.queue;
        let buffer = &queue.slot_buffer(index)[URING_REQUEST_PREFIX_LEN..];
        let (error, payload): (i32, &[u8]) = match result {
            Ok(bytes) if bytes.len() <= buffer.len().min(MAX_REPLY_PAYLOAD_LEN) => (0, bytes),
            Ok(_) => (-(Errno::EOVERFLOW as i32), &[]),
            Err(Errno::UnknownErrno) => (-(Errno::EIO as i32), &[]),
            Err(errno) => (-(errno as i32), &[]),
        };

        // SAFETY: This slot is in userspace and the reply fits its payload buffer. The next SQE
        // is published only after the header and payload are complete.
        unsafe {
            let header = &mut *queue.headers[index].get();
            let len = (REPLY_HEADER_LEN + payload.len()) as u32;
            header.in_out[..4].copy_from_slice(&len.to_ne_bytes());
            header.in_out[4..8].copy_from_slice(&error.to_ne_bytes());
            header.in_out[8..REPLY_HEADER_LEN].copy_from_slice(&unique.to_ne_bytes());
            header.payload_len = payload.len() as u32;
            ptr::copy_nonoverlapping(
                payload.as_ptr(),
                buffer.as_ptr().cast::<u8>().cast_mut(),
                payload.len(),
            );
        }
        self.enqueue(index, SlotCommand::CommitAndFetch(commit_id), 0)
    }
}
