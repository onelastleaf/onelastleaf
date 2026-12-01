use super::{FileSystem, InitConfig};
use super::{request::REQUEST_HEADER_LEN, session::ParseError};
use crate::storage::hashmap::HashMap;
use ::io_uring::{IoUring, squeue};
use nix::{errno::Errno, libc, poll::PollFlags, sys::eventfd::EventFd};
use std::{cell::UnsafeCell, fmt, fs::File, io, ptr, slice, sync::Arc};

const FUSE_IO_URING_CMD_REGISTER: u32 = 1;
const FUSE_IO_URING_CMD_COMMIT_AND_FETCH: u32 = 2;
const URING_QUEUE_DEPTH: usize = 8;
const URING_OPCODE_HEADER_LEN: usize = 128;
const URING_REQUEST_PREFIX_LEN: usize = REQUEST_HEADER_LEN + URING_OPCODE_HEADER_LEN;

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

struct UringSlot {
    header: UnsafeCell<UringRequestHeader>,
    iovecs: [libc::iovec; 2],
}

impl UringSlot {
    // Call only after observing this slot's CQE and before submitting its next command.
    unsafe fn request_bytes<'a>(
        &self,
        buffer: &'a [UnsafeCell<u8>],
    ) -> Result<&'a [u8], ParseError> {
        // The successful CQE transfers access to the slot back to the session thread.
        let header = unsafe { &*self.header.get() };
        if header.flags != 0 || header.commit_id == 0 {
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

struct UringQueue {
    slots: [UringSlot; URING_QUEUE_DEPTH],
    buffer: Vec<UnsafeCell<u8>>,
}

impl UringQueue {
    fn new(buffer_len: usize) -> io::Result<Self> {
        let mut buffer = Vec::new();
        buffer
            .try_reserve_exact(buffer_len)
            .map_err(|_| Errno::ENOMEM)?;
        buffer.resize_with(buffer_len, || UnsafeCell::new(0));
        let slots = std::array::from_fn(|_| UringSlot {
            header: UnsafeCell::new(UringRequestHeader {
                in_out: [0; 128],
                opcode_input: [0; URING_OPCODE_HEADER_LEN],
                flags: 0,
                commit_id: 0,
                payload_len: 0,
                offset: 0,
                reserved: 0,
            }),
            iovecs: [libc::iovec {
                iov_base: ptr::null_mut(),
                iov_len: 0,
            }; 2],
        });
        Ok(Self { slots, buffer })
    }
}

pub(super) struct FuseUring {
    pub(super) ring: IoUring<squeue::Entry128>,
    qid: u16,
    queue: UringQueue,
    pub(super) pending: HashMap<u64, usize, URING_QUEUE_DEPTH, 2, 1>,
}

impl FuseUring {
    pub(super) fn new(fuse_file: &File, config: InitConfig, qid: u16) -> io::Result<Self> {
        todo!()
    }

    // Submit the initial registrations without waiting for requests.
    pub(super) fn register(&mut self, fuse_file: &File) -> io::Result<()> {
        todo!()
    }

    // Return successfully after the worker's stop fd becomes readable.
    pub(super) fn run(
        &mut self,
        fuse_file: &File,
        filesystem: &impl FileSystem,
        config: InitConfig,
        dirent_name_max: usize,
        stop_fd: &EventFd,
    ) -> io::Result<()> {
        todo!()
    }

    // The Session also calls this on a reply wakeup, when there may be no ring events.
    pub(super) fn handle_events(
        &mut self,
        fuse_file: &File,
        filesystem: &impl FileSystem,
        config: InitConfig,
        dirent_name_max: usize,
        wake_fd: &Arc<EventFd>,
        ring_events: PollFlags,
    ) -> io::Result<()> {
        todo!()
    }

    pub(super) fn submit(&mut self) -> io::Result<()> {
        todo!()
    }

    pub(super) fn queue_reply(
        &mut self,
        fuse_file: &File,
        index: usize,
        unique: u64,
        result: Result<&[u8], Errno>,
    ) -> io::Result<()> {
        todo!()
    }
}
