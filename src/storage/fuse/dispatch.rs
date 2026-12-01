use super::{
    FileSystem, reply, request,
    session::{ParseError, PendingReply},
};
use nix::sys::eventfd::EventFd;
use std::sync::{Arc, mpsc};

pub(super) fn dispatch_request(
    filesystem: &impl FileSystem,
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
        request::Payload::CopyFileRange(payload) => {
            filesystem.copy_file_range(header, payload, make_reply(unique, reply_sender, wake_fd))
        }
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
        request::Payload::CopyFileRange64(payload) => {
            filesystem.copy_file_range64(header, payload, make_reply(unique, reply_sender, wake_fd))
        }
    }
    Ok(())
}
