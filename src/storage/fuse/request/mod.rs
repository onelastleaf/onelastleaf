mod extensions;
mod header;
mod parse;
mod payload;

pub use extensions::{Extensions, SecurityContext};
pub use header::Header;
pub(super) use parse::parse_fuse_request;
pub use payload::*;

pub(super) const REQUEST_HEADER_LEN: usize = 40;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Request<'a> {
    pub header: header::Header,
    pub payload: payload::Payload<'a>,
    pub extensions: Option<extensions::Extensions<'a>>,
}
