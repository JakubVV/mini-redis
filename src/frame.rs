use std::fmt;
use std::io::Cursor;

use bytes::{Buf, Bytes};

#[derive(Clone, Debug, PartialEq)]
pub enum Frame {
    Simple(String),
    Error(String),
    Integer(i64),
    Bulk(Bytes),
    Null,
    Array(Vec<Frame>),
}

#[derive(Debug, PartialEq)]
pub enum Error {
    // buffer does not hold a whole frame yet
    Incomplete,
    Invalid(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Incomplete => "stream ended early".fmt(f),
            Error::Invalid(msg) => msg.fmt(f),
        }
    }
}

impl std::error::Error for Error {}