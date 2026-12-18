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

impl Frame {
    // Walks the buffer without allocating, to learn whether a full frame is there.
    pub fn check(src: &mut Cursor<&[u8]>) -> Result<(), Error> {
        match get_u8(src)? {
            b'+' | b'-' => {
                get_line(src)?;
                Ok(())
            }
            b':' => {
                get_decimal(src)?;
                Ok(())
            }
            b'$' => {
                let len = get_decimal(src)?;
                if len == -1 {
                    return Ok(());
                }
                skip(src, to_len(len)? + 2)
            }
            b'*' => {
                let len = to_len(get_decimal(src)?)?;
                for _ in 0..len {
                    Frame::check(src)?;
                }
                Ok(())
            }
            actual => Err(Error::Invalid(format!("invalid frame type byte `{actual}`"))),
        }
    }

    // Expects that check() has already succeeded on the same bytes.
    pub fn parse(src: &mut Cursor<&[u8]>) -> Result<Frame, Error> {
        match get_u8(src)? {
            b'+' => Ok(Frame::Simple(to_string(get_line(src)?)?)),
            b'-' => Ok(Frame::Error(to_string(get_line(src)?)?)),
            b':' => Ok(Frame::Integer(get_decimal(src)?)),
            b'$' => {
                let len = get_decimal(src)?;
                if len == -1 {
                    return Ok(Frame::Null);
                }
                let len = to_len(len)?;
                if src.remaining() < len + 2 {
                    return Err(Error::Incomplete);
                }
                if &src.chunk()[len..len + 2] != b"\r\n" {
                    return Err(Error::Invalid("bulk string not terminated by CRLF".into()));
                }
                let data = Bytes::copy_from_slice(&src.chunk()[..len]);
                skip(src, len + 2)?;
                Ok(Frame::Bulk(data))
            }
            b'*' => {
                let len = to_len(get_decimal(src)?)?;
                let mut items = Vec::with_capacity(len);
                for _ in 0..len {
                    items.push(Frame::parse(src)?);
                }
                Ok(Frame::Array(items))
            }
            actual => Err(Error::Invalid(format!("invalid frame type byte `{actual}`"))),
        }
    }
}

fn get_u8(src: &mut Cursor<&[u8]>) -> Result<u8, Error> {
    if !src.has_remaining() {
        return Err(Error::Incomplete);
    }
    Ok(src.get_u8())
}

fn skip(src: &mut Cursor<&[u8]>, n: usize) -> Result<(), Error> {
    if src.remaining() < n {
        return Err(Error::Incomplete);
    }
    src.advance(n);
    Ok(())
}

// Returns the line without the trailing CRLF and moves the cursor past it.
fn get_line<'a>(src: &mut Cursor<&'a [u8]>) -> Result<&'a [u8], Error> {
    let buf: &'a [u8] = src.get_ref();
    let start = src.position() as usize;

    for i in start..buf.len().saturating_sub(1) {
        if buf[i] == b'\r' && buf[i + 1] == b'\n' {
            src.set_position((i + 2) as u64);
            return Ok(&buf[start..i]);
        }
    }
    Err(Error::Incomplete)
}

fn get_decimal(src: &mut Cursor<&[u8]>) -> Result<i64, Error> {
    let line = get_line(src)?;
    std::str::from_utf8(line)
        .ok()
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| Error::Invalid("invalid integer".into()))
}

fn to_len(n: i64) -> Result<usize, Error> {
    usize::try_from(n).map_err(|_| Error::Invalid("negative length".into()))
}

fn to_string(line: &[u8]) -> Result<String, Error> {
    String::from_utf8(line.to_vec()).map_err(|_| Error::Invalid("invalid utf-8".into()))
}