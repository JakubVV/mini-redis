use std::fmt;
use std::io::Cursor;

use bytes::{Buf, BufMut, Bytes, BytesMut};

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

// Commands are flat arrays, so a small limit is enough and keeps recursion bounded.
const MAX_DEPTH: usize = 8;

impl Frame {
    // Walks the buffer without allocating, to learn whether a full frame is there.
    pub fn check(src: &mut Cursor<&[u8]>) -> Result<(), Error> {
        Frame::check_nested(src, 0)
    }

    fn check_nested(src: &mut Cursor<&[u8]>, depth: usize) -> Result<(), Error> {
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
                if depth >= MAX_DEPTH {
                    return Err(Error::Invalid("frame nested too deeply".into()));
                }
                let len = to_len(get_decimal(src)?)?;
                for _ in 0..len {
                    Frame::check_nested(src, depth + 1)?;
                }
                Ok(())
            }
            actual => Err(Error::Invalid(format!(
                "invalid frame type byte `{actual}`"
            ))),
        }
    }

    // Expects that check() has already succeeded on the same bytes.
    pub fn parse(src: &mut Cursor<&[u8]>) -> Result<Frame, Error> {
        Frame::parse_nested(src, 0)
    }

    fn parse_nested(src: &mut Cursor<&[u8]>, depth: usize) -> Result<Frame, Error> {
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
                if depth >= MAX_DEPTH {
                    return Err(Error::Invalid("frame nested too deeply".into()));
                }
                let len = to_len(get_decimal(src)?)?;
                let mut items = Vec::with_capacity(len);
                for _ in 0..len {
                    items.push(Frame::parse_nested(src, depth + 1)?);
                }
                Ok(Frame::Array(items))
            }
            actual => Err(Error::Invalid(format!(
                "invalid frame type byte `{actual}`"
            ))),
        }
    }

    pub fn encode(&self, dst: &mut BytesMut) {
        match self {
            Frame::Simple(s) => put_line(dst, b'+', s),
            Frame::Error(s) => put_line(dst, b'-', s),
            Frame::Integer(n) => put_decimal(dst, b':', *n),
            Frame::Bulk(data) => {
                put_decimal(dst, b'$', data.len() as i64);
                dst.put_slice(data);
                dst.put_slice(b"\r\n");
            }
            Frame::Null => dst.put_slice(b"$-1\r\n"),
            Frame::Array(items) => {
                put_decimal(dst, b'*', items.len() as i64);
                for item in items {
                    item.encode(dst);
                }
            }
        }
    }
}

// Simple strings and errors are single lines, so line breaks inside would split the frame.
fn put_line(dst: &mut BytesMut, prefix: u8, text: &str) {
    dst.put_u8(prefix);
    dst.extend(
        text.bytes()
            .map(|b| if matches!(b, b'\r' | b'\n') { b' ' } else { b }),
    );
    dst.put_slice(b"\r\n");
}

fn put_decimal(dst: &mut BytesMut, prefix: u8, n: i64) {
    dst.put_u8(prefix);
    dst.put_slice(n.to_string().as_bytes());
    dst.put_slice(b"\r\n");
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

#[cfg(test)]
mod tests {
    use super::*;

    fn parse_bytes(data: &[u8]) -> Result<Frame, Error> {
        let mut cursor = Cursor::new(data);
        Frame::check(&mut cursor)?;
        cursor.set_position(0);
        Frame::parse(&mut cursor)
    }

    #[test]
    fn simple_and_error() {
        assert_eq!(parse_bytes(b"+OK\r\n"), Ok(Frame::Simple("OK".into())));
        assert_eq!(
            parse_bytes(b"-ERR boom\r\n"),
            Ok(Frame::Error("ERR boom".into()))
        );
    }

    #[test]
    fn integer() {
        assert_eq!(parse_bytes(b":42\r\n"), Ok(Frame::Integer(42)));
        assert_eq!(parse_bytes(b":-7\r\n"), Ok(Frame::Integer(-7)));
    }

    #[test]
    fn bulk_and_null() {
        assert_eq!(
            parse_bytes(b"$5\r\nhello\r\n"),
            Ok(Frame::Bulk(Bytes::from("hello")))
        );
        assert_eq!(parse_bytes(b"$0\r\n\r\n"), Ok(Frame::Bulk(Bytes::new())));
        assert_eq!(parse_bytes(b"$-1\r\n"), Ok(Frame::Null));
    }

    #[test]
    fn bulk_with_crlf_inside() {
        let frame = parse_bytes(b"$4\r\na\r\nb\r\n").unwrap();
        assert_eq!(frame, Frame::Bulk(Bytes::from("a\r\nb")));
    }

    #[test]
    fn array_like_redis_cli_sends() {
        let frame = parse_bytes(b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n").unwrap();
        assert_eq!(
            frame,
            Frame::Array(vec![
                Frame::Bulk(Bytes::from("SET")),
                Frame::Bulk(Bytes::from("a")),
                Frame::Bulk(Bytes::from("1")),
            ])
        );
    }

    #[test]
    fn incomplete_input() {
        for data in [
            &b""[..],
            b"+OK",
            b"+OK\r",
            b"$5\r\nhel",
            b"*2\r\n$1\r\na\r\n",
        ] {
            assert_eq!(parse_bytes(data), Err(Error::Incomplete), "{data:?}");
        }
    }

    #[test]
    fn invalid_input() {
        assert!(matches!(parse_bytes(b"?foo\r\n"), Err(Error::Invalid(_))));
        assert!(matches!(parse_bytes(b":abc\r\n"), Err(Error::Invalid(_))));
        assert!(matches!(
            parse_bytes(b"$3\r\nabcde\r\n"),
            Err(Error::Invalid(_))
        ));
    }

    #[test]
    fn line_frames_cannot_contain_line_breaks() {
        let mut out = BytesMut::new();
        Frame::Error("ERR bad\r\n+injected".into()).encode(&mut out);
        Frame::Simple("a\nb".into()).encode(&mut out);
        assert_eq!(&out[..], b"-ERR bad  +injected\r\n+a b\r\n");
    }

    #[test]
    fn nesting_is_limited() {
        let shallow = "*1\r\n".repeat(MAX_DEPTH) + ":1\r\n";
        assert!(parse_bytes(shallow.as_bytes()).is_ok());

        let deep = "*1\r\n".repeat(MAX_DEPTH + 1) + ":1\r\n";
        assert!(matches!(
            parse_bytes(deep.as_bytes()),
            Err(Error::Invalid(_))
        ));

        let endless = "*1\r\n".repeat(100_000);
        assert!(matches!(
            parse_bytes(endless.as_bytes()),
            Err(Error::Invalid(_))
        ));
    }

    #[test]
    fn cursor_stops_after_first_frame() {
        let data = b"+OK\r\n+NEXT\r\n";
        let mut cursor = Cursor::new(&data[..]);
        Frame::check(&mut cursor).unwrap();
        assert_eq!(cursor.position(), 5);
    }

    #[test]
    fn encode_roundtrip() {
        let frame = Frame::Array(vec![
            Frame::Simple("OK".into()),
            Frame::Error("ERR x".into()),
            Frame::Integer(-3),
            Frame::Bulk(Bytes::from("a\r\nb")),
            Frame::Null,
            Frame::Array(vec![Frame::Integer(1)]),
        ]);
        let mut out = BytesMut::new();
        frame.encode(&mut out);
        assert_eq!(parse_bytes(&out), Ok(frame));
    }
}
