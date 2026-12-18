use std::io::{self, Cursor};

use bytes::{Buf, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::frame::{self, Frame};

// An incomplete frame bigger than this is treated as a broken or hostile client.
const MAX_BUFFER: usize = 64 * 1024 * 1024;

pub struct Connection {
    stream: TcpStream,
    buffer: BytesMut,
}

impl Connection {
    pub fn new(stream: TcpStream) -> Connection {
        // replies are small and sent one by one, Nagle would hold them back
        let _ = stream.set_nodelay(true);

        Connection {
            stream,
            buffer: BytesMut::with_capacity(4 * 1024),
        }
    }

    // Returns None when the peer closed the connection between frames.
    pub async fn read_frame(&mut self) -> crate::Result<Option<Frame>> {
        loop {
            if let Some(frame) = self.parse_frame()? {
                return Ok(Some(frame));
            }

            if self.buffer.len() >= MAX_BUFFER {
                return Err("frame too large".into());
            }

            match self.stream.read_buf(&mut self.buffer).await {
                Ok(0) if self.buffer.is_empty() => return Ok(None),
                Ok(0) => return Err("connection reset by peer".into()),
                Ok(_) => {}
                // a client that just disappears is not worth an error line
                Err(err) if err.kind() == io::ErrorKind::ConnectionReset => return Ok(None),
                Err(err) => return Err(err.into()),
            }
        }
    }

    fn parse_frame(&mut self) -> crate::Result<Option<Frame>> {
        let mut buf = Cursor::new(&self.buffer[..]);

        match Frame::check(&mut buf) {
            Ok(()) => {
                let len = buf.position() as usize;
                buf.set_position(0);
                let frame = Frame::parse(&mut buf)?;
                self.buffer.advance(len);
                Ok(Some(frame))
            }
            Err(frame::Error::Incomplete) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }

    pub async fn write_frame(&mut self, frame: &Frame) -> crate::Result<()> {
        let mut out = BytesMut::new();
        frame.encode(&mut out);
        self.stream.write_all(&out).await?;
        self.stream.flush().await?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use tokio::net::TcpListener;

    use super::*;

    // A server-side Connection and the raw client socket on the other end of it.
    async fn pair() -> (Connection, TcpStream) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let client = TcpStream::connect(listener.local_addr().unwrap())
            .await
            .unwrap();
        let (server, _) = listener.accept().await.unwrap();
        (Connection::new(server), client)
    }

    fn ping_frame() -> Frame {
        Frame::Array(vec![Frame::Bulk(Bytes::from("PING"))])
    }

    #[tokio::test]
    async fn reads_a_frame_split_over_several_reads() {
        let (mut conn, mut client) = pair().await;
        let reader = tokio::spawn(async move { conn.read_frame().await.unwrap() });

        for part in [&b"*1\r\n$4"[..], b"\r\nPI", b"NG\r\n"] {
            client.write_all(part).await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        assert_eq!(reader.await.unwrap(), Some(ping_frame()));
    }

    #[tokio::test]
    async fn reads_several_frames_from_one_read() {
        let (mut conn, mut client) = pair().await;
        client
            .write_all(b"*1\r\n$4\r\nPING\r\n+OK\r\n:7\r\n")
            .await
            .unwrap();

        assert_eq!(conn.read_frame().await.unwrap(), Some(ping_frame()));
        assert_eq!(
            conn.read_frame().await.unwrap(),
            Some(Frame::Simple("OK".into()))
        );
        assert_eq!(conn.read_frame().await.unwrap(), Some(Frame::Integer(7)));
    }

    #[tokio::test]
    async fn closed_between_frames_is_not_an_error() {
        let (mut conn, mut client) = pair().await;
        client.write_all(b"+OK\r\n").await.unwrap();
        drop(client);

        assert!(conn.read_frame().await.unwrap().is_some());
        assert_eq!(conn.read_frame().await.unwrap(), None);
    }

    #[tokio::test]
    async fn closed_in_the_middle_of_a_frame_is_an_error() {
        let (mut conn, mut client) = pair().await;
        client.write_all(b"*1\r\n$4\r\nPI").await.unwrap();
        drop(client);

        let err = conn.read_frame().await.unwrap_err();
        assert_eq!(err.to_string(), "connection reset by peer");
    }

    #[tokio::test]
    async fn invalid_frame_is_an_error() {
        let (mut conn, mut client) = pair().await;
        client.write_all(b"?nonsense\r\n").await.unwrap();

        let err = conn.read_frame().await.unwrap_err();
        assert!(err.to_string().contains("invalid frame type byte"));
    }

    #[tokio::test]
    async fn frame_bigger_than_the_buffer_limit_is_rejected() {
        let (mut conn, mut client) = pair().await;
        let writer = tokio::spawn(async move {
            // announces a bulk string far bigger than the limit and keeps sending it
            let _ = client.write_all(b"$900000000\r\n").await;
            let chunk = vec![b'x'; 1 << 20];
            for _ in 0..80 {
                if client.write_all(&chunk).await.is_err() {
                    break;
                }
            }
        });

        let err = conn.read_frame().await.unwrap_err();
        assert_eq!(err.to_string(), "frame too large");

        drop(conn);
        writer.await.unwrap();
    }

    #[tokio::test]
    async fn written_frames_arrive_encoded() {
        let (mut conn, mut client) = pair().await;
        conn.write_frame(&Frame::Simple("OK".into())).await.unwrap();
        conn.write_frame(&Frame::Null).await.unwrap();

        let mut got = vec![0; 10];
        client.read_exact(&mut got).await.unwrap();
        assert_eq!(got, b"+OK\r\n$-1\r\n");
    }
}
