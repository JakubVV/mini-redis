use std::net::SocketAddr;
use std::time::Duration;

use mini_redis::server;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio::time::timeout;

struct TestServer {
    addr: SocketAddr,
    shutdown: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

async fn start_server() -> TestServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown, rx) = oneshot::channel::<()>();

    let task = tokio::spawn(async move {
        server::run(listener, async {
            let _ = rx.await;
        })
        .await;
    });

    TestServer {
        addr,
        shutdown,
        task,
    }
}

async fn send(stream: &mut TcpStream, request: &[u8], reply_len: usize) -> Vec<u8> {
    stream.write_all(request).await.unwrap();

    let mut reply = vec![0; reply_len];
    stream.read_exact(&mut reply).await.unwrap();
    reply
}

#[tokio::test]
async fn ping() {
    let server = start_server().await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();

    let reply = send(&mut client, b"*1\r\n$4\r\nPING\r\n", 7).await;
    assert_eq!(reply, b"+PONG\r\n");
}

#[tokio::test]
async fn data_is_shared_between_connections() {
    let server = start_server().await;
    let mut writer = TcpStream::connect(server.addr).await.unwrap();
    let mut reader = TcpStream::connect(server.addr).await.unwrap();

    let reply = send(&mut writer, b"*3\r\n$3\r\nSET\r\n$1\r\na\r\n$1\r\n1\r\n", 5).await;
    assert_eq!(reply, b"+OK\r\n");

    let reply = send(&mut reader, b"*2\r\n$3\r\nGET\r\n$1\r\na\r\n", 7).await;
    assert_eq!(reply, b"$1\r\n1\r\n");
}

#[tokio::test]
async fn shutdown_closes_connections() {
    let server = start_server().await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();
    send(&mut client, b"*1\r\n$4\r\nPING\r\n", 7).await;

    server.shutdown.send(()).unwrap();

    timeout(Duration::from_secs(1), server.task)
        .await
        .expect("server did not stop in time")
        .unwrap();

    let mut rest = Vec::new();
    client.read_to_end(&mut rest).await.unwrap();
    assert!(rest.is_empty());
}

#[tokio::test]
async fn hostile_client_does_not_take_the_server_down() {
    let server = start_server().await;

    let mut attacker = TcpStream::connect(server.addr).await.unwrap();
    let nested = "*1\r\n".repeat(100_000);
    let _ = attacker.write_all(nested.as_bytes()).await;
    let mut rest = Vec::new();
    let _ = attacker.read_to_end(&mut rest).await;

    let mut client = TcpStream::connect(server.addr).await.unwrap();
    let reply = send(&mut client, b"*1\r\n$4\r\nPING\r\n", 7).await;
    assert_eq!(reply, b"+PONG\r\n");
}

#[tokio::test]
async fn shutdown_does_not_wait_for_a_client_that_stopped_reading() {
    let server = start_server().await;

    let mut writer = TcpStream::connect(server.addr).await.unwrap();
    let mut set = b"*3\r\n$3\r\nSET\r\n$3\r\nbig\r\n$5000000\r\n".to_vec();
    set.extend(vec![b'x'; 5_000_000]);
    set.extend(b"\r\n");
    let reply = send(&mut writer, &set, 5).await;
    assert_eq!(reply, b"+OK\r\n");

    // asks for the value over and over and never reads a single reply
    let mut stalled = TcpStream::connect(server.addr).await.unwrap();
    let request = b"*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n".repeat(50);
    stalled.write_all(&request).await.unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;

    server.shutdown.send(()).unwrap();

    timeout(Duration::from_secs(2), server.task)
        .await
        .expect("server did not stop in time")
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn silent_connection_is_closed() {
    let server = start_server().await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();

    // nothing is ever sent, the paused clock jumps ahead while we wait
    let mut rest = Vec::new();
    timeout(Duration::from_secs(3600), client.read_to_end(&mut rest))
        .await
        .expect("silent connection was never closed")
        .unwrap();
    assert!(rest.is_empty());
}

#[tokio::test(start_paused = true)]
async fn activity_keeps_a_connection_open() {
    let server = start_server().await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();

    // four minutes apart: longer than the limit in total, shorter than it each time
    for _ in 0..3 {
        let reply = send(&mut client, b"*1\r\n$4\r\nPING\r\n", 7).await;
        assert_eq!(reply, b"+PONG\r\n");
        tokio::time::sleep(Duration::from_secs(4 * 60)).await;
    }
}

#[tokio::test(start_paused = true)]
async fn client_that_stopped_reading_is_dropped() {
    let server = start_server().await;

    let mut writer = TcpStream::connect(server.addr).await.unwrap();
    let mut set = b"*3\r\n$3\r\nSET\r\n$3\r\nbig\r\n$5000000\r\n".to_vec();
    set.extend(vec![b'x'; 5_000_000]);
    set.extend(b"\r\n");
    let reply = send(&mut writer, &set, 5).await;
    assert_eq!(reply, b"+OK\r\n");

    let mut stalled = TcpStream::connect(server.addr).await.unwrap();
    let request = b"*2\r\n$3\r\nGET\r\n$3\r\nbig\r\n".repeat(50);
    stalled.write_all(&request).await.unwrap();

    // long enough for the write to time out, without reading anything meanwhile
    tokio::time::sleep(Duration::from_secs(10 * 60)).await;

    // 50 replies of 5 MB would be 250 MB, a dropped connection delivers only what was buffered
    let mut received = Vec::new();
    let finished = timeout(
        Duration::from_secs(3600),
        stalled.read_to_end(&mut received),
    )
    .await;
    assert!(finished.is_ok(), "stalled connection was never closed");
    assert!(
        received.len() < 100_000_000,
        "server kept serving a stalled client"
    );
}
