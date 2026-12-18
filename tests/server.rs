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

async fn start_server_with_limit(max_connections: usize) -> TestServer {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (shutdown, rx) = oneshot::channel::<()>();

    let task = tokio::spawn(async move {
        server::run_with_limit(
            listener,
            async {
                let _ = rx.await;
            },
            max_connections,
        )
        .await;
    });

    TestServer {
        addr,
        shutdown,
        task,
    }
}

// Encodes a command the way redis-cli sends it: an array of bulk strings.
fn resp<T: AsRef<[u8]>>(args: &[T]) -> Vec<u8> {
    let mut out = format!("*{}\r\n", args.len()).into_bytes();
    for arg in args {
        let arg = arg.as_ref();
        out.extend(format!("${}\r\n", arg.len()).into_bytes());
        out.extend(arg);
        out.extend(b"\r\n");
    }
    out
}

async fn expect<T: AsRef<[u8]>>(stream: &mut TcpStream, args: &[T], reply: &[u8]) {
    let got = send(stream, &resp(args), reply.len()).await;
    assert_eq!(
        String::from_utf8_lossy(&got),
        String::from_utf8_lossy(reply),
        "reply to {:?}",
        args.iter()
            .map(|a| String::from_utf8_lossy(a.as_ref()).into_owned())
            .collect::<Vec<_>>()
    );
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

#[tokio::test]
async fn commands_over_the_wire() {
    let server = start_server().await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();

    expect(&mut client, &["SET", "a", "1"], b"+OK\r\n").await;
    expect(&mut client, &["GET", "a"], b"$1\r\n1\r\n").await;
    expect(&mut client, &["GET", "missing"], b"$-1\r\n").await;
    expect(&mut client, &["EXISTS", "a", "b"], b":1\r\n").await;
    expect(&mut client, &["ECHO", "hi"], b"$2\r\nhi\r\n").await;
    expect(&mut client, &["PING", "hello"], b"$5\r\nhello\r\n").await;
    expect(&mut client, &["ping"], b"+PONG\r\n").await;
    expect(&mut client, &["DEL", "a", "b"], b":1\r\n").await;
    expect(&mut client, &["GET", "a"], b"$-1\r\n").await;
}

#[tokio::test]
async fn errors_do_not_close_the_connection() {
    let server = start_server().await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();

    expect(&mut client, &["FOO"], b"-ERR unknown command 'foo'\r\n").await;
    expect(
        &mut client,
        &["GET"],
        b"-ERR wrong number of arguments for 'get' command\r\n",
    )
    .await;
    expect(
        &mut client,
        &["SET", "a", "1", "EX", "0"],
        b"-ERR invalid expire time in 'set' command\r\n",
    )
    .await;

    // not an array of bulk strings at all
    let reply = send(&mut client, b"+OK\r\n", 37).await;
    assert_eq!(reply, b"-ERR Protocol error: expected array\r\n");

    expect(&mut client, &["PING"], b"+PONG\r\n").await;
}

#[tokio::test(start_paused = true)]
async fn expired_key_disappears_for_clients() {
    let server = start_server().await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();

    expect(&mut client, &["SET", "k", "v", "PX", "1500"], b"+OK\r\n").await;
    expect(&mut client, &["GET", "k"], b"$1\r\nv\r\n").await;

    tokio::time::sleep(Duration::from_secs(2)).await;

    expect(&mut client, &["GET", "k"], b"$-1\r\n").await;
    expect(&mut client, &["EXISTS", "k"], b":0\r\n").await;
}

#[tokio::test]
async fn pipelined_commands_are_answered_in_order() {
    let server = start_server().await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();

    let mut batch = resp(&["SET", "a", "1"]);
    batch.extend(resp(&["GET", "a"]));
    batch.extend(resp(&["DEL", "a"]));
    batch.extend(resp(&["GET", "a"]));

    let expected = b"+OK\r\n$1\r\n1\r\n:1\r\n$-1\r\n";
    let reply = send(&mut client, &batch, expected.len()).await;
    assert_eq!(reply, expected);
}

#[tokio::test]
async fn request_sent_one_byte_at_a_time() {
    let server = start_server().await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();
    client.set_nodelay(true).unwrap();

    let mut batch = resp(&["SET", "a", "1"]);
    batch.extend(resp(&["GET", "a"]));
    for byte in &batch {
        client.write_all(&[*byte]).await.unwrap();
    }

    let expected = b"+OK\r\n$1\r\n1\r\n";
    let mut reply = vec![0; expected.len()];
    client.read_exact(&mut reply).await.unwrap();
    assert_eq!(reply, expected);
}

#[tokio::test]
async fn values_are_binary_safe_and_can_be_large() {
    let server = start_server().await;
    let mut client = TcpStream::connect(server.addr).await.unwrap();

    expect(&mut client, &["SET", "crlf", "a\r\nb"], b"+OK\r\n").await;
    expect(&mut client, &["GET", "crlf"], b"$4\r\na\r\nb\r\n").await;

    expect(&mut client, &["SET", "empty", ""], b"+OK\r\n").await;
    expect(&mut client, &["GET", "empty"], b"$0\r\n\r\n").await;

    let big = "x".repeat(1_000_000);
    expect(&mut client, &["SET", "big", big.as_str()], b"+OK\r\n").await;
    let reply = send(&mut client, &resp(&["GET", "big"]), 1_000_000 + 12).await;
    assert!(reply.starts_with(b"$1000000\r\n"));
    assert!(reply.ends_with(b"xxx\r\n"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn many_clients_at_once() {
    const CLIENTS: usize = 50;
    const KEYS_PER_CLIENT: usize = 100;

    let server = start_server().await;
    let addr = server.addr;

    let mut tasks = Vec::new();
    for client_id in 0..CLIENTS {
        tasks.push(tokio::spawn(async move {
            let mut client = TcpStream::connect(addr).await.unwrap();
            for i in 0..KEYS_PER_CLIENT {
                let key = format!("c{client_id}-{i}");
                let value = format!("v{i}");
                expect(&mut client, &["SET", &key, &value], b"+OK\r\n").await;

                let reply = format!("${}\r\n{value}\r\n", value.len());
                expect(&mut client, &["GET", &key], reply.as_bytes()).await;

                // everybody also hammers one shared key
                expect(&mut client, &["SET", "shared", &value], b"+OK\r\n").await;
            }
        }));
    }
    for task in tasks {
        task.await.unwrap();
    }

    // every key written by every client is there
    let mut keys = vec!["EXISTS".to_string()];
    for client_id in 0..CLIENTS {
        for i in 0..KEYS_PER_CLIENT {
            keys.push(format!("c{client_id}-{i}"));
        }
    }
    let mut client = TcpStream::connect(addr).await.unwrap();
    let reply = format!(":{}\r\n", CLIENTS * KEYS_PER_CLIENT);
    expect(&mut client, &keys, reply.as_bytes()).await;
}

#[tokio::test]
async fn connection_limit_makes_extra_clients_wait() {
    let server = start_server_with_limit(2).await;

    let mut first = TcpStream::connect(server.addr).await.unwrap();
    let mut second = TcpStream::connect(server.addr).await.unwrap();
    expect(&mut first, &["PING"], b"+PONG\r\n").await;
    expect(&mut second, &["PING"], b"+PONG\r\n").await;

    // the kernel accepts the third connection, but the server does not serve it yet
    let mut third = TcpStream::connect(server.addr).await.unwrap();
    third.write_all(&resp(&["PING"])).await.unwrap();
    let mut reply = [0; 7];
    let early = timeout(Duration::from_millis(300), third.read_exact(&mut reply)).await;
    assert!(early.is_err(), "third client was served over the limit");

    // a slot frees up
    drop(first);
    timeout(Duration::from_secs(2), third.read_exact(&mut reply))
        .await
        .expect("third client was never served")
        .unwrap();
    assert_eq!(&reply, b"+PONG\r\n");
}
