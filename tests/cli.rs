use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};

fn binary() -> Command {
    Command::new(env!("CARGO_BIN_EXE_mini-redis"))
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

// Kills the server process even if the test fails halfway.
struct RunningServer(Child);

impl Drop for RunningServer {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn start(port: u16) -> (RunningServer, BufReader<std::process::ChildStderr>) {
    let mut child = binary()
        .arg(port.to_string())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut stderr = BufReader::new(child.stderr.take().unwrap());

    let mut line = String::new();
    stderr.read_line(&mut line).unwrap();
    assert_eq!(line.trim(), format!("listening on port {port}"));
    (RunningServer(child), stderr)
}

#[test]
fn rejects_an_invalid_port() {
    let output = binary().arg("not-a-port").output().unwrap();

    assert_eq!(output.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&output.stderr).contains("invalid port: not-a-port"));
}

#[test]
fn reports_a_port_that_is_already_taken() {
    let taken = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = taken.local_addr().unwrap().port();

    let output = binary().arg(port.to_string()).output().unwrap();

    assert_eq!(output.status.code(), Some(1));
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains(&format!("cannot listen on port {port}")));
}

#[test]
fn serves_clients_on_the_requested_port() {
    let port = free_port();
    let (_server, _stderr) = start(port);

    let mut client = TcpStream::connect(("127.0.0.1", port)).unwrap();
    client.write_all(b"*1\r\n$4\r\nPING\r\n").unwrap();

    let mut reply = [0; 7];
    client.read_exact(&mut reply).unwrap();
    assert_eq!(&reply, b"+PONG\r\n");
}

#[cfg(unix)]
#[test]
fn stops_cleanly_on_sigint() {
    let port = free_port();
    let (mut server, mut stderr) = start(port);

    // an open client must not keep the process alive
    let _client = TcpStream::connect(("127.0.0.1", port)).unwrap();

    let pid = server.0.id().to_string();
    let status = Command::new("kill").args(["-INT", &pid]).status().unwrap();
    assert!(status.success());

    let exit = server.0.wait().unwrap();
    assert!(exit.success(), "exit status: {exit}");

    let mut rest = String::new();
    stderr.read_to_string(&mut rest).unwrap();
    assert!(rest.contains("shutting down"));
}
