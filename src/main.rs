use std::process;

use mini_redis::server;
use tokio::net::TcpListener;
use tokio::signal;

const DEFAULT_PORT: u16 = 6379;

#[tokio::main]
async fn main() {
    let port = match std::env::args().nth(1) {
        Some(arg) => arg.parse().unwrap_or_else(|_| {
            eprintln!("invalid port: {arg}");
            process::exit(2);
        }),
        None => DEFAULT_PORT,
    };

    let listener = match TcpListener::bind(("127.0.0.1", port)).await {
        Ok(listener) => listener,
        Err(err) => {
            eprintln!("cannot listen on port {port}: {err}");
            process::exit(1);
        }
    };
    eprintln!("listening on port {port}");

    server::run(listener, signal::ctrl_c()).await;
}
