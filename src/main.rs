use mini_redis::server;
use tokio::net::TcpListener;

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();

    if let Err(err) = server::run(listener).await {
        eprintln!("server error: {err}");
    }
}
