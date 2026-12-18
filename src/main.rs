mod frame;

use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use bytes::Bytes;

type Db = Arc<Mutex<HashMap<String, Bytes>>>;

#[tokio::main]
async fn main() {
    let listener = TcpListener::bind("127.0.0.1:6379").await.unwrap();
    let db: Db = Arc::new(Mutex::new(HashMap::new()));

    loop {
        let (socket, _) = listener.accept().await.unwrap();
        let db = db.clone();
        tokio::spawn(async move {
            process(socket, db).await;
        });
    }
}

async fn process(socket: TcpStream, db: Db) {
    let (reader, mut writer) = socket.into_split();
    let mut lines = BufReader::new(reader).lines();

    while let Some(line) = lines.next_line().await.unwrap() {
        let reply = execute(&line, &db);
        writer.write_all(reply.as_bytes()).await.unwrap();
    }
}

fn execute(line: &str, db: &Db) -> String {
    let mut parts = line.split_whitespace();

    match (parts.next(), parts.next(), parts.next()) {
        (Some("SET"), Some(key), Some(value)) => {
            let value = Bytes::copy_from_slice(value.as_bytes());
            db.lock().unwrap().insert(key.to_string(), value);
            "OK\n".to_string()
        }
        (Some("GET"), Some(key), None) => match db.lock().unwrap().get(key) {
            Some(value) => format!("{}\n", String::from_utf8_lossy(value)),
            None => "(nil)\n".to_string(),
        },
        _ => "ERR unknown command\n".to_string(),
    }
}
