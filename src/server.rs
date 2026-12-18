use tokio::net::{TcpListener, TcpStream};

use crate::cmd::Command;
use crate::connection::Connection;
use crate::db::{Db, DbDropGuard};
use crate::frame::Frame;

pub async fn run(listener: TcpListener) -> crate::Result<()> {
    let db_guard = DbDropGuard::new();

    loop {
        let (socket, _) = listener.accept().await?;
        let db = db_guard.db();

        tokio::spawn(async move {
            if let Err(err) = handle(socket, db).await {
                eprintln!("connection error: {err}");
            }
        });
    }
}

async fn handle(socket: TcpStream, db: Db) -> crate::Result<()> {
    let mut connection = Connection::new(socket);

    while let Some(frame) = connection.read_frame().await? {
        let response = match Command::from_frame(frame) {
            Ok(cmd) => cmd.apply(&db),
            Err(msg) => Frame::Error(msg),
        };
        connection.write_frame(&response).await?;
    }
    Ok(())
}
