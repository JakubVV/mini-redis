use tokio::sync::broadcast;

// Listens for the server-wide shutdown signal.
pub struct Shutdown {
    is_shutdown: bool,
    notify: broadcast::Receiver<()>,
}

impl Shutdown {
    pub fn new(notify: broadcast::Receiver<()>) -> Shutdown {
        Shutdown {
            is_shutdown: false,
            notify,
        }
    }

    pub fn is_shutdown(&self) -> bool {
        self.is_shutdown
    }

    pub async fn recv(&mut self) {
        if self.is_shutdown {
            return;
        }

        // the sender is only ever dropped, never used, so any result means shutdown
        let _ = self.notify.recv().await;
        self.is_shutdown = true;
    }
}
