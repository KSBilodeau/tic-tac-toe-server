use anyhow::Result;
use std::sync::Arc;
use tokio::sync::{Barrier, Mutex, OwnedSemaphorePermit, Semaphore, broadcast, mpsc, oneshot};

#[derive(Debug, Copy, Clone)]
pub enum GameMessage {
    Ready,
    Disconnect,
}

#[derive(Debug, Copy, Clone)]
pub enum GameResponse {
    Pong,
}

#[derive(Debug)]
pub enum PlayerRequest {
    Ping(oneshot::Sender<GameResponse>),
    Disconnected,
}

pub struct Game {
    broadcast: broadcast::Sender<GameMessage>,
    players: (
        Arc<Mutex<mpsc::UnboundedReceiver<PlayerRequest>>>,
        mpsc::UnboundedSender<PlayerRequest>,
    ),
    player_limit: Arc<Semaphore>,
    barrier: Barrier,
}

impl Game {
    pub fn new() -> Arc<Self> {
        let (tx, rx) = mpsc::unbounded_channel();

        Arc::new(Self {
            broadcast: broadcast::channel(16).0,
            players: (Arc::new(Mutex::new(rx)), tx),
            player_limit: Arc::new(Semaphore::new(2)),
            barrier: Barrier::new(3),
        })
    }

    pub async fn join(&self) -> Result<PlayerHandle> {
        let _permit = self.player_limit.clone().try_acquire_owned()?;
        let broadcast = Mutex::new(self.broadcast.subscribe());
        let sender = self.players.1.clone();
        self.barrier.wait().await;

        Ok(PlayerHandle {
            _permit,
            sender,
            broadcast,
        })
    }

    pub async fn handle_messages(&self) -> Result<()> {
        self.barrier.wait().await;
        self.broadcast.send(GameMessage::Ready)?;

        let mut disconnected_player_count = 0;
        let mut have_issued_disconnect = false;
        while let Some(msg) = self.players.0.lock().await.recv().await {
            match msg {
                PlayerRequest::Ping(resp) => {
                    println!("Received ping from player!\nSending pong...");
                    resp.send(GameResponse::Pong)
                        .map_err(|_| anyhow::anyhow!("Receiver closed!"))?;
                }
                PlayerRequest::Disconnected => {
                    disconnected_player_count += 1;
                    if disconnected_player_count == 2 {
                        break;
                    }
                }
            }

            if self.player_limit.available_permits() != 0 && !have_issued_disconnect {
                self.broadcast.send(GameMessage::Disconnect)?;
                have_issued_disconnect = true;
            }
        }

        Ok(())
    }
}

pub struct PlayerHandle {
    _permit: OwnedSemaphorePermit,
    sender: mpsc::UnboundedSender<PlayerRequest>,
    broadcast: Mutex<broadcast::Receiver<GameMessage>>,
}

impl PlayerHandle {
    pub async fn handle_game_messages(&self, id: u8) -> Result<()> {
        while let Ok(msg) = self.broadcast.lock().await.recv().await {
            match msg {
                GameMessage::Ready => {
                    println!("Thread #{id} sending \"Ping\" to game...");
                    self.ping(id).await?;
                }
                GameMessage::Disconnect => break,
            }
        }

        Ok(())
    }

    pub async fn ping(&self, id: u8) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.sender.send(PlayerRequest::Ping(tx))?;
        let resp = rx.await?;

        match resp {
            GameResponse::Pong => println!("Thread #{id} received \"Pong\" from game!"),
        }

        Ok(())
    }
}

impl Drop for PlayerHandle {
    fn drop(&mut self) {
        let _ = self.sender.send(PlayerRequest::Disconnected);
    }
}
