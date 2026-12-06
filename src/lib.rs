use anyhow::Result;
use std::sync::Arc;
use tokio::sync::{Barrier, Mutex, broadcast, mpsc, oneshot};

#[derive(Debug, Copy, Clone)]
pub enum GameMessage {
    Ready,
}

#[derive(Debug, Copy, Clone)]
pub enum GameResponse {
    Pong,
}

#[derive(Debug)]
pub enum PlayerRequest {
    Ping(oneshot::Sender<GameResponse>),
}

pub struct Game {
    broadcast: broadcast::Sender<GameMessage>,
    players: (
        Arc<Mutex<mpsc::Receiver<PlayerRequest>>>,
        mpsc::Sender<PlayerRequest>,
    ),
    barrier: Barrier,
}

impl Game {
    pub fn new() -> Arc<Self> {
        let (tx, rx) = mpsc::channel(16);

        Arc::new(Self {
            broadcast: broadcast::channel(16).0,
            players: (Arc::new(Mutex::new(rx)), tx),
            barrier: Barrier::new(3),
        })
    }

    pub async fn join(&self) -> PlayerHandle {
        let broadcast = Mutex::new(self.broadcast.subscribe());
        let sender = self.players.1.clone();
        self.barrier.wait().await;

        PlayerHandle { sender, broadcast }
    }

    pub async fn handle_messages(&self) -> Result<()> {
        self.barrier.wait().await;
        self.broadcast.send(GameMessage::Ready)?;

        while let Some(msg) = self.players.0.lock().await.recv().await {
            match msg {
                PlayerRequest::Ping(resp) => {
                    println!("Received ping from player!\nSending pong...");
                    resp.send(GameResponse::Pong).expect("Receiver closed!");
                }
            }
        }

        Ok(())
    }
}

pub struct PlayerHandle {
    sender: mpsc::Sender<PlayerRequest>,
    broadcast: Mutex<broadcast::Receiver<GameMessage>>,
}

impl PlayerHandle {
    pub async fn handle_game_messages(&self, id: u8) -> Result<()> {
        while let Ok(msg) = self.broadcast.lock().await.recv().await {
            match msg {
                GameMessage::Ready => {
                    println!("Thread #{id} sending \"Ping\" to game...");
                    self.ping(id).await.expect("Receiver closed!");
                }
            }
        }

        Ok(())
    }

    pub async fn ping(&self, id: u8) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.sender.send(PlayerRequest::Ping(tx)).await?;
        let resp = rx.await?;

        match resp {
            GameResponse::Pong => println!("Thread #{id} received \"Pong\" from game!"),
        }

        Ok(())
    }
}
