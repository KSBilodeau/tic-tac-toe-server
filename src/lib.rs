use anyhow::{Result, bail};
use arrayvec::ArrayVec;
use std::sync::Arc;
use tokio::sync::{Barrier, Mutex, broadcast, mpsc, oneshot};
use tokio::task::JoinSet;

type Player = Arc<Mutex<mpsc::Receiver<PlayerRequest>>>;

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
    players: Mutex<ArrayVec<Player, 2>>,
    barrier: Barrier,
}

impl Game {
    pub fn new() -> Self {
        Self {
            broadcast: broadcast::channel(16).0,
            players: Mutex::new(ArrayVec::new()),
            barrier: Barrier::new(3),
        }
    }

    pub async fn join(
        &self,
        channel: (mpsc::Sender<PlayerRequest>, mpsc::Receiver<PlayerRequest>),
    ) -> Result<PlayerHandle> {
        let (tx, rx) = channel;
        {
            let mut lock = self.players.lock().await;
            if lock.is_full() {
                bail!("Game is full!");
            } else {
                lock.push(Arc::new(Mutex::new(rx)));
            }
        }

        let broadcast = Mutex::new(self.broadcast.subscribe());
        self.barrier.wait().await;

        Ok(PlayerHandle {
            sender: tx,
            broadcast,
        })
    }

    pub async fn handle_messages(&self) -> Result<()> {
        self.barrier.wait().await;
        self.broadcast.send(GameMessage::Ready)?;

        let mut set = JoinSet::new();

        {
            for player in self.players.lock().await.iter() {
                let player = player.clone();
                set.spawn(async move {
                    while let Some(msg) = player.lock().await.recv().await {
                        match msg {
                            PlayerRequest::Ping(resp) => {
                                println!("Received ping from player!\nSending pong...");
                                resp.send(GameResponse::Pong)
                                    .map_err(|_| anyhow::anyhow!("Failed to send \"Pong\"!"))?;
                            }
                        }
                    }

                    Ok::<(), anyhow::Error>(())
                });
            }
        }

        set.join_all().await;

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
                    self.ping(id).await?;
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
