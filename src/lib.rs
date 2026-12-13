use anyhow::{bail, Result};
use std::sync::Arc;
use tokio::sync::{Barrier, Mutex, OwnedSemaphorePermit, Semaphore, broadcast, mpsc};

pub struct Game<GMsg: Clone, PMsg> {
    broadcast: broadcast::Sender<GMsg>,
    players: (
        Mutex<mpsc::UnboundedReceiver<PMsg>>,
        Mutex<Option<mpsc::UnboundedSender<PMsg>>>,
    ),
    player_limit: Arc<Semaphore>,
    barrier: Barrier,
}

impl<GMsg: Clone, PMsg> Game<GMsg, PMsg> {
    pub fn new(required_players: usize, broadcast_buf_cap: usize) -> Arc<Self> {
        let (tx, rx) = mpsc::unbounded_channel();
        Arc::new(Self {
            broadcast: broadcast::channel(broadcast_buf_cap).0,
            players: (Mutex::new(rx), Mutex::new(Some(tx))),
            player_limit: Arc::new(Semaphore::new(required_players)),
            barrier: Barrier::new(required_players + 1),
        })
    }

    pub async fn join(&self) -> Result<PlayerHandle<GMsg, PMsg>> {
        let _permit = self.player_limit.clone().try_acquire_owned()?;
        let broadcast = Mutex::new(self.broadcast.subscribe());
        let Some(sender) = self.players.1.lock().await.clone() else {
            bail!("Game is full!");
        };
        self.barrier.wait().await;

        Ok(PlayerHandle {
            _permit,
            sender,
            broadcast,
        })
    }

    pub async fn handle_player_messages(
        &self,
        ready_message: GMsg,
        on_message: impl AsyncFn(&broadcast::Sender<GMsg>, PMsg) -> Result<bool>,
    ) -> Result<()> {
        self.barrier.wait().await;
        self.players.1.lock().await.take();
        self.broadcast
            .send(ready_message)
            .map_err(|e| anyhow::anyhow!("Send error: {e}"))?;

        while let Some(msg) = self.players.0.lock().await.recv().await {
            if !on_message(&self.broadcast, msg).await? {
                break;
            }
        }

        Ok(())
    }
}

pub struct PlayerHandle<GMsg: Clone, PMsg> {
    _permit: OwnedSemaphorePermit,
    sender: mpsc::UnboundedSender<PMsg>,
    broadcast: Mutex<broadcast::Receiver<GMsg>>,
}

impl<GMsg: Clone, PMsg> PlayerHandle<GMsg, PMsg> {
    pub async fn handle_game_messages(
        &self,
        on_message: impl AsyncFn(&mpsc::UnboundedSender<PMsg>, GMsg) -> Result<bool>,
    ) -> Result<()> {
        loop {
            let msg = self.broadcast.lock().await.recv().await?;
            if !on_message(&self.sender, msg).await? {
                break;
            }
        }

        Ok(())
    }
}
