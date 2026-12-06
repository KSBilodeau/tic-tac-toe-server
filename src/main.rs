use anyhow::Result;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::channel;
use tokio::task::JoinSet;
use tokio::time::timeout;
use websocket_server::*;

#[tokio::main]
async fn main() -> Result<()> {
    let mut set = JoinSet::new();
    let game = Arc::new(Game::new());

    let g1 = game.clone();
    set.spawn(async move {
        g1.handle_messages().await?;

        Ok::<(), anyhow::Error>(())
    });

    let g2 = game.clone();
    set.spawn(async move {
        let player_handle = g2.join(channel(16)).await.expect("Player join failed!");
        player_handle.handle_game_messages(1).await?;

        Ok::<(), anyhow::Error>(())
    });

    let g3 = game.clone();
    set.spawn(async move {
        let player_handle = g3.join(channel(16)).await.expect("Player join failed!");
        player_handle.handle_game_messages(2).await?;

        Ok::<(), anyhow::Error>(())
    });

    timeout(Duration::from_secs(10), set.join_all()).await?;

    Ok(())
}
