use anyhow::Result;
use std::time::Duration;
use tokio::sync::oneshot;
use tokio::task::JoinSet;
use tokio::time::timeout;
use websocket_server::*;

#[derive(Debug, Copy, Clone)]
enum GameMessage {
    Ready,
}

enum GameResponse {
    Pong,
}

enum PlayerRequest {
    Ping(oneshot::Sender<GameResponse>),
}

#[tokio::main]
async fn main() -> Result<()> {
    let mut set = JoinSet::new();

    {
        let (game, sender) = Game::<GameMessage, PlayerRequest>::new(2, 16);

        let g1 = game.clone();
        set.spawn(async move {
            g1.handle_player_messages(GameMessage::Ready, async |_broadcast, msg| match msg {
                PlayerRequest::Ping(sender) => {
                    println!("Game received 'Pong'!");
                    sender
                        .send(GameResponse::Pong)
                        .map_err(|_| anyhow::anyhow!("Send error!"))?;
                    println!("Sending 'Pong'...");
                    Ok(())
                }
            })
            .await?;

            Ok::<(), anyhow::Error>(())
        });

        for _ in 0..2 {
            let g2 = game.clone();
            let s1 = sender.clone();
            set.spawn(async move {
                let player_handle = g2.join(s1).await?;
                player_handle
                    .handle_game_messages(async |sender, msg| match msg {
                        GameMessage::Ready => {
                            let (tx, rx) = oneshot::channel();
                            println!("Thread sending 'Ping' to game...");
                            sender.send(PlayerRequest::Ping(tx))?;
                            let resp = rx.await?;

                            #[allow(unreachable_patterns)]
                            match resp {
                                GameResponse::Pong => println!("Received 'Pong' from game!"),
                                _ => unreachable!(),
                            }

                            Ok(())
                        }
                    })
                    .await?;

                Ok::<(), anyhow::Error>(())
            });
        }
    }

    timeout(Duration::from_secs(10), set.join_all()).await?;

    Ok(())
}
