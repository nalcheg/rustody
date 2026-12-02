use anyhow::{Context, Result};
use async_nats::jetstream::{self, stream::Config as StreamConfig};
use dotenvy::dotenv;
use rustody_core::UtxoBlockPayload;
use std::env;
use std::time::Duration;
use tracing::{error, info, warn};
use zeromq::{Socket, SocketRecv, SubSocket};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .json()
        .flatten_event(true)
        .with_current_span(false)
        .with_span_list(false)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    dotenv().ok();

    let chain_id = env::args().nth(1).unwrap_or_else(|| {
        eprintln!("Usage: hash-scout <chain_id>");
        std::process::exit(1);
    });

    let env_prefix = chain_id.to_uppercase().replace('-', "_");
    let zmq_env_key = format!("{}_ZMQ_URL", env_prefix);
    let zmq_url = env::var(&zmq_env_key).with_context(|| format!("{zmq_env_key} must be set"))?;
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;

    info!(chain_id = %chain_id, zmq_url = %zmq_url, "Connecting to NATS JetStream");
    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = format!("UTXO_BLOCKS_{}", env_prefix);
    let publish_subject = format!("utxo.blocks.{}", chain_id);

    match jetstream
        .get_or_create_stream(StreamConfig {
            name: stream_name.clone(),
            subjects: vec![publish_subject.clone()],
            max_age: Duration::from_secs(3600),
            ..Default::default()
        })
        .await
    {
        Ok(_) => info!(stream = %stream_name, subject = %publish_subject, "Stream initialized"),
        Err(e) => {
            error!(stream = %stream_name, error = %e, "Failed to get or create stream");
            return Err(e.into());
        }
    }

    loop {
        info!(url = %zmq_url, "Connecting to UTXO ZMQ subscriber");
        let mut subscriber = SubSocket::new();

        if let Err(e) = subscriber.connect(&zmq_url).await {
            error!(url = %zmq_url, error = %e, "Failed to connect to ZMQ socket, retrying in 3s");
            tokio::time::sleep(Duration::from_secs(3)).await;
            continue;
        }

        if let Err(e) = subscriber.subscribe("hashblock").await {
            error!(error = %e, "Failed to subscribe to hashblock topic, retrying in 3s");
            tokio::time::sleep(Duration::from_secs(3)).await;
            continue;
        }

        info!(topic = "hashblock", "Subscribed to ZMQ hashblock topic");

        loop {
            let msg = match subscriber.recv().await {
                Ok(msg) => msg,
                Err(e) => {
                    error!(error = %e, "ZMQ recv error, reconnecting");
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    break;
                }
            };

            let hash_bytes =
                if msg.len() >= 2 && msg.get(0).map(|b| b.as_ref()) == Some(b"hashblock") {
                    msg.get(1).map(|b| b.as_ref())
                } else if msg.len() == 1 {
                    msg.get(0).map(|b| b.as_ref())
                } else {
                    msg.get(1).map(|b| b.as_ref())
                };

            let raw_bytes = match hash_bytes {
                Some(b) if b.len() == 32 => b,
                Some(b) => {
                    warn!(len = b.len(), "Unexpected hash length received from ZMQ");
                    continue;
                }
                None => {
                    warn!("Empty ZMQ message frame received");
                    continue;
                }
            };

            let block_hash = hex::encode(raw_bytes);
            info!(block_hash = %block_hash, chain_id = %chain_id, "New block hash detected via ZMQ");

            let payload = UtxoBlockPayload {
                block_hash: block_hash.clone(),
            };

            let json_payload = match serde_json::to_vec(&payload) {
                Ok(bytes) => bytes,
                Err(e) => {
                    error!(error = %e, "Failed to serialize block payload");
                    continue;
                }
            };

            match jetstream
                .publish(publish_subject.clone(), json_payload.into())
                .await
            {
                Ok(ack) => match ack.await {
                    Ok(_) => {
                        info!(
                            block_hash = %block_hash,
                            subject = %publish_subject,
                            "Published block hash to NATS"
                        );
                    }
                    Err(e) => {
                        error!(
                            block_hash = %block_hash,
                            error = %e,
                            "Failed to receive ack from NATS"
                        );
                    }
                },
                Err(e) => {
                    error!(
                        block_hash = %block_hash,
                        error = %e,
                        "Failed to publish block to NATS"
                    );
                }
            }
        }
    }
}
