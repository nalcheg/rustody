use alloy::providers::{Provider, ProviderBuilder, WsConnect};
use anyhow::{Context, Result};
use async_nats::jetstream::{self, stream::Config as StreamConfig};
use dotenvy::dotenv;
use futures::StreamExt;
use rustody_core::EvmBlockPayload;
use std::env;
use tracing::{error, info};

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

    let wss_url = env::var("EVM_WSS_URL").context("EVM_WSS_URL must be set")?;
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;

    info!("Connecting to NATS");
    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = "EVM_BLOCKS";
    let subject = "evm.blocks.*";
    
    match jetstream.create_stream(StreamConfig {
        name: stream_name.to_string(),
        subjects: vec![subject.to_string()],
        ..Default::default()
    }).await {
        Ok(_) => info!(stream = %stream_name, "Stream created or verified"),
        Err(e) => info!(stream = %stream_name, error = %e, "Stream creation note (may already exist)"),
    }

    info!("Connecting to EVM WSS");
    let ws = WsConnect::new(&wss_url);
    let provider = ProviderBuilder::new().on_ws(ws).await?;

    info!("Subscribing to new blocks");
    let sub = provider.subscribe_blocks().await?;
    let mut stream = sub.into_stream();

    while let Some(header) = stream.next().await {
        let (block_number, block_hash) = match (header.header.number, header.header.hash) {
            (Some(number), Some(hash)) => (number, hash),
            _ => {
                tracing::warn!("Received block header with missing number or hash, skipping");
                continue;
            }
        };
        
        info!(block_number, block_hash = %block_hash, "New block header received");

        let payload = EvmBlockPayload {
            block_number,
            block_hash: block_hash.to_string(),
        };

        let json_payload = serde_json::to_vec(&payload)?;
        let publish_subject = "evm.blocks.ethereum";
        
        match jetstream.publish(publish_subject.to_string(), json_payload.into()).await {
            Ok(ack) => {
                match ack.await {
                    Ok(_) => info!(block_number, block_hash = %block_hash, subject = %publish_subject, "Published block hash to NATS"),
                    Err(e) => error!(block_number, block_hash = %block_hash, error = %e, "Failed to receive ack from NATS for block"),
                }
            },
            Err(e) => error!(block_number, block_hash = %block_hash, error = %e, "Failed to publish block to NATS"),
        }
    }

    Ok(())
}
