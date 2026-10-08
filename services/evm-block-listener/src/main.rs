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

    let wss_url = env::var("EVM_WS_SUBSCRIBER").context("EVM_WS_SUBSCRIBER must be set")?;
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;

    info!("Connecting to NATS");
    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = "EVM_BLOCKS";

    match jetstream
        .get_or_create_stream(StreamConfig {
            name: stream_name.to_string(),
            subjects: vec![
                "schedules.evm.blocks.*".to_string(),
                "evm.blocks.*".to_string(),
            ],
            max_age: std::time::Duration::from_secs(3600),
            allow_message_schedules: true,
            ..Default::default()
        })
        .await
    {
        Ok(_) => info!(stream = %stream_name, "Stream created or verified with max_age 1h"),
        Err(e) => {
            error!(stream = %stream_name, error = %e, "Failed to create or get stream");
            return Err(e.into());
        }
    }

    info!("Connecting to EVM WSS");
    let ws = WsConnect::new(&wss_url);
    let provider = ProviderBuilder::new().connect_ws(ws).await?;

    info!("Subscribing to new blocks");
    let sub = provider.subscribe_blocks().await?;
    let mut stream = sub.into_stream();

    while let Some(header) = stream.next().await {
        let block_number = header.number;
        let block_hash = header.hash;

        info!(block_number, block_hash = %block_hash, "New block header received");

        let payload = EvmBlockPayload {
            block_number,
            block_hash: block_hash.to_string(),
        };

        let json_payload = serde_json::to_vec(&payload)?;

        let deliver_at = std::time::SystemTime::now() + std::time::Duration::from_secs(5);
        let rfc3339_timestamp = chrono::DateTime::<chrono::Utc>::from(deliver_at).to_rfc3339();

        let mut headers = async_nats::HeaderMap::new();
        headers.insert(
            "Nats-Schedule",
            format!("@at {}", rfc3339_timestamp).as_str(),
        );
        headers.insert("Nats-Schedule-Target", "evm.blocks.ethereum");

        let publish_subject = format!("schedules.evm.blocks.{}", block_number);

        match jetstream
            .publish_with_headers(publish_subject.clone(), headers, json_payload.into())
            .await
        {
            Ok(ack) => match ack.await {
                Ok(_) => {
                    info!(block_number, block_hash = %block_hash, subject = %publish_subject, "Published block hash to NATS")
                }
                Err(e) => {
                    error!(block_number, block_hash = %block_hash, error = %e, "Failed to receive ack from NATS for block")
                }
            },
            Err(e) => {
                error!(block_number, block_hash = %block_hash, error = %e, "Failed to publish block to NATS")
            }
        }
    }

    Ok(())
}
