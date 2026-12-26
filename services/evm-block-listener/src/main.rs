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

    let chain_id = env::args().nth(1).unwrap_or_else(|| {
        eprintln!("Usage: evm-block-listener <chain_id>");
        std::process::exit(1);
    });

    let env_prefix = chain_id.to_uppercase().replace('-', "_");
    let ws_env_key = format!("{}_WS", env_prefix);
    let wss_url = env::var(&ws_env_key).with_context(|| format!("{ws_env_key} must be set"))?;
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;

    info!("Connecting to NATS");
    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = format!("EVM_BLOCKS_{}", env_prefix);

    let delivery_timeout = std::time::Duration::from_millis(
        env::var(format!("{}_DELIVERY_TIMEOUT", env_prefix))
            .ok()
            .and_then(|val| val.trim().parse::<u64>().ok())
            .unwrap_or(0),
    );

    match jetstream
        .get_or_create_stream(StreamConfig {
            name: stream_name.to_string(),
            subjects: vec![
                format!("schedules.evm.blocks.{}.*", chain_id),
                format!("evm.blocks.{}", chain_id),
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

        let deliver_at = std::time::SystemTime::now() + delivery_timeout;
        let deliver_at_str = chrono::DateTime::<chrono::Utc>::from(deliver_at).to_rfc3339();

        let mut headers = async_nats::HeaderMap::new();
        headers.insert("Nats-Schedule", format!("@at {}", deliver_at_str).as_str());
        headers.insert(
            "Nats-Schedule-Target",
            format!("evm.blocks.{}", chain_id).as_str(),
        );

        let publish_subject = format!("schedules.evm.blocks.{}.{}", chain_id, block_number);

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
