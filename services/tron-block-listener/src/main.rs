use anyhow::{Context, Result};
use async_nats::jetstream::{self, stream::Config as StreamConfig};
use dotenvy::dotenv;
use rustody_chains::tron::TronGridClient;
use rustody_core::TronBlockPayload;
use std::env;
use std::time::Duration;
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
        eprintln!("Usage: tron-block-listener <chain_id>");
        std::process::exit(1);
    });

    let env_prefix = chain_id.to_uppercase().replace('-', "_");
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;
    let poll_interval_ms: u64 = env::var("TRON_POLL_INTERVAL_MS")
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(2000);
    let poll_interval = Duration::from_millis(poll_interval_ms);

    let tron_client =
        TronGridClient::from_env(&chain_id).context("Failed to initialize TronGrid client")?;

    info!(chain_id = %chain_id, "Connecting to NATS JetStream");
    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = format!("TRON_BLOCKS_{env_prefix}");
    let publish_subject = format!("tron.blocks.{chain_id}");

    jetstream
        .get_or_create_stream(StreamConfig {
            name: stream_name.clone(),
            subjects: vec![publish_subject.clone()],
            max_age: Duration::from_secs(3600),
            ..Default::default()
        })
        .await
        .with_context(|| format!("Failed to get or create stream {stream_name}"))?;

    info!(
        stream = %stream_name,
        subject = %publish_subject,
        poll_interval_ms,
        "TRON block listener initialized"
    );

    let mut last_block_number = loop {
        match tron_client.get_now_block().await {
            Ok(block) => break block.block_header.raw_data.number,
            Err(e) => {
                error!(error = %e, "Failed to fetch initial TRON block number, retrying");
                tokio::time::sleep(poll_interval).await;
            }
        }
    };

    info!(last_block_number, "Starting TRON block polling loop");

    let mut interval = tokio::time::interval(poll_interval);
    loop {
        interval.tick().await;

        let latest_number = match tron_client.get_now_block().await {
            Ok(block) => block.block_header.raw_data.number,
            Err(e) => {
                error!(error = %e, "Failed to fetch latest TRON block");
                continue;
            }
        };

        if latest_number <= last_block_number {
            continue;
        }

        for block_number in (last_block_number + 1)..=latest_number {
            let payload = TronBlockPayload { block_number };
            let json_payload = match serde_json::to_vec(&payload) {
                Ok(bytes) => bytes,
                Err(e) => {
                    error!(block_number, error = %e, "Failed to serialize TRON block payload");
                    break;
                }
            };

            match jetstream
                .publish(publish_subject.clone(), json_payload.into())
                .await
            {
                Ok(ack) => match ack.await {
                    Ok(_) => {
                        last_block_number = block_number;
                        info!(
                            block_number,
                            subject = %publish_subject,
                            "Published TRON block number to NATS"
                        );
                    }
                    Err(e) => {
                        error!(block_number, error = %e, "Failed to receive NATS ack for TRON block");
                        break;
                    }
                },
                Err(e) => {
                    error!(block_number, error = %e, "Failed to publish TRON block to NATS");
                    break;
                }
            }
        }
    }
}
