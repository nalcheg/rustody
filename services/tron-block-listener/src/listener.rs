use anyhow::{Context, Result};
use async_nats::jetstream::{self, stream::Config as StreamConfig};
use rustody_chains::tron::TronGridClient;
use rustody_core::TronBlockPayload;
use rustody_telemetry::{inject_nats_context, shutdown_signal, BlockPipelineMetrics};
use std::env;
use std::time::Duration;
use tracing::{error, info, info_span, Instrument};

pub async fn run(chain_id: String, metrics: BlockPipelineMetrics) -> Result<()> {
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

    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    let mut last_block_number = loop {
        tokio::select! {
            _ = &mut shutdown => {
                info!("Shutdown signal received before initial block fetch");
                return Ok(());
            }
            res = tron_client.get_now_block() => match res {
                Ok(block) => break block.block_header.raw_data.number,
                Err(e) => {
                    error!(error = %e, "Failed to fetch initial TRON block number, retrying");
                    tokio::select! {
                        _ = &mut shutdown => return Ok(()),
                        _ = tokio::time::sleep(poll_interval) => {}
                    }
                }
            }
        }
    };

    info!(last_block_number, "Starting TRON block polling loop");

    let mut interval = tokio::time::interval(poll_interval);
    loop {
        tokio::select! {
            _ = &mut shutdown => {
                info!("Shutdown signal received, flushing telemetry");
                break;
            }
            _ = interval.tick() => {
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
                    let detected_span = info_span!(
                        "block.detected",
                        chain.id = %chain_id,
                        block.number = block_number,
                        block.source = "rpc_poll",
                    );

                    let published = publish_block(
                        &jetstream,
                        &chain_id,
                        &metrics,
                        &publish_subject,
                        block_number,
                    )
                    .instrument(detected_span)
                    .await;

                    if published {
                        last_block_number = block_number;
                    } else {
                        break;
                    }
                }
            }
        }
    }

    Ok(())
}

async fn publish_block(
    jetstream: &jetstream::Context,
    chain_id: &str,
    metrics: &BlockPipelineMetrics,
    publish_subject: &str,
    block_number: u64,
) -> bool {
    let payload = TronBlockPayload { block_number };
    let json_payload = match serde_json::to_vec(&payload) {
        Ok(bytes) => bytes,
        Err(e) => {
            metrics.record_block_detected(chain_id, "error");
            error!(
                event = "block_detect_failed",
                chain_id = %chain_id,
                block_number,
                subject = %publish_subject,
                error_msg = %e,
            );
            return false;
        }
    };

    let publish_span = info_span!(
        "nats.publish",
        messaging.destination.name = %publish_subject,
    );

    let publish_result = async {
        let mut headers = async_nats::HeaderMap::new();
        inject_nats_context(&mut headers);
        jetstream
            .publish_with_headers(
                publish_subject.to_string(),
                headers,
                json_payload.into(),
            )
            .await?
            .await
            .map_err(anyhow::Error::from)
    }
    .instrument(publish_span)
    .await;

    match publish_result {
        Ok(_) => {
            metrics.record_block_detected(chain_id, "ok");
            metrics.record_last_detected_height(chain_id, block_number);
            info!(
                event = "block_detected",
                chain_id = %chain_id,
                block_number,
                subject = %publish_subject,
            );
            true
        }
        Err(e) => {
            metrics.record_block_detected(chain_id, "error");
            error!(
                event = "block_detect_failed",
                chain_id = %chain_id,
                block_number,
                subject = %publish_subject,
                error_msg = %e,
            );
            false
        }
    }
}
