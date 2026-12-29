use alloy::providers::{Provider, ProviderBuilder, WsConnect};
use anyhow::{Context, Result};
use async_nats::jetstream::{self, stream::Config as StreamConfig};
use dotenvy::dotenv;
use futures::StreamExt;
use rustody_core::EvmBlockPayload;
use rustody_telemetry::{
    global, init_telemetry, inject_nats_context, BlockPipelineMetrics, TelemetryConfig,
};
use std::env;
use tracing::{error, info, info_span, Instrument};

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    let chain_id = env::args().nth(1).unwrap_or_else(|| {
        eprintln!("Usage: evm-block-listener <chain_id>");
        std::process::exit(1);
    });

    let telemetry = init_telemetry(TelemetryConfig {
        service_name: "evm-block-listener".to_string(),
        chain_id: chain_id.clone(),
    })?;

    let metrics = BlockPipelineMetrics::new(&global::meter("evm-block-listener"));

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

    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            _ = &mut shutdown => {
                info!("Shutdown signal received, flushing telemetry");
                break;
            }
            maybe_header = stream.next() => {
                let Some(header) = maybe_header else {
                    break;
                };

                let block_number = header.number;
                let block_hash = header.hash;
                let block_hash_str = block_hash.to_string();

                let detected_span = info_span!(
                    "block.detected",
                    chain.id = %chain_id,
                    block.number = block_number,
                    block.hash = %block_hash_str,
                    block.source = "ws",
                );

                let jetstream = jetstream.clone();
                let chain_id = chain_id.clone();
                let metrics = metrics.clone();

                async move {
                    metrics.record_block_detected(&chain_id);

                    let payload = EvmBlockPayload {
                        block_number,
                        block_hash: block_hash_str.clone(),
                    };

                    let json_payload = match serde_json::to_vec(&payload) {
                        Ok(bytes) => bytes,
                        Err(e) => {
                            error!(
                                event = "block_detect_failed",
                                chain_id = %chain_id,
                                block_number,
                                block_hash = %block_hash_str,
                                error_msg = %e,
                            );
                            return;
                        }
                    };

                    let deliver_at = std::time::SystemTime::now() + delivery_timeout;
                    let deliver_at_str =
                        chrono::DateTime::<chrono::Utc>::from(deliver_at).to_rfc3339();
                    let publish_subject =
                        format!("schedules.evm.blocks.{}.{}", chain_id, block_number);

                    let publish_span = info_span!(
                        "nats.publish",
                        messaging.destination.name = %publish_subject,
                    );

                    let publish_result = async {
                        let mut headers = async_nats::HeaderMap::new();
                        headers.insert("Nats-Schedule", format!("@at {}", deliver_at_str).as_str());
                        headers.insert(
                            "Nats-Schedule-Target",
                            format!("evm.blocks.{}", chain_id).as_str(),
                        );
                        inject_nats_context(&mut headers);

                        jetstream
                            .publish_with_headers(
                                publish_subject.clone(),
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
                        Ok(_) => info!(
                            event = "block_detected",
                            chain_id = %chain_id,
                            block_number,
                            block_hash = %block_hash_str,
                            subject = %publish_subject,
                        ),
                        Err(e) => error!(
                            event = "block_detect_failed",
                            chain_id = %chain_id,
                            block_number,
                            block_hash = %block_hash_str,
                            subject = %publish_subject,
                            error_msg = %e,
                        ),
                    }
                }
                .instrument(detected_span)
                .await;
            }
        }
    }

    telemetry.shutdown();
    Ok(())
}
