use anyhow::{Context, Result};
use async_nats::jetstream::{self, stream::Config as StreamConfig};
use rustody_core::UtxoBlockPayload;
use rustody_telemetry::{inject_nats_context, shutdown_signal, BlockPipelineMetrics};
use std::env;
use std::time::Duration;
use tracing::{error, info, info_span, warn, Instrument};
use zeromq::{Socket, SocketRecv, SubSocket};

pub async fn run(chain_id: String, metrics: BlockPipelineMetrics) -> Result<()> {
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

    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    'outer: loop {
        info!(url = %zmq_url, "Connecting to UTXO ZMQ subscriber");
        let mut subscriber = SubSocket::new();

        if let Err(e) = subscriber.connect(&zmq_url).await {
            error!(url = %zmq_url, error = %e, "Failed to connect to ZMQ socket, retrying in 3s");
            tokio::select! {
                _ = &mut shutdown => break 'outer,
                _ = tokio::time::sleep(Duration::from_secs(3)) => continue,
            }
        }

        if let Err(e) = subscriber.subscribe("hashblock").await {
            error!(error = %e, "Failed to subscribe to hashblock topic, retrying in 3s");
            tokio::select! {
                _ = &mut shutdown => break 'outer,
                _ = tokio::time::sleep(Duration::from_secs(3)) => continue,
            }
        }

        info!(topic = "hashblock", "Subscribed to ZMQ hashblock topic");

        loop {
            let msg = tokio::select! {
                _ = &mut shutdown => {
                    info!("Shutdown signal received, flushing telemetry");
                    break 'outer;
                }
                res = subscriber.recv() => match res {
                    Ok(msg) => msg,
                    Err(e) => {
                        error!(error = %e, "ZMQ recv error, reconnecting");
                        tokio::select! {
                            _ = &mut shutdown => break 'outer,
                            _ = tokio::time::sleep(Duration::from_secs(1)) => break,
                        }
                    }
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
            let detected_span = info_span!(
                "block.detected",
                chain.id = %chain_id,
                block.hash = %block_hash,
                block.source = "zmq",
            );

            publish_block(
                &jetstream,
                &chain_id,
                &metrics,
                &publish_subject,
                &block_hash,
            )
            .instrument(detected_span)
            .await;
        }
    }

    Ok(())
}

async fn publish_block(
    jetstream: &jetstream::Context,
    chain_id: &str,
    metrics: &BlockPipelineMetrics,
    publish_subject: &str,
    block_hash: &str,
) {
    let payload = UtxoBlockPayload {
        block_hash: block_hash.to_string(),
    };

    let json_payload = match serde_json::to_vec(&payload) {
        Ok(bytes) => bytes,
        Err(e) => {
            metrics.record_block_detected(chain_id, "error");
            error!(
                event = "block_detect_failed",
                chain_id = %chain_id,
                block_hash = %block_hash,
                subject = %publish_subject,
                error_msg = %e,
            );
            return;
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
            info!(
                event = "block_detected",
                chain_id = %chain_id,
                block_hash = %block_hash,
                subject = %publish_subject,
            );
        }
        Err(e) => {
            metrics.record_block_detected(chain_id, "error");
            error!(
                event = "block_detect_failed",
                chain_id = %chain_id,
                block_hash = %block_hash,
                subject = %publish_subject,
                error_msg = %e,
            );
        }
    }
}
