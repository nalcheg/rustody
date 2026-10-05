use alloy::network::TransactionResponse;
use alloy::providers::{Provider, ProviderBuilder, WsConnect};
use alloy::rpc::types::BlockTransactionsKind;
use anyhow::{Context, Result};
use async_nats::jetstream::{self, stream::Config as StreamConfig};
use dotenvy::dotenv;
use futures::StreamExt;
use rustody_core::{EvmBlockPayload, EvmTx};
use std::env;
use tracing::{error, info};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    dotenv().ok(); // Ignore error if .env doesn't exist

    let wss_url = env::var("EVM_WSS_URL").context("EVM_WSS_URL must be set")?;
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;

    info!("Connecting to NATS at {}", nats_url);
    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    // Auto-provision stream
    let stream_name = "EVM_BLOCKS";
    let subject = "evm.blocks.*";
    
    match jetstream.create_stream(StreamConfig {
        name: stream_name.to_string(),
        subjects: vec![subject.to_string()],
        ..Default::default()
    }).await {
        Ok(_) => info!("Stream {} created or already exists", stream_name),
        Err(e) => info!("Stream creation note (may already exist): {}", e),
    }

    info!("Connecting to EVM WSS at {}", wss_url);
    let ws = WsConnect::new(&wss_url);
    let provider = ProviderBuilder::new().on_ws(ws).await?;

    info!("Subscribing to new blocks...");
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
        
        info!("New block header: {}", block_number);

        // Fetch full block with transactions
        match provider.get_block_by_hash(block_hash, BlockTransactionsKind::Full).await {
            Ok(Some(block)) => {
                let transactions = match block.transactions {
                    alloy::rpc::types::BlockTransactions::Full(txs) => {
                        txs.into_iter().map(|tx| EvmTx {
                            hash: tx.tx_hash().to_string(),
                            from: tx.from.to_string(),
                            to: tx.to.map(|addr| addr.to_string()),
                            value: tx.value.to_string(),
                        }).collect()
                    },
                    _ => vec![],
                };

                let payload = EvmBlockPayload {
                    block_number,
                    block_hash: block_hash.to_string(),
                    transactions,
                };

                let json_payload = serde_json::to_vec(&payload)?;
                let publish_subject = format!("evm.blocks.ethereum"); // Hardcoded network for now
                
                match jetstream.publish(publish_subject, json_payload.into()).await {
                    Ok(ack) => {
                        match ack.await {
                            Ok(_) => info!("Published block {} to NATS", block_number),
                            Err(e) => error!("Failed to receive ack from NATS for block {}: {}", block_number, e),
                        }
                    },
                    Err(e) => error!("Failed to publish block {} to NATS: {}", block_number, e),
                }
            }
            Ok(None) => error!("Block {} not found by hash", block_number),
            Err(e) => error!("Error fetching full block {}: {}", block_number, e),
        }
    }

    Ok(())
}
