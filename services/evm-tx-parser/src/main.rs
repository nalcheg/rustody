use anyhow::{Context, Result};
use async_nats::jetstream::{self, consumer::pull::Config as ConsumerConfig};
use dotenvy::dotenv;
use futures::StreamExt;
use rustody_core::EvmBlockPayload;
use rustody_db::{init_db_pool, is_address_tracked, run_migrations};
use std::env;
use tracing::{error, info};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt::init();
    dotenv().ok();

    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;
    let db_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;

    info!("Initializing DB pool...");
    let pool = init_db_pool(&db_url).await.context("Failed to init DB pool")?;

    info!("Running database migrations...");
    run_migrations(&pool).await.context("Failed to run DB migrations")?;

    info!("Connecting to NATS at {}", nats_url);
    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = "EVM_BLOCKS";
    let stream = jetstream.get_stream(stream_name).await.context("Failed to get stream")?;
    
    info!("Creating Pull Consumer...");
    let consumer = stream.create_consumer(ConsumerConfig {
        durable_name: Some("evm_tx_parser_worker".to_string()),
        filter_subject: "evm.blocks.*".to_string(),
        ..Default::default()
    }).await?;

    let mut messages = consumer.messages().await?;

    info!("Waiting for messages...");
    while let Some(msg_result) = messages.next().await {
        match msg_result {
            Ok(msg) => {
                match serde_json::from_slice::<EvmBlockPayload>(&msg.payload) {
                    Ok(payload) => {
                        info!("Processing block {}", payload.block_number);
                        
                        let mut all_ok = true;
                        for tx in payload.transactions {
                            let mut tracked = false;
                            
                            // Check "from" address
                            match is_address_tracked(&pool, &tx.from).await {
                                Ok(true) => {
                                    info!("Found incoming tx on tracked address! Hash: {}, From: {}", tx.hash, tx.from);
                                    tracked = true;
                                },
                                Ok(false) => {},
                                Err(e) => {
                                    error!("DB error checking address {}: {}", tx.from, e);
                                    all_ok = false;
                                }
                            }
                            
                            // Check "to" address
                            if let Some(to) = &tx.to {
                                match is_address_tracked(&pool, to).await {
                                    Ok(true) => {
                                        info!("Found incoming tx on tracked address! Hash: {}, To: {}", tx.hash, to);
                                        tracked = true;
                                    },
                                    Ok(false) => {},
                                    Err(e) => {
                                        error!("DB error checking address {}: {}", to, e);
                                        all_ok = false;
                                    }
                                }
                            }
                            
                            if tracked {
                                // Add additional logic for handling matched transaction
                            }
                        }
                        
                        if all_ok {
                            if let Err(e) = msg.ack().await {
                                error!("Failed to ack message: {}", e);
                            } else {
                                info!("Block {} processed and acked", payload.block_number);
                            }
                        } else {
                            error!("Failed to process all DB checks for block {}. Not acking.", payload.block_number);
                        }
                    },
                    Err(e) => {
                        error!("Failed to deserialize payload: {}. Acking invalid message to discard it.", e);
                        let _ = msg.ack().await; // Ack invalid messages so they don't block
                    }
                }
            },
            Err(e) => {
                error!("Error receiving message from consumer: {}", e);
            }
        }
    }

    Ok(())
}
