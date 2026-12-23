use alloy::consensus::Transaction as _;
use alloy::network::TransactionResponse;
use alloy::primitives::B256;
use alloy::providers::{Provider, ProviderBuilder};
use alloy::rpc::types::Filter;
use alloy::sol;
use alloy::sol_types::SolEvent;
use anyhow::{Context, Result};
use async_nats::jetstream::{self, consumer::pull::Config as ConsumerConfig};
use bigdecimal::BigDecimal;
use dotenvy::dotenv;
use futures::StreamExt;
use rustody_core::{EvmBlockPayload, EvmTokenTransfer, EvmTx};
use rustody_db::{
    get_tracked_addresses_map_by_network, init_db_pool, insert_ingress_transaction, run_fixtures,
    run_migrations, IngressTransaction,
};
use std::env;
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{error, info, warn};
use uuid::Uuid;

mod assets;
use assets::{start_asset_listener, AssetMap};

sol! {
    event Transfer(address indexed from, address indexed to, uint256 value);
}

const ADDRESS_CACHE_TTL: Duration = Duration::from_secs(5);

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
        eprintln!("Usage: evm-tx-parser <chain_id>");
        std::process::exit(1);
    });

    let env_prefix = chain_id.to_uppercase().replace('-', "_");
    let rpc_env_key = format!("{}_RPC", env_prefix);
    let rpc_url = env::var(&rpc_env_key).with_context(|| format!("{rpc_env_key} must be set"))?;
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;
    let db_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;

    let pool = init_db_pool(&db_url)
        .await
        .context("Failed to init DB pool")?;
    info!("Database pool initialized");

    info!("Running database migrations");
    run_migrations(&pool)
        .await
        .context("Failed to run DB migrations")?;

    if env::var("RUN_FIXTURES").unwrap_or_default() == "true" {
        info!("Running database fixtures");
        run_fixtures(&pool)
            .await
            .context("Failed to run DB fixtures")?;
    }

    let tracked_assets: AssetMap = Arc::new(dashmap::DashMap::new());
    start_asset_listener(pool.clone(), chain_id.clone(), tracked_assets.clone()).await?;

    info!(url = %rpc_url, "Connecting to EVM RPC");
    let provider = ProviderBuilder::new().connect(&rpc_url).await?;

    info!("Connecting to NATS");
    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = format!("EVM_BLOCKS_{}", env_prefix);
    let filter_subject = format!("evm.blocks.{}", chain_id);
    let stream = jetstream
        .get_or_create_stream(async_nats::jetstream::stream::Config {
            name: stream_name.to_string(),
            subjects: vec![
                format!("schedules.evm.blocks.{}.*", chain_id),
                filter_subject.clone(),
            ],
            max_age: std::time::Duration::from_secs(3600),
            allow_message_schedules: true,
            ..Default::default()
        })
        .await
        .context("Failed to get or create stream")?;

    let durable_name = format!("evm_tx_parser_worker_{}", env_prefix);
    info!(stream = %stream_name, durable = %durable_name, filter_subject, "Creating Pull Consumer");
    let consumer = stream
        .get_or_create_consumer(
            &durable_name,
            ConsumerConfig {
                durable_name: Some(durable_name.clone()),
                filter_subject: filter_subject.to_string(),
                ..Default::default()
            },
        )
        .await?;

    let native_asset_id: String = sqlx::query_scalar(
        "SELECT id FROM assets WHERE chain_id = $1 AND contract_address IS NULL AND deleted_at IS NULL",
    )
    .bind(&chain_id)
    .fetch_one(&pool)
    .await
    .with_context(|| format!("Failed to find native asset for chain_id '{chain_id}'"))?;
    info!(chain_id = %chain_id, native_asset_id = %native_asset_id, "Resolved native asset");

    let mut tracked_addresses = get_tracked_addresses_map_by_network(&pool, "evm").await?;
    let mut last_address_refresh = Instant::now();
    info!(
        count = tracked_addresses.len(),
        network_id = "evm",
        "Loaded tracked addresses for EVM"
    );

    let mut messages = consumer.messages().await?;

    info!("Waiting for block messages from NATS");
    while let Some(msg_result) = messages.next().await {
        match msg_result {
            Ok(msg) => match serde_json::from_slice::<EvmBlockPayload>(&msg.payload) {
                Ok(payload) => {
                    let block_number = payload.block_number;
                    let block_hash_str = payload.block_hash;
                    info!(block_number, block_hash = %block_hash_str, "Received block notification from NATS");

                    let block_hash = match B256::from_str(&block_hash_str) {
                        Ok(hash) => hash,
                        Err(e) => {
                            error!(block_number, block_hash = %block_hash_str, error = %e, "Invalid block hash format, discarding message");
                            let _ = msg.ack().await;
                            continue;
                        }
                    };

                    if last_address_refresh.elapsed() >= ADDRESS_CACHE_TTL {
                        match get_tracked_addresses_map_by_network(&pool, "evm").await {
                            Ok(updated) => {
                                tracked_addresses = updated;
                                last_address_refresh = Instant::now();
                            }
                            Err(e) => {
                                error!(error = %e, "Failed to refresh tracked addresses from DB");
                            }
                        }
                    }

                    let block = match provider.get_block_by_hash(block_hash).full().await {
                        Ok(Some(block)) => block,
                        Ok(None) => {
                            warn!(block_number, block_hash = %block_hash_str, "Block not found by hash");
                            continue;
                        }
                        Err(e) => {
                            error!(block_number, block_hash = %block_hash_str, error = %e, "Failed to fetch block from RPC");
                            continue;
                        }
                    };

                    let transactions: Vec<EvmTx> = match block.transactions {
                        alloy::rpc::types::BlockTransactions::Full(txs) => txs
                            .into_iter()
                            .map(|tx| EvmTx {
                                hash: tx.tx_hash().to_string(),
                                from: tx.from().to_string(),
                                to: tx.to().map(|addr| addr.to_string()),
                                value: tx.value().to_string(),
                            })
                            .collect(),
                        _ => vec![],
                    };

                    let mut token_transfers = vec![];

                    let asset_addresses: Vec<alloy::primitives::Address> = tracked_assets
                        .iter()
                        .filter_map(|kv| alloy::primitives::Address::from_str(kv.key()).ok())
                        .collect();

                    let mut filter = Filter::new()
                        .at_block_hash(block_hash)
                        .event_signature(Transfer::SIGNATURE_HASH);

                    if !asset_addresses.is_empty() {
                        filter = filter.address(asset_addresses);
                    }

                    match provider.get_logs(&filter).await {
                        Ok(logs) => {
                            for log in logs {
                                if let Ok(decoded) = log.log_decode::<Transfer>() {
                                    let tx_hash = log
                                        .transaction_hash
                                        .map(|h| h.to_string())
                                        .unwrap_or_default();
                                    token_transfers.push(EvmTokenTransfer {
                                        hash: tx_hash,
                                        log_index: log.log_index.unwrap_or(0),
                                        token_address: log.address().to_string(),
                                        from: decoded.inner.from.to_string(),
                                        to: decoded.inner.to.to_string(),
                                        value: decoded.inner.value.to_string(),
                                    });
                                }
                            }
                        }
                        Err(e) => {
                            error!(block_number, error = %e, "Failed to get logs for block");
                        }
                    }

                    let tx_count = transactions.len();
                    let token_transfer_count = token_transfers.len();
                    info!(
                        block_number,
                        tx_count,
                        token_transfer_count,
                        "Scanning block transactions and token transfers"
                    );

                    for tx in transactions {
                        let from_lower = tx.from.to_lowercase();
                        if tracked_addresses.contains_key(&from_lower) {
                            info!(
                                block_number,
                                tx_hash = %tx.hash,
                                from = %tx.from,
                                value = %tx.value,
                                direction = "from",
                                "Found outgoing tx from tracked address"
                            );
                        }

                        if let Some(to) = &tx.to {
                            let to_lower = to.to_lowercase();
                            if let Some(&address_id) = tracked_addresses.get(&to_lower) {
                                info!(
                                    block_number,
                                    tx_hash = %tx.hash,
                                    to = %to,
                                    value = %tx.value,
                                    direction = "to",
                                    "Found incoming tx on tracked address"
                                );

                                match BigDecimal::from_str(&tx.value) {
                                    Ok(amount) => {
                                        let ingress_tx = IngressTransaction {
                                            id: Uuid::new_v4(),
                                            chain_id: chain_id.clone(),
                                            address_id,
                                            tx_hash: tx.hash.clone(),
                                            output_index: 0,
                                            amount,
                                            asset_id: native_asset_id.clone(),
                                            block_number: Some(block_number as i64),
                                            status: "PENDING".to_string(),
                                            created_at: chrono::Utc::now().naive_utc(),
                                        };

                                        if let Err(e) =
                                            insert_ingress_transaction(&pool, ingress_tx).await
                                        {
                                            error!(tx_hash = %tx.hash, error = %e, "Failed to insert ingress transaction");
                                        } else {
                                            info!(tx_hash = %tx.hash, "Persisted incoming tx to ingress_transactions");
                                        }
                                    }
                                    Err(e) => {
                                        error!(tx_hash = %tx.hash, value = %tx.value, error = %e, "Failed to parse tx value as BigDecimal");
                                    }
                                }
                            }
                        }
                    }

                    for transfer in token_transfers {
                        let token_lower = transfer.token_address.to_lowercase();
                        let asset_meta = match tracked_assets.get(&token_lower) {
                            Some(meta) => meta.clone(),
                            None => continue,
                        };

                        let from_lower = transfer.from.to_lowercase();
                        if tracked_addresses.contains_key(&from_lower) {
                            info!(
                                block_number,
                                tx_hash = %transfer.hash,
                                token = %transfer.token_address,
                                asset_id = %asset_meta.id,
                                symbol = %asset_meta.symbol,
                                from = %transfer.from,
                                value = %transfer.value,
                                direction = "from",
                                "Found outgoing ERC20 transfer from tracked address"
                            );
                        }

                        let to_lower = transfer.to.to_lowercase();
                        if let Some(&address_id) = tracked_addresses.get(&to_lower) {
                            info!(
                                block_number,
                                tx_hash = %transfer.hash,
                                token = %transfer.token_address,
                                asset_id = %asset_meta.id,
                                symbol = %asset_meta.symbol,
                                to = %transfer.to,
                                value = %transfer.value,
                                direction = "to",
                                "Found incoming ERC20 transfer on tracked address"
                            );

                            match BigDecimal::from_str(&transfer.value) {
                                Ok(amount) => {
                                    let ingress_tx = IngressTransaction {
                                        id: Uuid::new_v4(),
                                        chain_id: chain_id.clone(),
                                        address_id,
                                        tx_hash: transfer.hash.clone(),
                                        output_index: transfer.log_index as i32,
                                        amount,
                                        asset_id: asset_meta.id.clone(),
                                        block_number: Some(block_number as i64),
                                        status: "PENDING".to_string(),
                                        created_at: chrono::Utc::now().naive_utc(),
                                    };

                                    if let Err(e) =
                                        insert_ingress_transaction(&pool, ingress_tx).await
                                    {
                                        error!(tx_hash = %transfer.hash, error = %e, "Failed to insert ingress ERC20 transaction");
                                    } else {
                                        info!(tx_hash = %transfer.hash, "Persisted incoming ERC20 transfer to ingress_transactions");
                                    }
                                }
                                Err(e) => {
                                    error!(tx_hash = %transfer.hash, value = %transfer.value, error = %e, "Failed to parse transfer value as BigDecimal");
                                }
                            }
                        }
                    }

                    if let Err(e) = msg.ack().await {
                        error!(block_number, error = %e, "Failed to ack message");
                    } else {
                        info!(block_number, tx_count, "Block processed and acked");
                    }
                }
                Err(e) => {
                    error!(error = %e, "Failed to deserialize payload, acking invalid message to discard");
                    let _ = msg.ack().await;
                }
            },
            Err(e) => {
                error!(error = %e, "Error receiving message from consumer");
            }
        }
    }

    Ok(())
}
