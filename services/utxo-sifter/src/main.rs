use anyhow::{Context, Result};
use async_nats::jetstream::{self, consumer::pull::Config as ConsumerConfig, message::AckKind};
use bigdecimal::BigDecimal;
use dotenvy::dotenv;
use futures::StreamExt;
use rust_decimal::Decimal;
use rustody_core::UtxoBlockPayload;
use rustody_db::{
    confirm_utxo, get_egress_change_vouts, get_pending_utxos_for_finalization, init_db_pool,
    insert_ingress_transaction, insert_utxo, mark_utxo_dropped, mark_utxo_spent, run_fixtures,
    run_migrations, spawn_balance_worker, BalanceUpdate, IngressTransaction, Utxo,
};
use sqlx::PgPool;
use std::env;
use std::str::FromStr;
use std::time::Duration;
use tokio::sync::mpsc;
use tracing::{error, info, warn};
use uuid::Uuid;

mod cache;
use cache::{is_bech32_address, start_address_cache, AddressCache};

mod rpc;
use rpc::{ParsedBlock, RawTxLookup, UtxoRpcClient};

const COINBASE_MATURITY_CONFIRMATIONS: u64 = 100;

fn read_u64_env(primary: &str, fallback: &str, default: u64) -> Result<u64> {
    if let Ok(val) = env::var(primary) {
        return val
            .trim()
            .parse::<u64>()
            .with_context(|| format!("Invalid u64 value for {primary}: {val}"));
    }
    if let Ok(val) = env::var(fallback) {
        return val
            .trim()
            .parse::<u64>()
            .with_context(|| format!("Invalid u64 value for {fallback}: {val}"));
    }
    Ok(default)
}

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
        eprintln!("Usage: utxo-sifter <chain_id>");
        std::process::exit(1);
    });

    let env_prefix = chain_id.to_uppercase().replace('-', "_");
    let rpc_env_key = format!("{}_RPC_URL", env_prefix);
    let rpc_url = env::var(&rpc_env_key).with_context(|| format!("{rpc_env_key} must be set"))?;
    let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;
    let db_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;

    let min_confirmations = read_u64_env(
        &format!("{env_prefix}_MIN_CONFIRMATIONS"),
        "UTXO_MIN_CONFIRMATIONS",
        6,
    )?;
    let reorg_drop_blocks = read_u64_env(
        &format!("{env_prefix}_REORG_DROP_BLOCKS"),
        "UTXO_REORG_DROP_BLOCKS",
        (min_confirmations * 2).max(12),
    )?;

    info!(
        chain_id = %chain_id,
        min_confirmations,
        reorg_drop_blocks,
        "Loaded UTXO confirmation configuration"
    );

    info!("Initializing database pool");
    let pool = init_db_pool(&db_url)
        .await
        .context("Failed to init DB pool")?;

    let balance_tx = spawn_balance_worker(pool.clone(), 256);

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

    let network_id: String = sqlx::query_scalar("SELECT network_id FROM chains WHERE id = $1")
        .bind(&chain_id)
        .fetch_optional(&pool)
        .await?
        .unwrap_or_else(|| chain_id.clone());

    let native_asset_row: Option<(String, i32)> = sqlx::query_as(
        r#"
        SELECT id, decimals FROM assets 
        WHERE chain_id = $1 AND contract_address IS NULL AND deleted_at IS NULL
        LIMIT 1
        "#,
    )
    .bind(&chain_id)
    .fetch_optional(&pool)
    .await?;

    let (native_asset_id, decimals) = native_asset_row.unwrap_or_else(|| (chain_id.clone(), 8));

    info!(
        chain_id = %chain_id,
        network_id = %network_id,
        native_asset_id = %native_asset_id,
        decimals,
        "Network and native asset resolved"
    );

    let address_cache = start_address_cache(pool.clone(), network_id.clone())
        .await
        .context("Failed to start in-memory address cache")?;

    info!(url = %rpc_url, "Initializing UTXO RPC client");
    let rpc_client =
        UtxoRpcClient::new(&rpc_url, &chain_id).context("Failed to initialize RPC client")?;

    info!("Connecting to NATS JetStream");
    let nats_client = async_nats::connect(&nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = format!("UTXO_BLOCKS_{}", env_prefix);
    let filter_subject = format!("utxo.blocks.{}", chain_id);

    let stream = jetstream
        .get_or_create_stream(async_nats::jetstream::stream::Config {
            name: stream_name.clone(),
            subjects: vec![filter_subject.clone()],
            max_age: Duration::from_secs(3600),
            ..Default::default()
        })
        .await
        .context("Failed to get or create UTXO blocks stream")?;

    let durable_name = format!("utxo_sifter_worker_{}", env_prefix);
    info!(
        stream = %stream_name,
        durable = %durable_name,
        subject = %filter_subject,
        "Setting up NATS pull consumer"
    );

    let consumer = stream
        .get_or_create_consumer(
            &durable_name,
            ConsumerConfig {
                durable_name: Some(durable_name.clone()),
                filter_subject: filter_subject.clone(),
                ..Default::default()
            },
        )
        .await?;

    let mut messages = consumer.messages().await?;
    info!("Waiting for UTXO block events from NATS");

    while let Some(msg_result) = messages.next().await {
        match msg_result {
            Ok(msg) => {
                let payload: UtxoBlockPayload = match serde_json::from_slice(&msg.payload) {
                    Ok(p) => p,
                    Err(e) => {
                        error!(error = %e, "Invalid block payload, discarding");
                        let _ = msg.ack().await;
                        continue;
                    }
                };

                let block_hash = payload.block_hash;
                info!(block_hash = %block_hash, chain_id = %chain_id, "Processing block");

                let parsed_block = match rpc_client.fetch_block(&block_hash).await {
                    Ok(b) => b,
                    Err(e) => {
                        error!(block_hash = %block_hash, error = %e, "RPC block fetch failed, nacking message");
                        let _ = msg.ack_with(AckKind::Nak(None)).await;
                        continue;
                    }
                };

                if let Err(e) = process_block(
                    &pool,
                    &chain_id,
                    &native_asset_id,
                    decimals as u32,
                    &address_cache,
                    parsed_block,
                )
                .await
                {
                    error!(block_hash = %block_hash, error = %e, "Database processing failed, nacking message");
                    let _ = msg.ack_with(AckKind::Nak(None)).await;
                    continue;
                }

                finalize_pending_utxos(
                    &pool,
                    &rpc_client,
                    &balance_tx,
                    &chain_id,
                    &native_asset_id,
                    min_confirmations,
                    reorg_drop_blocks,
                )
                .await;

                if let Err(e) = msg.ack().await {
                    error!(block_hash = %block_hash, error = %e, "Failed to ack message");
                } else {
                    info!(block_hash = %block_hash, "Block successfully processed and acked");
                }
            }
            Err(e) => {
                error!(error = %e, "Error receiving message from NATS pull consumer");
            }
        }
    }

    Ok(())
}

async fn process_block(
    pool: &PgPool,
    chain_id: &str,
    native_asset_id: &str,
    decimals: u32,
    address_cache: &AddressCache,
    block: ParsedBlock,
) -> Result<()> {
    let tx_count = block.transactions.len();
    let block_height = block.height;
    let block_hash = block.hash;

    info!(
        block_hash = %block_hash,
        block_height,
        tx_count,
        "Scanning transactions for tracked address outputs"
    );

    let multiplier = Decimal::from(10u64.pow(decimals));
    let mut db_tx = pool.begin().await?;

    let tx_hashes: Vec<String> = block.transactions.iter().map(|t| t.txid.clone()).collect();
    let egress_change_vouts = get_egress_change_vouts(&mut *db_tx, chain_id, &tx_hashes)
        .await
        .context("Failed to query egress change_vout mapping for block")?;

    for tx in block.transactions {
        let now = chrono::Utc::now().naive_utc();
        let egress_change_vout = egress_change_vouts.get(&tx.txid).copied().flatten();

        for vout in tx.vout {
            if vout.value <= Decimal::ZERO {
                continue;
            }

            let matched_id = vout.addresses.iter().find_map(|addr| {
                address_cache
                    .get(addr)
                    .map(|entry| *entry.value())
                    .or_else(|| {
                        if is_bech32_address(addr) {
                            address_cache
                                .get(&addr.to_lowercase())
                                .map(|entry| *entry.value())
                        } else {
                            None
                        }
                    })
            });

            if let Some(address_id) = matched_id {
                let base_units = (vout.value * multiplier).trunc();
                let amount_dec = BigDecimal::from_str(&base_units.to_string())?;
                let vout_idx = vout.n as i32;
                let is_change = egress_change_vout == Some(vout_idx);

                let utxo = Utxo {
                    id: Uuid::new_v4(),
                    chain_id: chain_id.to_string(),
                    address_id,
                    tx_hash: tx.txid.clone(),
                    vout: vout_idx,
                    amount: amount_dec.clone(),
                    script_pubkey: vout.script_pubkey,
                    block_number: block_height,
                    status: "PENDING".to_string(),
                    is_change,
                    locked_by_tx_id: None,
                    spent_tx_hash: None,
                    created_at: now,
                    updated_at: now,
                };

                insert_utxo(&mut *db_tx, utxo)
                    .await
                    .context("Failed to insert UTXO")?;

                if is_change {
                    info!(
                        tx_hash = %tx.txid,
                        vout = vout_idx,
                        address_id = %address_id,
                        amount = %amount_dec,
                        "Recorded change output from egress transaction without creating ingress deposit"
                    );
                } else {
                    info!(
                        tx_hash = %tx.txid,
                        vout = vout_idx,
                        address_id = %address_id,
                        amount = %amount_dec,
                        "Identified tracked deposit"
                    );

                    let ingress_tx = IngressTransaction {
                        id: Uuid::new_v4(),
                        chain_id: chain_id.to_string(),
                        address_id,
                        tx_hash: tx.txid.clone(),
                        output_index: vout_idx,
                        amount: amount_dec,
                        asset_id: native_asset_id.to_string(),
                        block_number: block_height,
                        status: "PENDING".to_string(),
                        created_at: now,
                    };

                    insert_ingress_transaction(&mut *db_tx, ingress_tx)
                        .await
                        .context("Failed to insert ingress transaction")?;
                }
            }
        }
    }

    db_tx
        .commit()
        .await
        .context("Failed to commit block database transaction")?;

    Ok(())
}

async fn finalize_pending_utxos(
    pool: &PgPool,
    rpc_client: &UtxoRpcClient,
    balance_tx: &mpsc::Sender<BalanceUpdate>,
    chain_id: &str,
    native_asset_id: &str,
    min_confirmations: u64,
    reorg_drop_blocks: u64,
) {
    let best_height = match rpc_client.get_block_count().await {
        Ok(h) => h,
        Err(e) => {
            error!(chain_id, error = %e, "Failed to fetch block count for UTXO finalization");
            return;
        }
    };

    let candidates = match get_pending_utxos_for_finalization(
        pool,
        chain_id,
        best_height as i64,
        min_confirmations as i64,
    )
    .await
    {
        Ok(rows) => rows,
        Err(e) => {
            error!(chain_id, error = %e, "Failed to query pending UTXOs for finalization");
            return;
        }
    };

    if candidates.is_empty() {
        return;
    }

    info!(
        chain_id,
        best_height,
        candidate_count = candidates.len(),
        "Checking pending UTXOs for finalization"
    );

    for utxo in candidates {
        let vout = match u32::try_from(utxo.vout) {
            Ok(v) => v,
            Err(_) => {
                error!(utxo_id = %utxo.id, vout = utxo.vout, "Invalid negative vout on UTXO");
                continue;
            }
        };

        let txout = match rpc_client.get_tx_out(&utxo.tx_hash, vout, false).await {
            Ok(res) => res,
            Err(e) => {
                error!(
                    utxo_id = %utxo.id,
                    tx_hash = %utxo.tx_hash,
                    vout,
                    error = %e,
                    "Failed to query gettxout during finalization"
                );
                continue;
            }
        };

        match txout {
            Some(txout) => {
                let needed = if txout.coinbase {
                    COINBASE_MATURITY_CONFIRMATIONS.max(min_confirmations)
                } else {
                    min_confirmations
                };

                if txout.confirmations < needed {
                    continue;
                }

                match confirm_utxo(pool, &utxo, native_asset_id).await {
                    Ok(true) => {
                        if let Err(e) = balance_tx
                            .send(BalanceUpdate {
                                address_id: utxo.address_id,
                                chain_id: utxo.chain_id.clone(),
                                asset_id: native_asset_id.to_string(),
                                delta: utxo.amount.clone(),
                            })
                            .await
                        {
                            error!(
                                utxo_id = %utxo.id,
                                address_id = %utxo.address_id,
                                error = %e,
                                "Failed to enqueue balance credit update"
                            );
                        }

                        info!(
                            utxo_id = %utxo.id,
                            tx_hash = %utxo.tx_hash,
                            vout,
                            address_id = %utxo.address_id,
                            amount = %utxo.amount,
                            is_change = utxo.is_change,
                            confirmations = txout.confirmations,
                            coinbase = txout.coinbase,
                            bestblock = %txout.bestblock,
                            "UTXO confirmed as AVAILABLE and balance credit enqueued"
                        );
                    }
                    Ok(false) => {}
                    Err(e) => {
                        error!(
                            utxo_id = %utxo.id,
                            tx_hash = %utxo.tx_hash,
                            vout,
                            error = %e,
                            "Failed to confirm UTXO and credit balance"
                        );
                    }
                }
            }
            None => match rpc_client.lookup_raw_transaction(&utxo.tx_hash).await {
                Ok(RawTxLookup::Confirmed { confirmations }) => {
                    match mark_utxo_spent(pool, &utxo, native_asset_id).await {
                        Ok(true) => {
                            warn!(
                                utxo_id = %utxo.id,
                                tx_hash = %utxo.tx_hash,
                                vout,
                                confirmations,
                                "UTXO was confirmed and already spent before finalization; marked SPENT without crediting balance"
                            );
                        }
                        Ok(false) => {}
                        Err(e) => {
                            error!(
                                utxo_id = %utxo.id,
                                tx_hash = %utxo.tx_hash,
                                vout,
                                error = %e,
                                "Failed to mark UTXO as SPENT"
                            );
                        }
                    }
                }
                Ok(RawTxLookup::InMempool) => {}
                Ok(RawTxLookup::NotFound) => {
                    let Some(block_number) = utxo.block_number else {
                        continue;
                    };

                    if (best_height as i64).saturating_sub(block_number) >= reorg_drop_blocks as i64
                    {
                        match mark_utxo_dropped(pool, &utxo, native_asset_id).await {
                            Ok(true) => {
                                warn!(
                                    utxo_id = %utxo.id,
                                    tx_hash = %utxo.tx_hash,
                                    vout,
                                    block_number,
                                    best_height,
                                    reorg_drop_blocks,
                                    "UTXO missing from chainstate and mempool past drop threshold; marked DROPPED"
                                );
                            }
                            Ok(false) => {}
                            Err(e) => {
                                error!(
                                    utxo_id = %utxo.id,
                                    tx_hash = %utxo.tx_hash,
                                    vout,
                                    error = %e,
                                    "Failed to mark UTXO as DROPPED"
                                );
                            }
                        }
                    }
                }
                Err(e) => {
                    error!(
                        utxo_id = %utxo.id,
                        tx_hash = %utxo.tx_hash,
                        vout,
                        error = %e,
                        "Failed to query getrawtransaction during finalization"
                    );
                }
            },
        }
    }
}
