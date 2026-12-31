use crate::rpc::{RawTxLookup, UtxoRpcClient};
use rustody_db::{
    confirm_utxo, get_pending_utxos_for_finalization, mark_utxo_dropped, mark_utxo_spent,
    BalanceUpdate,
};
use rustody_telemetry::BlockPipelineMetrics;
use sqlx::PgPool;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{error, info, info_span, warn, Instrument};

const COINBASE_MATURITY_CONFIRMATIONS: u64 = 100;

#[allow(clippy::too_many_arguments)]
pub async fn finalize_pending_utxos(
    pool: &PgPool,
    rpc_client: &UtxoRpcClient,
    balance_tx: &mpsc::Sender<BalanceUpdate>,
    metrics: &BlockPipelineMetrics,
    chain_id: &str,
    native_asset_id: &str,
    min_confirmations: u64,
    reorg_drop_blocks: u64,
) -> Duration {
    let span = info_span!("block.finalize", chain.id = %chain_id);
    let start = Instant::now();

    async {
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
                            metrics.record_ingress_finalized(chain_id, "confirmed");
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
                                metrics.record_ingress_finalized(chain_id, "spent");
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

                        if (best_height as i64).saturating_sub(block_number)
                            >= reorg_drop_blocks as i64
                        {
                            match mark_utxo_dropped(pool, &utxo, native_asset_id).await {
                                Ok(true) => {
                                    metrics.record_ingress_finalized(chain_id, "dropped");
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
    .instrument(span)
    .await;

    let dur = start.elapsed();
    metrics.record_stage_duration(chain_id, "finalize", dur.as_secs_f64());
    dur
}
