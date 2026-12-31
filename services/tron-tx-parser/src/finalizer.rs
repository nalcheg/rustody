use rustody_chains::tron::TronGridClient;
use rustody_db::{
    get_pending_ingress_for_finalization, transition_pending_ingress_status, BalanceUpdate,
};
use rustody_telemetry::BlockPipelineMetrics;
use sqlx::PgPool;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{error, info, info_span, warn, Instrument};

pub async fn finalize_pending_tron_txs(
    pool: &PgPool,
    tron_client: &TronGridClient,
    balance_tx: &mpsc::Sender<BalanceUpdate>,
    metrics: &BlockPipelineMetrics,
    chain_id: &str,
) -> Duration {
    let span = info_span!("block.finalize", chain.id = %chain_id);
    let start = Instant::now();

    async {
        let solidified_number = match tron_client.get_solidity_now_block().await {
            Ok(block) => block.block_header.raw_data.number,
            Err(e) => {
                error!(chain_id, error = %e, "Failed to fetch TRON solidity tip block");
                return;
            }
        };

        let candidates = match get_pending_ingress_for_finalization(
            pool,
            chain_id,
            solidified_number as i64,
        )
        .await
        {
            Ok(rows) => rows,
            Err(e) => {
                error!(chain_id, error = %e, "Failed to query pending TRON ingress transactions");
                return;
            }
        };

        for tx in candidates {
            match tron_client
                .get_solidity_transaction_by_id(&tx.tx_hash)
                .await
            {
                Ok(Some(_)) => {
                    match transition_pending_ingress_status(pool, tx.id, "CONFIRMED").await {
                        Ok(true) => {
                            metrics.record_ingress_finalized(chain_id, "confirmed");
                            if let Err(e) = balance_tx
                                .send(BalanceUpdate {
                                    address_id: tx.address_id,
                                    chain_id: tx.chain_id.clone(),
                                    asset_id: tx.asset_id.clone(),
                                    delta: tx.amount.clone(),
                                })
                                .await
                            {
                                error!(tx_id = %tx.id, error = %e, "Failed to enqueue TRON balance credit");
                            }

                            info!(
                                tx_id = %tx.id,
                                tx_hash = %tx.tx_hash,
                                output_index = tx.output_index,
                                asset_id = %tx.asset_id,
                                amount = %tx.amount,
                                solidified_number,
                                "TRON ingress transaction solidified as CONFIRMED"
                            );
                        }
                        Ok(false) => {}
                        Err(e) => {
                            error!(tx_id = %tx.id, error = %e, "Failed to confirm TRON ingress transaction");
                        }
                    }
                }
                Ok(None) => match transition_pending_ingress_status(pool, tx.id, "DROPPED").await {
                    Ok(true) => {
                        metrics.record_ingress_finalized(chain_id, "dropped");
                        warn!(
                            tx_id = %tx.id,
                            tx_hash = %tx.tx_hash,
                            block_number = ?tx.block_number,
                            solidified_number,
                            "TRON ingress transaction missing from solidity node; marked DROPPED"
                        );
                    }
                    Ok(false) => {}
                    Err(e) => {
                        error!(tx_id = %tx.id, error = %e, "Failed to mark TRON ingress transaction as DROPPED");
                    }
                },
                Err(e) => {
                    error!(
                        tx_id = %tx.id,
                        tx_hash = %tx.tx_hash,
                        error = %e,
                        "Failed to query /walletsolidity/gettransactionbyid during finalization"
                    );
                }
            }
        }
    }
    .instrument(span)
    .await;

    let dur = start.elapsed();
    metrics.record_stage_duration(chain_id, "finalize", dur.as_secs_f64());
    dur
}
