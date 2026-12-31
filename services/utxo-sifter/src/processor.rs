use crate::cache::{is_bech32_address, AddressCache};
use crate::finalizer::finalize_pending_utxos;
use crate::rpc::{ParsedBlock, UtxoRpcClient};
use async_nats::jetstream::{AckKind, Message};
use bigdecimal::BigDecimal;
use rust_decimal::Decimal;
use rustody_core::UtxoBlockPayload;
use rustody_db::{
    get_egress_change_vouts, insert_ingress_transaction, insert_utxo, BalanceUpdate,
    IngressTransaction, Utxo,
};
use rustody_telemetry::{extract_nats_context, nak_delay, BlockPipelineMetrics, OpenTelemetrySpanExt};
use sqlx::PgPool;
use std::str::FromStr;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{debug, error, info, info_span, Instrument, Span};
use uuid::Uuid;

pub struct UtxoBlockProcessor {
    chain_id: String,
    native_asset_id: String,
    decimals: u32,
    min_confirmations: u64,
    reorg_drop_blocks: u64,
    pool: PgPool,
    rpc_client: UtxoRpcClient,
    balance_tx: mpsc::Sender<BalanceUpdate>,
    address_cache: AddressCache,
    metrics: BlockPipelineMetrics,
}

impl UtxoBlockProcessor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        chain_id: String,
        native_asset_id: String,
        decimals: u32,
        min_confirmations: u64,
        reorg_drop_blocks: u64,
        pool: PgPool,
        rpc_client: UtxoRpcClient,
        balance_tx: mpsc::Sender<BalanceUpdate>,
        address_cache: AddressCache,
        metrics: BlockPipelineMetrics,
    ) -> Self {
        Self {
            chain_id,
            native_asset_id,
            decimals,
            min_confirmations,
            reorg_drop_blocks,
            pool,
            rpc_client,
            balance_tx,
            address_cache,
            metrics,
        }
    }

    pub async fn process_message(&self, msg: Message) {
        let total_start = Instant::now();
        let (parent_cx, published_at_ms) = extract_nats_context(msg.headers.as_ref());
        let dur_queue_ms = published_at_ms.map(|ts| {
            let wait_ms = (chrono::Utc::now().timestamp_millis() - ts).max(0) as u64;
            self.metrics
                .record_stage_duration(&self.chain_id, "queue_wait", wait_ms as f64 / 1000.0);
            wait_ms
        });

        let (nats_stream, nats_consumer, nats_seq, nats_delivery_count) = match msg.info() {
            Ok(info) => (info.stream, info.consumer, info.stream_sequence, info.delivered),
            Err(_) => ("", "", 0, 0),
        };
        if nats_delivery_count > 1 {
            self.metrics.record_block_retry(&self.chain_id);
        }

        let block_span = info_span!(
            "block.process",
            chain.id = %self.chain_id,
            block.number = tracing::field::Empty,
            block.hash = tracing::field::Empty,
            nats.stream = %nats_stream,
            nats.consumer = %nats_consumer,
            nats.seq = nats_seq,
            nats.delivery_count = nats_delivery_count,
            outcome = tracing::field::Empty,
        );
        let _ = block_span.set_parent(parent_cx);

        let process_span = block_span.clone();
        async {
            match self.process_payload(&msg.payload, &process_span).await {
                Ok(mut stats) => {
                    stats.dur_finalize = finalize_pending_utxos(
                        &self.pool,
                        &self.rpc_client,
                        &self.balance_tx,
                        &self.metrics,
                        &self.chain_id,
                        &self.native_asset_id,
                        self.min_confirmations,
                        self.reorg_drop_blocks,
                    )
                    .await;

                    self.finalize_success(
                        &msg,
                        &process_span,
                        stats,
                        nats_delivery_count,
                        dur_queue_ms,
                        total_start,
                    )
                    .await;
                }
                Err(err) => {
                    self.finalize_error(&msg, &process_span, err, nats_delivery_count, total_start)
                        .await;
                }
            }
        }
        .instrument(block_span)
        .await;
    }

    async fn process_payload(
        &self,
        payload: &[u8],
        process_span: &Span,
    ) -> Result<BlockStats, BlockError> {
        let payload = serde_json::from_slice::<UtxoBlockPayload>(payload)
            .map_err(|e| BlockError::decode("decode_payload", e.to_string(), None))?;
        let block_hash = payload.block_hash;
        process_span.record("block.hash", block_hash.as_str());

        let rpc_span = info_span!(
            "rpc.fetch_block",
            rpc.method = "getblock",
            block.tx_count = tracing::field::Empty,
        );
        let rpc_start = Instant::now();
        let block_res = async { self.rpc_client.fetch_block(&block_hash).await }
            .instrument(rpc_span.clone())
            .await;
        let dur_rpc = rpc_start.elapsed();
        self.metrics
            .record_stage_duration(&self.chain_id, "rpc_fetch", dur_rpc.as_secs_f64());

        let parsed_block = block_res
            .map_err(|e| BlockError::rpc("rpc_fetch_block", e.to_string(), &block_hash))?;
        let tx_total = parsed_block.transactions.len();
        let block_height = parsed_block.height;
        if let Some(h) = block_height {
            process_span.record("block.number", h);
        }
        rpc_span.record("block.tx_count", tx_total as u64);

        let (tx_matched, dur_filter, dur_db) = self
            .filter_and_persist_block(parsed_block, &block_hash, block_height)
            .await?;

        Ok(BlockStats {
            block_height,
            block_hash,
            tx_total,
            tx_matched,
            dur_rpc,
            dur_filter,
            dur_db,
            dur_finalize: Duration::ZERO,
        })
    }

    async fn filter_and_persist_block(
        &self,
        block: ParsedBlock,
        block_hash: &str,
        block_height: Option<i64>,
    ) -> Result<(u64, Duration, Duration), BlockError> {
        let filter_span = info_span!(
            "block.filter_txs",
            tx.total_count = block.transactions.len() as u64,
            tx.matched_count = tracing::field::Empty,
        );
        let filter_start = Instant::now();
        let multiplier = Decimal::from(10u64.pow(self.decimals));
        let now = chrono::Utc::now().naive_utc();
        let tx_hashes: Vec<String> = block.transactions.iter().map(|t| t.txid.clone()).collect();

        let mut matched_outputs: Vec<MatchedOutput> = Vec::new();
        {
            let _guard = filter_span.enter();
            for tx in block.transactions {
                for vout in tx.vout {
                    if vout.value <= Decimal::ZERO {
                        continue;
                    }

                    let matched_id = vout.addresses.iter().find_map(|addr| {
                        self.address_cache
                            .get(addr)
                            .map(|entry| *entry.value())
                            .or_else(|| {
                                if is_bech32_address(addr) {
                                    self.address_cache
                                        .get(&addr.to_lowercase())
                                        .map(|entry| *entry.value())
                                } else {
                                    None
                                }
                            })
                    });

                    if let Some(address_id) = matched_id {
                        let base_units = (vout.value * multiplier).trunc();
                        match BigDecimal::from_str(&base_units.to_string()) {
                            Ok(amount_dec) => matched_outputs.push(MatchedOutput {
                                tx_hash: tx.txid.clone(),
                                vout_idx: vout.n as i32,
                                address_id,
                                amount: amount_dec,
                                script_pubkey: vout.script_pubkey,
                            }),
                            Err(e) => {
                                error!(tx_hash = %tx.txid, vout = vout.n, error = %e, "Failed to parse UTXO amount");
                            }
                        }
                    }
                }
            }
        }

        let tx_matched = matched_outputs.len() as u64;
        let dur_filter = filter_start.elapsed();
        filter_span.record("tx.matched_count", tx_matched);
        self.metrics
            .record_stage_duration(&self.chain_id, "filter", dur_filter.as_secs_f64());

        if matched_outputs.is_empty() {
            return Ok((0, dur_filter, Duration::ZERO));
        }

        let db_span = info_span!(
            "db.persist_ingress",
            db.rows_inserted = tracing::field::Empty,
        );
        let db_start = Instant::now();

        let rows_inserted: Result<u64, String> = async {
            let mut db_tx = self.pool.begin().await.map_err(|e| e.to_string())?;
            let egress_change_vouts = get_egress_change_vouts(&mut *db_tx, &self.chain_id, &tx_hashes)
                .await
                .map_err(|e| e.to_string())?;

            let mut inserted = 0u64;
            for output in matched_outputs {
                let is_change = egress_change_vouts
                    .get(&output.tx_hash)
                    .copied()
                    .flatten()
                    == Some(output.vout_idx);

                let utxo = Utxo {
                    id: Uuid::new_v4(),
                    chain_id: self.chain_id.clone(),
                    address_id: output.address_id,
                    tx_hash: output.tx_hash.clone(),
                    vout: output.vout_idx,
                    amount: output.amount.clone(),
                    script_pubkey: output.script_pubkey,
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
                    .map_err(|e| e.to_string())?;
                inserted += 1;

                if is_change {
                    debug!(
                        tx_hash = %output.tx_hash,
                        vout = output.vout_idx,
                        address_id = %output.address_id,
                        amount = %output.amount,
                        "Recorded change output from egress transaction"
                    );
                } else {
                    debug!(
                        tx_hash = %output.tx_hash,
                        vout = output.vout_idx,
                        address_id = %output.address_id,
                        amount = %output.amount,
                        "Identified tracked deposit"
                    );

                    let ingress_tx = IngressTransaction {
                        id: Uuid::new_v4(),
                        chain_id: self.chain_id.clone(),
                        address_id: output.address_id,
                        tx_hash: output.tx_hash,
                        output_index: output.vout_idx,
                        amount: output.amount,
                        asset_id: self.native_asset_id.clone(),
                        block_number: block_height,
                        status: "PENDING".to_string(),
                        created_at: now,
                    };

                    insert_ingress_transaction(&mut *db_tx, ingress_tx)
                        .await
                        .map_err(|e| e.to_string())?;
                }
            }

            db_tx.commit().await.map_err(|e| e.to_string())?;
            Ok(inserted)
        }
        .instrument(db_span.clone())
        .await;

        let dur_db = db_start.elapsed();
        self.metrics
            .record_stage_duration(&self.chain_id, "db_write", dur_db.as_secs_f64());

        match rows_inserted {
            Ok(count) => {
                db_span.record("db.rows_inserted", count);
                Ok((tx_matched, dur_filter, dur_db))
            }
            Err(msg) => Err(BlockError::db(msg, block_hash, block_height)),
        }
    }

    async fn finalize_success(
        &self,
        msg: &Message,
        process_span: &Span,
        stats: BlockStats,
        delivery_count: i64,
        dur_queue_ms: Option<u64>,
        total_start: Instant,
    ) {
        let ack_result = async { msg.ack().await }
            .instrument(info_span!("nats.ack"))
            .await;
        let dur_total = total_start.elapsed();
        self.metrics
            .record_stage_duration(&self.chain_id, "total", dur_total.as_secs_f64());

        if let Err(e) = ack_result {
            process_span.record("outcome", "error");
            self.metrics
                .record_block_processed(&self.chain_id, "error", "other");
            error!(
                event = "block_processing_failed",
                chain_id = %self.chain_id,
                block_number = stats.block_height,
                block_hash = %stats.block_hash,
                delivery_count,
                error_stage = "nats_ack",
                error_type = "other",
                error_msg = %e,
                dur_total_ms = dur_total.as_millis() as u64,
                action = "ack",
            );
            return;
        }

        process_span.record("outcome", "ok");
        self.metrics
            .record_block_processed(&self.chain_id, "ok", "none");
        if let Some(h) = stats.block_height.and_then(|v| u64::try_from(v).ok()) {
            self.metrics.record_last_processed(
                &self.chain_id,
                h,
                chrono::Utc::now().timestamp().max(0) as u64,
            );
        }
        self.metrics
            .record_txs_matched(&self.chain_id, stats.tx_matched);
        info!(
            event = "block_processed",
            chain_id = %self.chain_id,
            block_number = stats.block_height,
            block_hash = %stats.block_hash,
            delivery_count,
            tx_total = stats.tx_total,
            tx_matched = stats.tx_matched,
            dur_queue_ms = dur_queue_ms.unwrap_or(0),
            dur_rpc_ms = stats.dur_rpc.as_millis() as u64,
            dur_filter_ms = stats.dur_filter.as_millis() as u64,
            dur_db_ms = stats.dur_db.as_millis() as u64,
            dur_finalize_ms = stats.dur_finalize.as_millis() as u64,
            dur_total_ms = dur_total.as_millis() as u64,
            status = "ok",
        );
    }

    async fn finalize_error(
        &self,
        msg: &Message,
        process_span: &Span,
        err: BlockError,
        delivery_count: i64,
        total_start: Instant,
    ) {
        let action = match err.action {
            AckAction::Ack => {
                let _ = async { msg.ack().await }
                    .instrument(info_span!("nats.ack"))
                    .await;
                "ack"
            }
            AckAction::Nack => {
                let delay = nak_delay(delivery_count);
                let _ = async { msg.ack_with(AckKind::Nak(Some(delay))).await }
                    .instrument(info_span!(
                        "nats.nack",
                        nats.nak_delay_ms = delay.as_millis() as u64,
                    ))
                    .await;
                "nack"
            }
        };

        let dur_total = total_start.elapsed();
        self.metrics
            .record_stage_duration(&self.chain_id, "total", dur_total.as_secs_f64());
        self.metrics
            .record_block_processed(&self.chain_id, "error", err.error_type);
        process_span.record("outcome", "error");

        error!(
            event = "block_processing_failed",
            chain_id = %self.chain_id,
            block_number = err.block_height,
            block_hash = err.block_hash.as_deref(),
            delivery_count,
            error_stage = err.stage,
            error_type = err.error_type,
            error_msg = %err.message,
            dur_total_ms = dur_total.as_millis() as u64,
            action,
        );
    }
}

struct MatchedOutput {
    tx_hash: String,
    vout_idx: i32,
    address_id: Uuid,
    amount: BigDecimal,
    script_pubkey: String,
}

struct BlockStats {
    block_height: Option<i64>,
    block_hash: String,
    tx_total: usize,
    tx_matched: u64,
    dur_rpc: Duration,
    dur_filter: Duration,
    dur_db: Duration,
    dur_finalize: Duration,
}

struct BlockError {
    stage: &'static str,
    error_type: &'static str,
    message: String,
    action: AckAction,
    block_height: Option<i64>,
    block_hash: Option<String>,
}

impl BlockError {
    fn decode(stage: &'static str, message: String, block_hash: Option<String>) -> Self {
        Self {
            stage,
            error_type: "decode",
            message,
            action: AckAction::Ack,
            block_height: None,
            block_hash,
        }
    }

    fn rpc(stage: &'static str, message: String, block_hash: &str) -> Self {
        Self {
            stage,
            error_type: "rpc",
            message,
            action: AckAction::Nack,
            block_height: None,
            block_hash: Some(block_hash.to_string()),
        }
    }

    fn db(message: String, block_hash: &str, block_height: Option<i64>) -> Self {
        Self {
            stage: "db_persist_ingress",
            error_type: "db",
            message,
            action: AckAction::Nack,
            block_height,
            block_hash: Some(block_hash.to_string()),
        }
    }
}

enum AckAction {
    Ack,
    Nack,
}
