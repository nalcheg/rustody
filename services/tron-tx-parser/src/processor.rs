use crate::cache::{AddressCache, AssetMap};
use crate::finalizer::finalize_pending_tron_txs;
use async_nats::jetstream::{AckKind, Message};
use bigdecimal::BigDecimal;
use rustody_chains::tron::{
    parse_u256_hex_to_decimal, tron_hex20_to_base58, tron_hex41_to_base58, TronGridClient,
};
use rustody_core::TronBlockPayload;
use rustody_db::{insert_ingress_transaction, BalanceUpdate, IngressTransaction};
use rustody_telemetry::{extract_nats_context, nak_delay, BlockPipelineMetrics, OpenTelemetrySpanExt};
use sqlx::PgPool;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;
use tracing::{debug, error, info, info_span, warn, Instrument, Span};
use uuid::Uuid;

const TRC20_TRANSFER_TOPIC: &str =
    "ddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

pub struct TronBlockProcessor {
    chain_id: String,
    native_asset_id: String,
    pool: PgPool,
    tron_client: TronGridClient,
    balance_tx: mpsc::Sender<BalanceUpdate>,
    address_cache: AddressCache,
    asset_cache: AssetMap,
    metrics: BlockPipelineMetrics,
}

impl TronBlockProcessor {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        chain_id: String,
        native_asset_id: String,
        pool: PgPool,
        tron_client: TronGridClient,
        balance_tx: mpsc::Sender<BalanceUpdate>,
        address_cache: AddressCache,
        asset_cache: AssetMap,
        metrics: BlockPipelineMetrics,
    ) -> Self {
        Self {
            chain_id,
            native_asset_id,
            pool,
            tron_client,
            balance_tx,
            address_cache,
            asset_cache,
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
                    stats.dur_finalize = finalize_pending_tron_txs(
                        &self.pool,
                        &self.tron_client,
                        &self.balance_tx,
                        &self.metrics,
                        &self.chain_id,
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
        let payload = serde_json::from_slice::<TronBlockPayload>(payload)
            .map_err(|e| BlockError::decode("decode_payload", e.to_string()))?;
        let block_number = payload.block_number;
        process_span.record("block.number", block_number);

        let rpc_block_span = info_span!(
            "rpc.fetch_block",
            rpc.method = "getblockbynum",
            block.tx_count = tracing::field::Empty,
        );
        let rpc_block_start = Instant::now();
        let block_res = async { self.tron_client.get_block_by_num(block_number).await }
            .instrument(rpc_block_span.clone())
            .await;
        let dur_rpc_block = rpc_block_start.elapsed();

        let block = block_res.map_err(|e| {
            self.metrics
                .record_stage_duration(&self.chain_id, "rpc_fetch", dur_rpc_block.as_secs_f64());
            BlockError::rpc("rpc_fetch_block", e.to_string(), block_number)
        })?;
        let tx_total = block.transactions.len();
        rpc_block_span.record("block.tx_count", tx_total as u64);

        let rpc_infos_span = info_span!(
            "rpc.get_tx_infos",
            rpc.method = "gettransactioninfobyblocknum",
            block.tx_info_count = tracing::field::Empty,
        );
        let rpc_infos_start = Instant::now();
        let tx_infos_res =
            async { self.tron_client.get_transaction_info_by_block_num(block_number).await }
                .instrument(rpc_infos_span.clone())
                .await;
        let dur_rpc = dur_rpc_block + rpc_infos_start.elapsed();
        self.metrics
            .record_stage_duration(&self.chain_id, "rpc_fetch", dur_rpc.as_secs_f64());

        let tx_infos = tx_infos_res
            .map_err(|e| BlockError::rpc("rpc_get_tx_infos", e.to_string(), block_number))?;
        rpc_infos_span.record("block.tx_info_count", tx_infos.len() as u64);

        let (pending_ingress, tx_matched, dur_filter) =
            self.filter_ingress_txs(block_number, block.transactions, tx_infos);

        let dur_db = if pending_ingress.is_empty() {
            Duration::ZERO
        } else {
            self.persist_ingress_txs(pending_ingress, block_number)
                .await?
        };

        Ok(BlockStats {
            block_number,
            tx_total,
            tx_matched,
            dur_rpc,
            dur_filter,
            dur_db,
            dur_finalize: Duration::ZERO,
        })
    }

    fn filter_ingress_txs(
        &self,
        block_number: u64,
        transactions: Vec<rustody_chains::tron::TronTransaction>,
        tx_infos: Vec<rustody_chains::tron::TronTransactionInfo>,
    ) -> (Vec<IngressTransaction>, u64, Duration) {
        let filter_span = info_span!(
            "block.filter_txs",
            tx.total_count = transactions.len() as u64,
            tx.matched_count = tracing::field::Empty,
        );
        let filter_start = Instant::now();
        let now = chrono::Utc::now().naive_utc();
        let mut pending_ingress = Vec::new();
        let mut tx_matched: u64 = 0;

        {
            let _guard = filter_span.enter();

            for tx in transactions {
                let succeeded = tx
                    .ret
                    .first()
                    .and_then(|r| r.contract_ret.as_deref())
                    .is_some_and(|s| s == "SUCCESS");
                if !succeeded {
                    continue;
                }

                let Some(contract) = tx.raw_data.contract.first() else {
                    continue;
                };
                if contract.contract_type != "TransferContract" {
                    continue;
                }

                let Some(to_hex) = contract
                    .parameter
                    .value
                    .get("to_address")
                    .and_then(|v| v.as_str())
                else {
                    continue;
                };
                let Some(amount_val) = contract
                    .parameter
                    .value
                    .get("amount")
                    .and_then(|v| v.as_i64())
                else {
                    continue;
                };
                if amount_val <= 0 {
                    continue;
                }

                let to_base58 = match tron_hex41_to_base58(to_hex) {
                    Ok(addr) => addr,
                    Err(e) => {
                        warn!(tx_hash = %tx.tx_id, to_hex, error = %e, "Failed to convert TRON to_address");
                        continue;
                    }
                };

                if let Some(entry) = self.address_cache.get(&to_base58) {
                    tx_matched += 1;
                    pending_ingress.push(IngressTransaction {
                        id: Uuid::new_v4(),
                        chain_id: self.chain_id.clone(),
                        address_id: *entry.value(),
                        tx_hash: tx.tx_id,
                        output_index: 0,
                        amount: BigDecimal::from(amount_val),
                        asset_id: self.native_asset_id.clone(),
                        block_number: Some(block_number as i64),
                        status: "PENDING".to_string(),
                        created_at: now,
                    });
                }
            }

            for info in tx_infos {
                if let Some(receipt) = &info.receipt {
                    if let Some(result) = receipt.result.as_deref() {
                        if result != "SUCCESS" {
                            continue;
                        }
                    }
                }

                for (log_index, log) in info.log.iter().enumerate() {
                    if log.topics.len() < 3 {
                        continue;
                    }

                    let topic0 = log.topics[0]
                        .trim_start_matches("0x")
                        .trim_start_matches("0X");
                    if !topic0.eq_ignore_ascii_case(TRC20_TRANSFER_TOPIC) {
                        continue;
                    }

                    let contract_base58 = match tron_hex20_to_base58(&log.address) {
                        Ok(addr) => addr,
                        Err(_) => continue,
                    };

                    let Some(asset_entry) = self.asset_cache.get(&contract_base58) else {
                        continue;
                    };
                    let asset_id = asset_entry.id.clone();

                    let topic2 = log.topics[2]
                        .trim_start_matches("0x")
                        .trim_start_matches("0X");
                    if topic2.len() < 40 {
                        continue;
                    }
                    let recipient_hex20 = &topic2[topic2.len() - 40..];
                    let recipient_base58 = match tron_hex20_to_base58(recipient_hex20) {
                        Ok(addr) => addr,
                        Err(_) => continue,
                    };

                    let Some(addr_entry) = self.address_cache.get(&recipient_base58) else {
                        continue;
                    };
                    let address_id = *addr_entry.value();

                    let amount = match parse_u256_hex_to_decimal(&log.data) {
                        Ok(val) if val > BigDecimal::from(0) => val,
                        Ok(_) => continue,
                        Err(e) => {
                            warn!(tx_hash = %info.id, log_index, error = %e, "Failed to parse TRC-20 Transfer data");
                            continue;
                        }
                    };

                    tx_matched += 1;
                    pending_ingress.push(IngressTransaction {
                        id: Uuid::new_v4(),
                        chain_id: self.chain_id.clone(),
                        address_id,
                        tx_hash: info.id.clone(),
                        output_index: log_index as i32,
                        amount,
                        asset_id,
                        block_number: Some(block_number as i64),
                        status: "PENDING".to_string(),
                        created_at: now,
                    });
                }
            }
        }

        let dur_filter = filter_start.elapsed();
        filter_span.record("tx.matched_count", tx_matched);
        self.metrics
            .record_stage_duration(&self.chain_id, "filter", dur_filter.as_secs_f64());

        (pending_ingress, tx_matched, dur_filter)
    }

    async fn persist_ingress_txs(
        &self,
        pending_ingress: Vec<IngressTransaction>,
        block_number: u64,
    ) -> Result<Duration, BlockError> {
        let db_span = info_span!(
            "db.persist_ingress",
            db.rows_inserted = tracing::field::Empty,
        );
        let db_start = Instant::now();
        let mut rows_inserted: u64 = 0;
        let mut db_error: Option<String> = None;

        async {
            for ingress_tx in pending_ingress {
                let tx_hash = ingress_tx.tx_hash.clone();
                match insert_ingress_transaction(&self.pool, ingress_tx).await {
                    Ok(_) => {
                        rows_inserted += 1;
                        debug!(tx_hash = %tx_hash, block_number, "Persisted TRON ingress transaction");
                    }
                    Err(e) => {
                        db_error = Some(e.to_string());
                        error!(tx_hash = %tx_hash, block_number, error = %e, "Failed to insert TRON ingress transaction");
                        break;
                    }
                }
            }
        }
        .instrument(db_span.clone())
        .await;

        let dur_db = db_start.elapsed();
        db_span.record("db.rows_inserted", rows_inserted);
        self.metrics
            .record_stage_duration(&self.chain_id, "db_write", dur_db.as_secs_f64());

        match db_error {
            Some(msg) => Err(BlockError::db(msg, block_number)),
            None => Ok(dur_db),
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
                block_number = stats.block_number,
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
        self.metrics.record_last_processed(
            &self.chain_id,
            stats.block_number,
            chrono::Utc::now().timestamp().max(0) as u64,
        );
        self.metrics
            .record_txs_matched(&self.chain_id, stats.tx_matched);
        info!(
            event = "block_processed",
            chain_id = %self.chain_id,
            block_number = stats.block_number,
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
            block_number = err.block_number,
            delivery_count,
            error_stage = err.stage,
            error_type = err.error_type,
            error_msg = %err.message,
            dur_total_ms = dur_total.as_millis() as u64,
            action,
        );
    }
}

struct BlockStats {
    block_number: u64,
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
    block_number: Option<u64>,
}

impl BlockError {
    fn decode(stage: &'static str, message: String) -> Self {
        Self {
            stage,
            error_type: "decode",
            message,
            action: AckAction::Ack,
            block_number: None,
        }
    }

    fn rpc(stage: &'static str, message: String, block_number: u64) -> Self {
        Self {
            stage,
            error_type: "rpc",
            message,
            action: AckAction::Nack,
            block_number: Some(block_number),
        }
    }

    fn db(message: String, block_number: u64) -> Self {
        Self {
            stage: "db_persist_ingress",
            error_type: "db",
            message,
            action: AckAction::Nack,
            block_number: Some(block_number),
        }
    }
}

enum AckAction {
    Ack,
    Nack,
}
