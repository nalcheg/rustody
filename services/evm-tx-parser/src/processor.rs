use crate::assets::AssetMap;
use alloy::consensus::Transaction as _;
use alloy::network::{AnyNetwork, TransactionResponse};
use alloy::primitives::B256;
use alloy::providers::Provider;
use alloy::rpc::types::{BlockTransactions, Filter};
use alloy::sol;
use alloy::sol_types::SolEvent;
use async_nats::jetstream::{AckKind, Message};
use bigdecimal::BigDecimal;
use rustody_core::{EvmBlockPayload, EvmTokenTransfer, EvmTx};
use rustody_db::{
    get_tracked_addresses_map_by_network, insert_ingress_transaction, IngressTransaction,
};
use rustody_telemetry::{extract_nats_context, BlockPipelineMetrics, OpenTelemetrySpanExt};
use sqlx::{Pool, Postgres};
use std::collections::HashMap;
use std::str::FromStr;
use std::time::{Duration, Instant};
use tracing::{debug, error, info, info_span, Instrument, Span};
use uuid::Uuid;

sol! {
    event Transfer(address indexed from, address indexed to, uint256 value);
}

const ADDRESS_CACHE_TTL: Duration = Duration::from_secs(5);

pub struct BlockProcessor<P> {
    chain_id: String,
    native_asset_id: String,
    pool: Pool<Postgres>,
    provider: P,
    metrics: BlockPipelineMetrics,
    tracked_assets: AssetMap,
    tracked_addresses: HashMap<String, Uuid>,
    last_address_refresh: Instant,
}

impl<P: Provider<AnyNetwork>> BlockProcessor<P> {
    pub fn new(
        chain_id: String,
        native_asset_id: String,
        pool: Pool<Postgres>,
        provider: P,
        metrics: BlockPipelineMetrics,
        tracked_assets: AssetMap,
        tracked_addresses: HashMap<String, Uuid>,
    ) -> Self {
        Self {
            chain_id,
            native_asset_id,
            pool,
            provider,
            metrics,
            tracked_assets,
            tracked_addresses,
            last_address_refresh: Instant::now(),
        }
    }

    pub async fn process_message(&mut self, msg: Message) {
        let total_start = Instant::now();
        let (parent_cx, published_at_ms) = extract_nats_context(msg.headers.as_ref());
        let dur_queue_ms = published_at_ms.map(|ts| {
            let wait_ms = (chrono::Utc::now().timestamp_millis() - ts).max(0) as u64;
            self.metrics
                .record_stage_duration(&self.chain_id, "queue_wait", wait_ms as f64 / 1000.0);
            wait_ms
        });

        let (nats_stream, nats_consumer, nats_seq, nats_delivery_count) = match msg.info() {
            Ok(info) => (
                info.stream,
                info.consumer,
                info.stream_sequence,
                info.delivered,
            ),
            Err(_) => ("", "", 0, 0),
        };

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

        self.refresh_addresses_if_stale().await;

        let process_span = block_span.clone();
        async {
            match self.process_payload(&msg.payload, &process_span).await {
                Ok(stats) => {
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

    async fn refresh_addresses_if_stale(&mut self) {
        if self.last_address_refresh.elapsed() < ADDRESS_CACHE_TTL {
            return;
        }

        match get_tracked_addresses_map_by_network(&self.pool, "evm").await {
            Ok(updated) => {
                self.tracked_addresses = updated;
                self.last_address_refresh = Instant::now();
            }
            Err(e) => {
                error!(error = %e, "Failed to refresh tracked addresses from DB");
            }
        }
    }

    async fn process_payload(
        &self,
        payload: &[u8],
        process_span: &Span,
    ) -> Result<BlockStats, BlockError> {
        let payload = serde_json::from_slice::<EvmBlockPayload>(payload)
            .map_err(|e| BlockError::decode("decode_payload", e.to_string(), None, None))?;

        let block_number = payload.block_number;
        let block_hash_str = payload.block_hash;
        process_span.record("block.number", block_number);
        process_span.record("block.hash", block_hash_str.as_str());

        let block_hash = B256::from_str(&block_hash_str).map_err(|e| {
            BlockError::decode(
                "decode_block_hash",
                e.to_string(),
                Some(block_number),
                Some(block_hash_str.clone()),
            )
        })?;

        let fetched = self
            .fetch_block_data(block_number, block_hash, &block_hash_str)
            .await?;

        let tx_total = fetched.transactions.len();
        let (pending_ingress, tx_matched, dur_filter) =
            self.filter_ingress_txs(block_number, fetched.transactions, fetched.token_transfers);

        let dur_db = if pending_ingress.is_empty() {
            Duration::ZERO
        } else {
            self.persist_ingress_txs(pending_ingress, block_number, &block_hash_str)
                .await?
        };

        Ok(BlockStats {
            block_number,
            block_hash: block_hash_str,
            tx_total,
            tx_matched,
            dur_rpc: fetched.dur_rpc,
            dur_filter,
            dur_db,
        })
    }

    async fn fetch_block_data(
        &self,
        block_number: u64,
        block_hash: B256,
        block_hash_str: &str,
    ) -> Result<FetchedBlock, BlockError> {
        let rpc_block_span = info_span!(
            "rpc.fetch_block",
            rpc.method = "eth_getBlockByHash",
            block.tx_count = tracing::field::Empty,
        );
        let rpc_block_start = Instant::now();
        let block_result = async { self.provider.get_block_by_hash(block_hash).full().await }
            .instrument(rpc_block_span.clone())
            .await;
        let dur_rpc_block = rpc_block_start.elapsed();

        let block = match block_result {
            Ok(Some(block)) => block,
            Ok(None) => {
                self.metrics.record_stage_duration(
                    &self.chain_id,
                    "rpc_fetch",
                    dur_rpc_block.as_secs_f64(),
                );
                return Err(BlockError::rpc(
                    "rpc_fetch_block",
                    "block not found by hash",
                    block_number,
                    block_hash_str,
                ));
            }
            Err(e) => {
                self.metrics.record_stage_duration(
                    &self.chain_id,
                    "rpc_fetch",
                    dur_rpc_block.as_secs_f64(),
                );
                return Err(BlockError::rpc(
                    "rpc_fetch_block",
                    e.to_string(),
                    block_number,
                    block_hash_str,
                ));
            }
        };

        let transactions: Vec<EvmTx> = match &block.transactions {
            BlockTransactions::Full(txs) => txs
                .iter()
                .map(|tx| EvmTx {
                    hash: tx.tx_hash().to_string(),
                    from: tx.from().to_string(),
                    to: tx.to().map(|addr| addr.to_string()),
                    value: tx.value().to_string(),
                })
                .collect(),
            _ => vec![],
        };
        rpc_block_span.record("block.tx_count", transactions.len() as u64);

        let asset_addresses: Vec<alloy::primitives::Address> = self
            .tracked_assets
            .iter()
            .filter_map(|kv| alloy::primitives::Address::from_str(kv.key()).ok())
            .collect();

        let mut filter = Filter::new()
            .at_block_hash(block_hash)
            .event_signature(Transfer::SIGNATURE_HASH);
        if !asset_addresses.is_empty() {
            filter = filter.address(asset_addresses);
        }

        let rpc_logs_span = info_span!(
            "rpc.get_logs",
            rpc.method = "eth_getLogs",
            block.log_count = tracing::field::Empty,
        );
        let rpc_logs_start = Instant::now();
        let logs_result = async { self.provider.get_logs(&filter).await }
            .instrument(rpc_logs_span.clone())
            .await;
        let dur_rpc = dur_rpc_block + rpc_logs_start.elapsed();
        self.metrics
            .record_stage_duration(&self.chain_id, "rpc_fetch", dur_rpc.as_secs_f64());

        let logs = logs_result.map_err(|e| {
            BlockError::rpc("rpc_get_logs", e.to_string(), block_number, block_hash_str)
        })?;
        rpc_logs_span.record("block.log_count", logs.len() as u64);

        let mut token_transfers = Vec::new();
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

        Ok(FetchedBlock {
            transactions,
            token_transfers,
            dur_rpc,
        })
    }

    fn filter_ingress_txs(
        &self,
        block_number: u64,
        transactions: Vec<EvmTx>,
        token_transfers: Vec<EvmTokenTransfer>,
    ) -> (Vec<IngressTransaction>, u64, Duration) {
        let filter_span = info_span!(
            "block.filter_txs",
            tx.total_count = transactions.len() as u64,
            tx.matched_count = tracing::field::Empty,
            cache.addresses_count = self.tracked_addresses.len() as u64,
        );
        let filter_start = Instant::now();
        let mut pending_ingress = Vec::new();
        let mut tx_matched: u64 = 0;

        {
            let _guard = filter_span.enter();

            for tx in transactions {
                let from_lower = tx.from.to_lowercase();
                if self.tracked_addresses.contains_key(&from_lower) {
                    debug!(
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
                    if let Some(&address_id) = self.tracked_addresses.get(&to_lower) {
                        tx_matched += 1;
                        debug!(
                            block_number,
                            tx_hash = %tx.hash,
                            to = %to,
                            value = %tx.value,
                            direction = "to",
                            "Found incoming tx on tracked address"
                        );

                        match BigDecimal::from_str(&tx.value) {
                            Ok(amount) => {
                                pending_ingress.push(IngressTransaction {
                                    id: Uuid::new_v4(),
                                    chain_id: self.chain_id.clone(),
                                    address_id,
                                    tx_hash: tx.hash,
                                    output_index: 0,
                                    amount,
                                    asset_id: self.native_asset_id.clone(),
                                    block_number: Some(block_number as i64),
                                    status: "PENDING".to_string(),
                                    created_at: chrono::Utc::now().naive_utc(),
                                });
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
                let asset_meta = match self.tracked_assets.get(&token_lower) {
                    Some(meta) => meta.clone(),
                    None => continue,
                };

                let from_lower = transfer.from.to_lowercase();
                if self.tracked_addresses.contains_key(&from_lower) {
                    debug!(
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
                if let Some(&address_id) = self.tracked_addresses.get(&to_lower) {
                    tx_matched += 1;
                    debug!(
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
                            pending_ingress.push(IngressTransaction {
                                id: Uuid::new_v4(),
                                chain_id: self.chain_id.clone(),
                                address_id,
                                tx_hash: transfer.hash,
                                output_index: transfer.log_index as i32,
                                amount,
                                asset_id: asset_meta.id.clone(),
                                block_number: Some(block_number as i64),
                                status: "PENDING".to_string(),
                                created_at: chrono::Utc::now().naive_utc(),
                            });
                        }
                        Err(e) => {
                            error!(tx_hash = %transfer.hash, value = %transfer.value, error = %e, "Failed to parse transfer value as BigDecimal");
                        }
                    }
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
        block_hash_str: &str,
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
                        debug!(tx_hash = %tx_hash, "Persisted incoming tx to ingress_transactions");
                    }
                    Err(e) => {
                        db_error = Some(e.to_string());
                        error!(tx_hash = %tx_hash, error = %e, "Failed to insert ingress transaction");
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
            Some(error_msg) => Err(BlockError::db(error_msg, block_number, block_hash_str)),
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
        let ack_result = ack_message(msg).await;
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
            block_hash = %stats.block_hash,
            delivery_count,
            tx_total = stats.tx_total,
            tx_matched = stats.tx_matched,
            dur_queue_ms = dur_queue_ms.unwrap_or(0),
            dur_rpc_ms = stats.dur_rpc.as_millis() as u64,
            dur_filter_ms = stats.dur_filter.as_millis() as u64,
            dur_db_ms = stats.dur_db.as_millis() as u64,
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
        match err.action {
            AckAction::Ack => {
                let _ = ack_message(msg).await;
            }
            AckAction::Nack => nack_message(msg, delivery_count).await,
        }

        let dur_total = total_start.elapsed();
        self.metrics
            .record_stage_duration(&self.chain_id, "total", dur_total.as_secs_f64());
        self.metrics
            .record_block_processed(&self.chain_id, "error", err.error_type);
        process_span.record("outcome", "error");

        match (err.block_number, err.block_hash.as_deref()) {
            (Some(block_number), Some(block_hash)) => {
                error!(
                    event = "block_processing_failed",
                    chain_id = %self.chain_id,
                    block_number,
                    block_hash = %block_hash,
                    delivery_count,
                    error_stage = err.stage,
                    error_type = err.error_type,
                    error_msg = %err.message,
                    dur_total_ms = dur_total.as_millis() as u64,
                    action = err.action.as_str(),
                );
            }
            _ => {
                error!(
                    event = "block_processing_failed",
                    chain_id = %self.chain_id,
                    delivery_count,
                    error_stage = err.stage,
                    error_type = err.error_type,
                    error_msg = %err.message,
                    dur_total_ms = dur_total.as_millis() as u64,
                    action = err.action.as_str(),
                );
            }
        }
    }
}

struct FetchedBlock {
    transactions: Vec<EvmTx>,
    token_transfers: Vec<EvmTokenTransfer>,
    dur_rpc: Duration,
}

struct BlockStats {
    block_number: u64,
    block_hash: String,
    tx_total: usize,
    tx_matched: u64,
    dur_rpc: Duration,
    dur_filter: Duration,
    dur_db: Duration,
}

struct BlockError {
    stage: &'static str,
    error_type: &'static str,
    message: String,
    action: AckAction,
    block_number: Option<u64>,
    block_hash: Option<String>,
}

impl BlockError {
    fn decode(
        stage: &'static str,
        message: impl Into<String>,
        block_number: Option<u64>,
        block_hash: Option<String>,
    ) -> Self {
        Self {
            stage,
            error_type: "decode",
            message: message.into(),
            action: AckAction::Ack,
            block_number,
            block_hash,
        }
    }

    fn rpc(
        stage: &'static str,
        message: impl Into<String>,
        block_number: u64,
        block_hash: &str,
    ) -> Self {
        Self {
            stage,
            error_type: "rpc",
            message: message.into(),
            action: AckAction::Nack,
            block_number: Some(block_number),
            block_hash: Some(block_hash.to_string()),
        }
    }

    fn db(message: impl Into<String>, block_number: u64, block_hash: &str) -> Self {
        Self {
            stage: "db_persist_ingress",
            error_type: "db",
            message: message.into(),
            action: AckAction::Nack,
            block_number: Some(block_number),
            block_hash: Some(block_hash.to_string()),
        }
    }
}

enum AckAction {
    Ack,
    Nack,
}

impl AckAction {
    fn as_str(&self) -> &'static str {
        match self {
            Self::Ack => "ack",
            Self::Nack => "nack",
        }
    }
}

async fn ack_message(msg: &Message) -> Result<(), async_nats::Error> {
    let ack_span = info_span!("nats.ack");
    async { msg.double_ack().await }.instrument(ack_span).await
}

async fn nack_message(msg: &Message, delivery_count: i64) {
    let delay = nak_delay(delivery_count);
    let nack_span = info_span!("nats.nack", nats.nak_delay_ms = delay.as_millis() as u64);
    let _ = async { msg.ack_with(AckKind::Nak(Some(delay))).await }
        .instrument(nack_span)
        .await;
}

fn nak_delay(delivery_count: i64) -> Duration {
    let shift = delivery_count.saturating_sub(1).clamp(0, 5) as u32;
    Duration::from_secs((1u64 << shift).min(30))
}
