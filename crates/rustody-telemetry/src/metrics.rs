use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter};
use opentelemetry::KeyValue;

pub const STAGE_DURATION_BUCKETS: &[f64] = &[
    0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0,
];

#[derive(Clone)]
pub struct BlockPipelineMetrics {
    blocks_detected_total: Counter<u64>,
    blocks_processed_total: Counter<u64>,
    block_retries_total: Counter<u64>,
    block_stage_duration_seconds: Histogram<f64>,
    block_last_detected_height: Gauge<u64>,
    block_last_processed_height: Gauge<u64>,
    block_last_processed_timestamp: Gauge<u64>,
    block_txs_matched_total: Counter<u64>,
    ingress_txs_finalized_total: Counter<u64>,
}

impl BlockPipelineMetrics {
    pub fn new(meter: &Meter) -> Self {
        let blocks_detected_total = meter
            .u64_counter("rustody_blocks_detected_total")
            .with_description("Total blocks detected by listeners.")
            .build();

        let blocks_processed_total = meter
            .u64_counter("rustody_blocks_processed_total")
            .with_description("Total blocks processed by parsers.")
            .build();

        let block_retries_total = meter
            .u64_counter("rustody_block_retries_total")
            .with_description("Total block message redeliveries (delivery_count > 1).")
            .build();

        let block_stage_duration_seconds = meter
            .f64_histogram("rustody_block_stage_duration_seconds")
            .with_description("Duration of each processing stage in seconds.")
            .with_boundaries(STAGE_DURATION_BUCKETS.to_vec())
            .build();

        let block_last_detected_height = meter
            .u64_gauge("rustody_block_last_detected_height")
            .with_description("Height of the last successfully detected and published block.")
            .build();

        let block_last_processed_height = meter
            .u64_gauge("rustody_block_last_processed_height")
            .with_description("Height of the last successfully processed block.")
            .build();

        let block_last_processed_timestamp = meter
            .u64_gauge("rustody_block_last_processed_timestamp")
            .with_description("Unix timestamp (seconds) of the last successfully processed block.")
            .build();

        let block_txs_matched_total = meter
            .u64_counter("rustody_block_txs_matched_total")
            .with_description("Total matched/relevant transactions found in blocks.")
            .build();

        let ingress_txs_finalized_total = meter
            .u64_counter("rustody_ingress_txs_finalized_total")
            .with_description("Total ingress transactions finalized by outcome.")
            .build();

        Self {
            blocks_detected_total,
            blocks_processed_total,
            block_retries_total,
            block_stage_duration_seconds,
            block_last_detected_height,
            block_last_processed_height,
            block_last_processed_timestamp,
            block_txs_matched_total,
            ingress_txs_finalized_total,
        }
    }

    pub fn record_block_detected(&self, chain_id: &str, status: &str) {
        self.blocks_detected_total.add(
            1,
            &[
                KeyValue::new("chain_id", chain_id.to_string()),
                KeyValue::new("status", status.to_string()),
            ],
        );
    }

    pub fn record_block_processed(&self, chain_id: &str, status: &str, error_type: &str) {
        self.blocks_processed_total.add(
            1,
            &[
                KeyValue::new("chain_id", chain_id.to_string()),
                KeyValue::new("status", status.to_string()),
                KeyValue::new("error_type", error_type.to_string()),
            ],
        );
    }

    pub fn record_block_retry(&self, chain_id: &str) {
        self.block_retries_total
            .add(1, &[KeyValue::new("chain_id", chain_id.to_string())]);
    }

    pub fn record_stage_duration(&self, chain_id: &str, stage: &str, seconds: f64) {
        self.block_stage_duration_seconds.record(
            seconds,
            &[
                KeyValue::new("chain_id", chain_id.to_string()),
                KeyValue::new("stage", stage.to_string()),
            ],
        );
    }

    pub fn record_last_detected_height(&self, chain_id: &str, block_height: u64) {
        self.block_last_detected_height.record(
            block_height,
            &[KeyValue::new("chain_id", chain_id.to_string())],
        );
    }

    pub fn record_last_processed(&self, chain_id: &str, block_height: u64, unix_seconds: u64) {
        let attrs = [KeyValue::new("chain_id", chain_id.to_string())];
        self.block_last_processed_height
            .record(block_height, &attrs);
        self.block_last_processed_timestamp
            .record(unix_seconds, &attrs);
    }

    pub fn record_txs_matched(&self, chain_id: &str, count: u64) {
        self.block_txs_matched_total
            .add(count, &[KeyValue::new("chain_id", chain_id.to_string())]);
    }

    pub fn record_ingress_finalized(&self, chain_id: &str, outcome: &str) {
        self.ingress_txs_finalized_total.add(
            1,
            &[
                KeyValue::new("chain_id", chain_id.to_string()),
                KeyValue::new("outcome", outcome.to_string()),
            ],
        );
    }
}

#[derive(Clone)]
pub struct EgressTxMetrics {
    requests_total: Counter<u64>,
    processed_total: Counter<u64>,
    stage_duration_seconds: Histogram<f64>,
}

impl EgressTxMetrics {
    pub fn new(meter: &Meter) -> Self {
        let requests_total = meter
            .u64_counter("rustody_egress_tx_requests_total")
            .with_description("Total egress transaction creation requests received.")
            .build();

        let processed_total = meter
            .u64_counter("rustody_egress_tx_processed_total")
            .with_description("Total egress transactions processed by casters.")
            .build();

        let stage_duration_seconds = meter
            .f64_histogram("rustody_egress_tx_stage_duration_seconds")
            .with_description("Duration of each egress transaction stage in seconds.")
            .with_boundaries(STAGE_DURATION_BUCKETS.to_vec())
            .build();

        Self {
            requests_total,
            processed_total,
            stage_duration_seconds,
        }
    }

    pub fn record_request(&self, chain_id: &str, status: &str) {
        self.requests_total.add(
            1,
            &[
                KeyValue::new("chain_id", chain_id.to_string()),
                KeyValue::new("status", status.to_string()),
            ],
        );
    }

    pub fn record_processed(&self, chain_id: &str, status: &str, error_type: &str) {
        self.processed_total.add(
            1,
            &[
                KeyValue::new("chain_id", chain_id.to_string()),
                KeyValue::new("status", status.to_string()),
                KeyValue::new("error_type", error_type.to_string()),
            ],
        );
    }

    pub fn record_stage_duration(&self, chain_id: &str, stage: &str, seconds: f64) {
        self.stage_duration_seconds.record(
            seconds,
            &[
                KeyValue::new("chain_id", chain_id.to_string()),
                KeyValue::new("stage", stage.to_string()),
            ],
        );
    }
}
