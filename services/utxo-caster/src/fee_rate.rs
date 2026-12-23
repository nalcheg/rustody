use crate::rpc::{RpcError, UtxoCasterRpcClient};
use anyhow::{Context, Result};
use async_trait::async_trait;
use std::env;
use std::sync::Arc;
use thiserror::Error;
use tracing::warn;

#[derive(Debug, Error)]
pub enum FeeRateError {
    #[error("Failed to fetch fee rate from node RPC: {0}")]
    Rpc(#[from] RpcError),
    #[error("Node RPC did not return a fee rate estimate")]
    Unavailable,
}

#[async_trait]
pub trait FeeRateProvider: Send + Sync {
    async fn get_fee_rate_sat_per_vb(&self) -> Result<u64, FeeRateError>;
}

pub struct StaticFeeRateProvider {
    rate_sat_per_vb: u64,
}

impl StaticFeeRateProvider {
    pub fn new(rate_sat_per_vb: u64) -> Self {
        Self { rate_sat_per_vb }
    }
}

#[async_trait]
impl FeeRateProvider for StaticFeeRateProvider {
    async fn get_fee_rate_sat_per_vb(&self) -> Result<u64, FeeRateError> {
        Ok(self.rate_sat_per_vb)
    }
}

pub struct NodeRpcFeeRateProvider {
    rpc_client: UtxoCasterRpcClient,
    conf_target: u32,
    min_floor_sat_per_vb: u64,
}

impl NodeRpcFeeRateProvider {
    pub fn new(
        rpc_client: UtxoCasterRpcClient,
        conf_target: u32,
        min_floor_sat_per_vb: u64,
    ) -> Self {
        Self {
            rpc_client,
            conf_target,
            min_floor_sat_per_vb,
        }
    }
}

#[async_trait]
impl FeeRateProvider for NodeRpcFeeRateProvider {
    async fn get_fee_rate_sat_per_vb(&self) -> Result<u64, FeeRateError> {
        match self.rpc_client.estimate_smart_fee(self.conf_target).await {
            Ok(Some(feerate_per_kb)) if feerate_per_kb > 0.0 => {
                // Convert coin/kB to base_units/vB: ceil(feerate * 1e8 / 1000)
                let sat_per_vb = (feerate_per_kb * 100_000.0).ceil() as u64;
                Ok(sat_per_vb.max(self.min_floor_sat_per_vb))
            }
            Ok(_) => Err(FeeRateError::Unavailable),
            Err(e) => {
                warn!(error = %e, "estimatesmartfee failed");
                Err(FeeRateError::Rpc(e))
            }
        }
    }
}

pub fn create_fee_rate_provider(
    chain_id: &str,
    rpc_client: UtxoCasterRpcClient,
) -> Result<Arc<dyn FeeRateProvider>> {
    let env_prefix = chain_id.to_uppercase().replace('-', "_");
    let primary_key = format!("{env_prefix}_FEE_RATE");

    if let Ok(val) = env::var(&primary_key) {
        let rate = val
            .trim()
            .parse::<u64>()
            .with_context(|| format!("Invalid u64 value for {primary_key}: {val}"))?;
        return Ok(Arc::new(StaticFeeRateProvider::new(rate.max(1))));
    }

    if let Ok(val) = env::var("UTXO_FEE_RATE") {
        let rate = val
            .trim()
            .parse::<u64>()
            .with_context(|| format!("Invalid u64 value for UTXO_FEE_RATE: {val}"))?;
        return Ok(Arc::new(StaticFeeRateProvider::new(rate.max(1))));
    }

    Ok(Arc::new(NodeRpcFeeRateProvider::new(rpc_client, 6, 1)))
}
