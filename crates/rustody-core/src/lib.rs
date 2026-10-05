use async_trait::async_trait;
use thiserror::Error;
use serde::{Deserialize, Serialize};

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("Failed to generate address")]
    AddressGenerationFailed,
}

#[async_trait]
pub trait BlockchainProvider {
    async fn generate_address(&self) -> Result<String, CoreError>;
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvmTx {
    pub hash: String,
    pub from: String,
    pub to: Option<String>,
    pub value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvmBlockPayload {
    pub block_number: u64,
    pub block_hash: String,
    pub transactions: Vec<EvmTx>,
}
