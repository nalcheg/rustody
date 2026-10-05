use async_trait::async_trait;
use thiserror::Error;
use serde::{Deserialize, Serialize};

/// Core domain errors for Rustody.
#[derive(Debug, Error)]
pub enum CoreError {
    #[error("Failed to generate address")]
    AddressGenerationFailed,
}

/// Abstract provider for interacting with different blockchains.
#[async_trait]
pub trait BlockchainProvider {
    /// Generates a new address on the underlying blockchain.
    async fn generate_address(&self) -> Result<String, CoreError>;
}

/// Simplified EVM transaction model for NATS.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvmTx {
    pub hash: String,
    pub from: String,
    pub to: Option<String>, // Can be None for contract creation
    pub value: String,
}

/// Block payload model containing simplified transactions.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvmBlockPayload {
    pub block_number: u64,
    pub block_hash: String,
    pub transactions: Vec<EvmTx>,
}
