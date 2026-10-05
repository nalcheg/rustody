use async_trait::async_trait;
use thiserror::Error;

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
