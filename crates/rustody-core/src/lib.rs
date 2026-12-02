use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub mod vault;
pub use vault::{
    coin_type_for_network, derivation_path_for_network, EvmSignedTxData, TronSignedTxData,
    VaultClient, VaultError,
};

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
pub struct EvmTokenTransfer {
    pub hash: String,
    pub token_address: String,
    pub from: String,
    pub to: String,
    pub value: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvmBlockPayload {
    pub block_number: u64,
    pub block_hash: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EvmTxRequestPayload {
    pub id: uuid::Uuid,
    pub chain_id: String,
    pub network_id: String,
    pub asset_contract_address: Option<String>,
    pub from_address: String,
    pub to_address: String,
    pub amount: String,
    pub derivation_path: String,
    pub tenant_id: uuid::Uuid,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UtxoBlockPayload {
    pub block_hash: String,
}

pub fn is_dogecoin(chain_id: &str) -> bool {
    const DOGECOIN_CHAIN_IDS: &[&str] = &["doge", "doge-testnet", "dogecoin", "dogecoin-testnet"];
    let id_lower = chain_id.to_ascii_lowercase();
    DOGECOIN_CHAIN_IDS.iter().any(|&c| c == id_lower) || id_lower.starts_with("doge")
}
