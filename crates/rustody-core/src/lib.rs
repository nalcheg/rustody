use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub mod vault;
pub use vault::{
    coin_type_for_network, derivation_path_for_network, EvmSignedTxData, TronSignedTxData,
    UtxoSignInput, UtxoSignedTxData, VaultClient, VaultError,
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
    pub log_index: u64,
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

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TronBlockPayload {
    pub block_number: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TronTxRequestPayload {
    pub id: uuid::Uuid,
    pub tenant_id: uuid::Uuid,
    pub chain_id: String,
    pub network_id: String,
    pub asset_id: String,
    pub contract_address: Option<String>,
    pub from_address: String,
    pub derivation_path: String,
    pub to_address: String,
    pub amount: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UtxoTxRequestPayload {
    pub id: uuid::Uuid,
    pub tenant_id: uuid::Uuid,
    pub chain_id: String,
    pub network_id: String,
    pub asset_id: String,
    pub to_address: String,
    pub amount: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UtxoScriptType {
    SegWitV0,
    LegacyP2PKH,
}

pub fn utxo_script_type_for_chain(chain_id: &str) -> Option<UtxoScriptType> {
    match chain_id {
        "btc" | "btc-testnet3" | "btc-testnet4" | "btc-regtest" | "ltc" | "ltc-testnet"
        | "ltc-regtest" => Some(UtxoScriptType::SegWitV0),
        "doge" | "doge-testnet" | "doge-regtest" => Some(UtxoScriptType::LegacyP2PKH),
        _ => None,
    }
}

pub fn is_utxo_chain(chain_id: &str) -> bool {
    utxo_script_type_for_chain(chain_id).is_some()
}

pub fn default_dust_limit_for_chain(chain_id: &str) -> Option<u64> {
    match utxo_script_type_for_chain(chain_id)? {
        UtxoScriptType::SegWitV0 => Some(546),
        UtxoScriptType::LegacyP2PKH => Some(100_000),
    }
}
