use reqwest::{Client, StatusCode};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum VaultError {
    #[error("HTTP transport error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Key already exists")]
    KeyAlreadyExists,
    #[error("Key not found")]
    KeyNotFound,
    #[error("Vault API error ({status}): {message}")]
    Api { status: StatusCode, message: String },
}

#[derive(Debug, Deserialize)]
struct VaultResponse<T> {
    data: T,
}

#[derive(Debug, Deserialize)]
pub struct VaultKeyData {
    pub uuid: String,
    pub label: Option<String>,
    pub created_at: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct VaultAddressData {
    pub address: String,
    pub derivation_path: String,
    pub uuid: String,
}

#[derive(Debug, Deserialize)]
struct VaultErrorResponse {
    #[serde(default)]
    errors: Vec<String>,
}

#[derive(Clone)]
pub struct VaultClient {
    base_url: String,
    token: String,
    client: Client,
}

impl VaultClient {
    pub fn new(base_url: String, token: String) -> Self {
        Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            token,
            client: Client::new(),
        }
    }

    pub fn from_env() -> Self {
        let base_url =
            std::env::var("VAULT_ADDR").unwrap_or_else(|_| "http://127.0.0.1:8200".to_string());
        let token = std::env::var("VAULT_TOKEN")
            .or_else(|_| std::env::var("ROOT_TOKEN"))
            .unwrap_or_else(|_| "root".to_string());
        Self::new(base_url, token)
    }

    async fn post_vault<T: serde::de::DeserializeOwned>(
        &self,
        path: &str,
        body: &serde_json::Value,
    ) -> Result<T, VaultError> {
        let url = format!("{}{}", self.base_url, path);
        let resp = self
            .client
            .post(&url)
            .header("X-Vault-Token", &self.token)
            .json(body)
            .send()
            .await?;

        let status = resp.status();
        let text = resp.text().await?;

        if status.is_success() {
            let data: VaultResponse<T> =
                serde_json::from_str(&text).map_err(|e| VaultError::Api {
                    status,
                    message: format!("Failed to parse response: {}", e),
                })?;
            Ok(data.data)
        } else {
            let error_msg = serde_json::from_str::<VaultErrorResponse>(&text)
                .map(|e| e.errors.join(", "))
                .unwrap_or_else(|_| text);

            if status == StatusCode::BAD_REQUEST && error_msg.contains("already exists") {
                Err(VaultError::KeyAlreadyExists)
            } else if status == StatusCode::BAD_REQUEST && error_msg.contains("key not found") {
                Err(VaultError::KeyNotFound)
            } else {
                Err(VaultError::Api {
                    status,
                    message: error_msg,
                })
            }
        }
    }

    pub async fn create_key(
        &self,
        network_id: &str,
        key_uuid: Uuid,
        label: Option<&str>,
    ) -> Result<VaultKeyData, VaultError> {
        let path = format!("/v1/{}/generate/{}", network_id, key_uuid);
        let body = match label {
            Some(l) => serde_json::json!({ "label": l }),
            None => serde_json::json!({}),
        };
        self.post_vault(&path, &body).await
    }

    pub async fn derive_address(
        &self,
        network_id: &str,
        key_uuid: Uuid,
        derivation_path: &str,
    ) -> Result<VaultAddressData, VaultError> {
        let path = format!("/v1/{}/address/{}", network_id, key_uuid);
        let body = serde_json::json!({
            "derivation_path": derivation_path
        });
        self.post_vault(&path, &body).await
    }

    pub async fn sign_evm_transaction(
        &self,
        network_id: &str,
        key_uuid: Uuid,
        derivation_path: &str,
        unsigned_tx: &str,
    ) -> Result<EvmSignedTxData, VaultError> {
        let path = format!("/v1/{}/sign/{}", network_id, key_uuid);
        let body = serde_json::json!({
            "derivation_path": derivation_path,
            "unsigned_tx": unsigned_tx,
        });
        self.post_vault(&path, &body).await
    }

    pub async fn sign_tron_transaction(
        &self,
        network_id: &str,
        key_uuid: Uuid,
        derivation_path: &str,
        txid: &str,
    ) -> Result<TronSignedTxData, VaultError> {
        let path = format!("/v1/{}/sign/{}", network_id, key_uuid);
        let body = serde_json::json!({
            "derivation_path": derivation_path,
            "txid": txid,
        });
        self.post_vault(&path, &body).await
    }

    pub async fn sign_utxo_transaction(
        &self,
        network_id: &str,
        key_uuid: Uuid,
        unsigned_tx: &str,
        inputs: &[UtxoSignInput],
    ) -> Result<UtxoSignedTxData, VaultError> {
        let path = format!("/v1/{}/sign/{}", network_id, key_uuid);
        let body = serde_json::json!({
            "unsigned_tx": unsigned_tx,
            "inputs": inputs,
        });
        self.post_vault(&path, &body).await
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct UtxoSignInput {
    pub derivation_path: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub amount: Option<i64>,
    pub script_pubkey: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct UtxoSignedTxData {
    pub signed_tx: String,
    pub txid: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct EvmSignedTxData {
    pub signed_tx: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronSignedTxData {
    pub signature: String,
}

pub fn purpose_and_coin_type_for_network(network_id: &str) -> Option<(u32, u32)> {
    match network_id {
        "evm" => Some((44, 60)),
        "tron" => Some((44, 195)),
        "btc" => Some((84, 0)),
        "btc-testnet" | "btc-regtest" => Some((84, 1)),
        "ltc" => Some((84, 2)),
        "ltc-testnet" | "ltc-regtest" => Some((84, 1)),
        "doge" => Some((44, 3)),
        "doge-testnet" | "doge-regtest" => Some((44, 1)),
        _ => None,
    }
}

pub fn coin_type_for_network(network_id: &str) -> Option<u32> {
    purpose_and_coin_type_for_network(network_id).map(|(_, coin_type)| coin_type)
}

pub fn derivation_path_for_network(network_id: &str, index: u32) -> Option<String> {
    purpose_and_coin_type_for_network(network_id)
        .map(|(purpose, coin_type)| format!("m/{}'/{}'/0'/0'/{}'", purpose, coin_type, index))
}
