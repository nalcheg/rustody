use reqwest::{Client, StatusCode};
use serde::Deserialize;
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
    pub network: Option<String>,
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

    pub async fn create_key(
        &self,
        network_id: &str,
        key_uuid: Uuid,
        label: Option<&str>,
    ) -> Result<VaultKeyData, VaultError> {
        let url = format!("{}/v1/{}/genkey", self.base_url, network_id);
        let mut body = serde_json::json!({
            "uuid": key_uuid.to_string(),
        });
        if let Some(l) = label {
            body["label"] = serde_json::json!(l);
        }

        let resp = self
            .client
            .post(&url)
            .header("X-Vault-Token", &self.token)
            .json(&body)
            .send()
            .await?;

        let status = resp.status();
        let text = resp.text().await?;

        if status.is_success() {
            let data: VaultResponse<VaultKeyData> =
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
            } else {
                Err(VaultError::Api {
                    status,
                    message: error_msg,
                })
            }
        }
    }

    pub async fn derive_address(
        &self,
        network_id: &str,
        key_uuid: Uuid,
        derivation_path: &str,
    ) -> Result<VaultAddressData, VaultError> {
        let url = format!("{}/v1/{}/address/{}", self.base_url, network_id, key_uuid);
        let body = serde_json::json!({
            "derivation_path": derivation_path
        });

        let resp = self
            .client
            .post(&url)
            .header("X-Vault-Token", &self.token)
            .json(&body)
            .send()
            .await?;

        let status = resp.status();
        let text = resp.text().await?;

        if status.is_success() {
            let data: VaultResponse<VaultAddressData> =
                serde_json::from_str(&text).map_err(|e| VaultError::Api {
                    status,
                    message: format!("Failed to parse response: {}", e),
                })?;
            Ok(data.data)
        } else {
            let error_msg = serde_json::from_str::<VaultErrorResponse>(&text)
                .map(|e| e.errors.join(", "))
                .unwrap_or_else(|_| text);

            if status == StatusCode::BAD_REQUEST && error_msg.contains("key not found") {
                Err(VaultError::KeyNotFound)
            } else {
                Err(VaultError::Api {
                    status,
                    message: error_msg,
                })
            }
        }
    }

    pub async fn sign_evm_transaction(
        &self,
        network_id: &str,
        key_uuid: Uuid,
        derivation_path: &str,
        unsigned_tx: &str,
    ) -> Result<EvmSignedTxData, VaultError> {
        let url = format!("{}/v1/{}/sign/{}", self.base_url, network_id, key_uuid);
        let body = serde_json::json!({
            "derivation_path": derivation_path,
            "unsigned_tx": unsigned_tx,
        });

        let resp = self
            .client
            .post(&url)
            .header("X-Vault-Token", &self.token)
            .json(&body)
            .send()
            .await?;

        let status = resp.status();
        let text = resp.text().await?;

        if status.is_success() {
            let data: VaultResponse<EvmSignedTxData> =
                serde_json::from_str(&text).map_err(|e| VaultError::Api {
                    status,
                    message: format!("Failed to parse response: {}", e),
                })?;
            Ok(data.data)
        } else {
            let error_msg = serde_json::from_str::<VaultErrorResponse>(&text)
                .map(|e| e.errors.join(", "))
                .unwrap_or_else(|_| text);

            if status == StatusCode::BAD_REQUEST && error_msg.contains("key not found") {
                Err(VaultError::KeyNotFound)
            } else {
                Err(VaultError::Api {
                    status,
                    message: error_msg,
                })
            }
        }
    }

    pub async fn sign_tron_transaction(
        &self,
        network_id: &str,
        key_uuid: Uuid,
        derivation_path: &str,
        txid: &str,
    ) -> Result<TronSignedTxData, VaultError> {
        let url = format!("{}/v1/{}/sign/{}", self.base_url, network_id, key_uuid);
        let body = serde_json::json!({
            "derivation_path": derivation_path,
            "txid": txid,
        });

        let resp = self
            .client
            .post(&url)
            .header("X-Vault-Token", &self.token)
            .json(&body)
            .send()
            .await?;

        let status = resp.status();
        let text = resp.text().await?;

        if status.is_success() {
            let data: VaultResponse<TronSignedTxData> =
                serde_json::from_str(&text).map_err(|e| VaultError::Api {
                    status,
                    message: format!("Failed to parse response: {}", e),
                })?;
            Ok(data.data)
        } else {
            let error_msg = serde_json::from_str::<VaultErrorResponse>(&text)
                .map(|e| e.errors.join(", "))
                .unwrap_or_else(|_| text);

            if status == StatusCode::BAD_REQUEST && error_msg.contains("key not found") {
                Err(VaultError::KeyNotFound)
            } else {
                Err(VaultError::Api {
                    status,
                    message: error_msg,
                })
            }
        }
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct EvmSignedTxData {
    pub signed_tx: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronSignedTxData {
    pub signature: String,
}

pub fn coin_type_for_network(network_id: &str) -> Option<u32> {
    match network_id {
        "evm" => Some(60),
        "tron" => Some(195),
        "btc" => Some(0),
        _ => None,
    }
}

pub fn derivation_path_for_network(network_id: &str, index: u32) -> Option<String> {
    coin_type_for_network(network_id)
        .map(|coin_type| format!("m/44'/{}'/0'/0'/{}'", coin_type, index))
}
