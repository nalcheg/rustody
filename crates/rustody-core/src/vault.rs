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
    pub address: String,
    pub derivation_path: String,
    pub uuid: String,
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
        let base_url = std::env::var("VAULT_ADDR").unwrap_or_else(|_| "http://127.0.0.1:8200".to_string());
        let token = std::env::var("VAULT_TOKEN")
            .or_else(|_| std::env::var("ROOT_TOKEN"))
            .unwrap_or_else(|_| "root".to_string());
        Self::new(base_url, token)
    }

    pub async fn create_key(
        &self,
        network_id: &str,
        key_uuid: Uuid,
        derivation_path: &str,
        label: Option<&str>,
    ) -> Result<VaultKeyData, VaultError> {
        let url = format!("{}/v1/{}/keys/{}", self.base_url, network_id, key_uuid);
        let body = serde_json::json!({
            "derivation_path": derivation_path,
            "label": label.unwrap_or("")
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
            let data: VaultResponse<VaultKeyData> = serde_json::from_str(&text)
                .map_err(|e| VaultError::Api {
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
            let data: VaultResponse<VaultAddressData> = serde_json::from_str(&text)
                .map_err(|e| VaultError::Api {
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

pub fn coin_type_for_network(network_id: &str) -> Option<u32> {
    match network_id {
        "evm" => Some(60),
        "tron" => Some(195),
        "btc" => Some(0),
        _ => None,
    }
}

pub fn derivation_path_for_network(network_id: &str, index: u32) -> Option<String> {
    coin_type_for_network(network_id).map(|coin_type| format!("m/44'/{}'/0'/0'/{}'", coin_type, index))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_derivation_paths() {
        assert_eq!(
            derivation_path_for_network("evm", 0),
            Some("m/44'/60'/0'/0'/0'".to_string())
        );
        assert_eq!(
            derivation_path_for_network("evm", 5),
            Some("m/44'/60'/0'/0'/5'".to_string())
        );
        assert_eq!(
            derivation_path_for_network("tron", 0),
            Some("m/44'/195'/0'/0'/0'".to_string())
        );
        assert_eq!(derivation_path_for_network("unknown", 0), None);
    }
}
