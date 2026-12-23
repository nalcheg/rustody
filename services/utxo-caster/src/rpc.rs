use reqwest::Client;
use serde::Deserialize;
use serde_json::{json, Value};
use std::env;
use std::time::Duration;
use thiserror::Error;
use url::Url;

#[derive(Debug, Error)]
pub enum RpcError {
    #[error("HTTP/network RPC error: {0}")]
    Transient(String),
    #[error("RPC rejected ({code}): {message}")]
    Rejected { code: i64, message: String },
}

#[derive(Debug, Deserialize)]
struct JsonRpcResponse<T> {
    result: Option<T>,
    error: Option<JsonRpcError>,
}

#[derive(Debug, Deserialize)]
struct JsonRpcError {
    code: i64,
    message: String,
}

#[derive(Debug, Deserialize)]
struct EstimateSmartFeeResponse {
    #[serde(default)]
    feerate: Option<f64>,
}

#[derive(Clone)]
pub struct UtxoCasterRpcClient {
    client: Client,
    endpoint: Url,
    credentials: Option<(String, String)>,
}

impl UtxoCasterRpcClient {
    pub fn new(rpc_url_str: &str, chain_id: &str) -> Result<Self, RpcError> {
        let mut endpoint = Url::parse(rpc_url_str)
            .map_err(|e| RpcError::Transient(format!("Invalid RPC URL: {e}")))?;

        let env_prefix = chain_id.to_uppercase().replace('-', "_");
        let env_user = env::var(format!("{env_prefix}_RPC_USER")).ok();
        let env_pass = env::var(format!("{env_prefix}_RPC_PASSWORD"))
            .or_else(|_| env::var(format!("{env_prefix}_RPC_PASS")))
            .ok();

        let username = if !endpoint.username().is_empty() {
            Some(endpoint.username().to_string())
        } else {
            env_user
        };

        let password = endpoint.password().map(|s| s.to_string()).or(env_pass);

        let credentials = match (username, password) {
            (Some(user), Some(pass)) => Some((user, pass)),
            _ => None,
        };

        let _ = endpoint.set_username("");
        let _ = endpoint.set_password(None);

        let client = Client::builder()
            .timeout(Duration::from_secs(30))
            .build()
            .map_err(|e| RpcError::Transient(format!("Failed to build HTTP client: {e}")))?;

        Ok(Self {
            client,
            endpoint,
            credentials,
        })
    }

    async fn send_request<T: for<'de> Deserialize<'de>>(&self, body: Value) -> Result<T, RpcError> {
        let mut req = self.client.post(self.endpoint.clone()).json(&body);

        if let Some((ref user, ref pass)) = self.credentials {
            req = req.basic_auth(user, Some(pass));
        }

        let resp = req
            .send()
            .await
            .map_err(|e| RpcError::Transient(format!("Failed to send RPC request: {e}")))?;

        let status = resp.status();
        if !status.is_success() {
            let text = resp.text().await.unwrap_or_default();
            return Err(RpcError::Transient(format!(
                "RPC server returned HTTP {status}: {text}"
            )));
        }

        let rpc_res: JsonRpcResponse<T> = resp
            .json()
            .await
            .map_err(|e| RpcError::Transient(format!("Failed to decode JSON-RPC response: {e}")))?;

        if let Some(err) = rpc_res.error {
            return Err(RpcError::Rejected {
                code: err.code,
                message: err.message,
            });
        }

        rpc_res
            .result
            .ok_or_else(|| RpcError::Transient("Empty result in RPC response".to_string()))
    }

    pub async fn estimate_smart_fee(&self, conf_target: u32) -> Result<Option<f64>, RpcError> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": "rustody-fee",
            "method": "estimatesmartfee",
            "params": [conf_target]
        });

        let res: EstimateSmartFeeResponse = self.send_request(body).await?;
        Ok(res.feerate)
    }

    pub async fn send_raw_transaction(&self, signed_tx_hex: &str) -> Result<String, RpcError> {
        let clean = signed_tx_hex.strip_prefix("0x").unwrap_or(signed_tx_hex);
        let body = json!({
            "jsonrpc": "2.0",
            "id": "rustody-send",
            "method": "sendrawtransaction",
            "params": [clean]
        });

        self.send_request(body).await
    }
}
