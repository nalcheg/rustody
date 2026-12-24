use reqwest::Client;
use serde::Deserialize;
use serde_json::{json, Value};
use std::env;
use std::time::Duration;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum TronClientError {
    #[error("Missing required environment variable: {0}")]
    MissingEnv(String),
    #[error("HTTP transport error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("TronGrid API error (HTTP {status}): {body}")]
    Api { status: u16, body: String },
    #[error("Failed to decode TronGrid response: {0}")]
    Decode(String),
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronBlockRef {
    #[serde(rename = "blockID")]
    pub block_id: String,
    pub block_header: TronBlockHeader,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronBlockHeader {
    pub raw_data: TronBlockRawData,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronBlockRawData {
    pub number: u64,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronBlock {
    #[serde(rename = "blockID")]
    pub block_id: Option<String>,
    pub block_header: Option<TronBlockHeader>,
    #[serde(default)]
    pub transactions: Vec<TronTransaction>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronTransaction {
    #[serde(rename = "txID")]
    pub tx_id: String,
    #[serde(default)]
    pub ret: Vec<TronTxRet>,
    pub raw_data: TronTxRawData,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronTxRet {
    #[serde(rename = "contractRet")]
    pub contract_ret: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronTxRawData {
    #[serde(default)]
    pub contract: Vec<TronContract>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronContract {
    #[serde(rename = "type")]
    pub contract_type: String,
    pub parameter: TronContractParameter,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronContractParameter {
    pub value: Value,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronTransactionInfo {
    pub id: String,
    #[serde(default)]
    pub receipt: Option<TronReceipt>,
    #[serde(default)]
    pub log: Vec<TronLog>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronReceipt {
    #[serde(default)]
    pub result: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronLog {
    #[serde(default)]
    pub address: String,
    #[serde(default)]
    pub topics: Vec<String>,
    #[serde(default)]
    pub data: String,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronSolidityTx {
    #[serde(rename = "txID")]
    pub tx_id: String,
    #[serde(default)]
    pub ret: Vec<TronTxRet>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct TronBroadcastResponse {
    #[serde(default)]
    pub result: bool,
    #[serde(default)]
    pub txid: Option<String>,
    #[serde(default)]
    pub code: Option<String>,
    #[serde(default)]
    pub message: Option<String>,
}

impl TronBroadcastResponse {
    pub fn decoded_message(&self) -> Option<String> {
        let msg = self.message.as_deref()?;
        let clean = msg
            .strip_prefix("0x")
            .or_else(|| msg.strip_prefix("0X"))
            .unwrap_or(msg);
        if let Ok(bytes) = hex::decode(clean) {
            if let Ok(text) = String::from_utf8(bytes) {
                return Some(text);
            }
        }
        Some(msg.to_string())
    }
}

#[derive(Clone)]
pub struct TronGridClient {
    base_url: String,
    api_key: Option<String>,
    client: Client,
}

impl TronGridClient {
    pub fn new(base_url: String, api_key: Option<String>) -> Result<Self, TronClientError> {
        let client = Client::builder().timeout(Duration::from_secs(30)).build()?;

        Ok(Self {
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key: api_key.filter(|k| !k.trim().is_empty()),
            client,
        })
    }

    pub fn from_env(chain_id: &str) -> Result<Self, TronClientError> {
        let env_prefix = chain_id.to_uppercase().replace('-', "_");
        let url_key = format!("{env_prefix}_RPC_URL");
        let base_url = env::var(&url_key).map_err(|_| TronClientError::MissingEnv(url_key))?;

        let api_key_env = format!("{env_prefix}_API_KEY");
        let api_key = env::var(&api_key_env)
            .or_else(|_| env::var("TRON_API_KEY"))
            .ok();

        Self::new(base_url, api_key)
    }

    async fn post<T: for<'de> Deserialize<'de>>(
        &self,
        path: &str,
        body: Option<Value>,
    ) -> Result<T, TronClientError> {
        let url = format!("{}{}", self.base_url, path);
        let mut req = self.client.post(&url);

        if let Some(ref key) = self.api_key {
            req = req.header("TRON-PRO-API-KEY", key);
        }

        if let Some(payload) = body {
            req = req.json(&payload);
        }

        let resp = req.send().await?;
        let status = resp.status();
        let text = resp.text().await?;

        if !status.is_success() {
            return Err(TronClientError::Api {
                status: status.as_u16(),
                body: text,
            });
        }

        serde_json::from_str(&text)
            .map_err(|e| TronClientError::Decode(format!("{e} (body: {text})")))
    }

    pub async fn get_now_block(&self) -> Result<TronBlockRef, TronClientError> {
        self.post("/wallet/getnowblock", None).await
    }

    pub async fn get_solidity_now_block(&self) -> Result<TronBlockRef, TronClientError> {
        self.post("/walletsolidity/getnowblock", None).await
    }

    pub async fn get_block_by_num(&self, num: u64) -> Result<TronBlock, TronClientError> {
        self.post("/wallet/getblockbynum", Some(json!({ "num": num })))
            .await
    }

    pub async fn get_transaction_info_by_block_num(
        &self,
        num: u64,
    ) -> Result<Vec<TronTransactionInfo>, TronClientError> {
        self.post(
            "/wallet/gettransactioninfobyblocknum",
            Some(json!({ "num": num })),
        )
        .await
    }

    pub async fn get_solidity_transaction_by_id(
        &self,
        txid: &str,
    ) -> Result<Option<TronSolidityTx>, TronClientError> {
        let value: Value = self
            .post(
                "/walletsolidity/gettransactionbyid",
                Some(json!({ "value": txid })),
            )
            .await?;

        if value.get("txID").is_none() {
            return Ok(None);
        }

        let tx: TronSolidityTx =
            serde_json::from_value(value).map_err(|e| TronClientError::Decode(e.to_string()))?;
        Ok(Some(tx))
    }

    pub async fn broadcast_hex(
        &self,
        signed_tx_hex: &str,
    ) -> Result<TronBroadcastResponse, TronClientError> {
        let clean = signed_tx_hex
            .strip_prefix("0x")
            .or_else(|| signed_tx_hex.strip_prefix("0X"))
            .unwrap_or(signed_tx_hex);
        self.post(
            "/wallet/broadcasthex",
            Some(json!({ "transaction": clean })),
        )
        .await
    }
}
