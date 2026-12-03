use anyhow::{anyhow, Context, Result};
use reqwest::Client;
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::{json, Value};
use std::env;
use std::time::Duration;
use tracing::warn;
use url::Url;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UtxoBlockFetchMode {
    InlineVerbosity2,
    TxidsWithGetRawTransaction,
}

impl UtxoBlockFetchMode {
    fn for_chain(chain_id: &str) -> Self {
        match chain_id {
            "doge" | "doge-testnet" | "doge-regtest" => Self::TxidsWithGetRawTransaction,
            _ => Self::InlineVerbosity2,
        }
    }
}

#[derive(Debug, Clone)]
pub struct ParsedBlock {
    pub hash: String,
    pub height: Option<i64>,
    pub transactions: Vec<ParsedTx>,
}

#[derive(Debug, Clone)]
pub struct ParsedTx {
    pub txid: String,
    pub vout: Vec<ParsedVout>,
}

#[derive(Debug, Clone)]
pub struct ParsedVout {
    pub value: Decimal,
    pub n: u32,
    pub script_pubkey: String,
    pub addresses: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct GetTxOutResponse {
    pub confirmations: u64,
    #[serde(default)]
    pub coinbase: bool,
    pub bestblock: String,
}

#[derive(Debug, Clone)]
pub enum RawTxLookup {
    Confirmed { confirmations: u64 },
    InMempool,
    NotFound,
}

#[derive(Debug, Deserialize)]
struct RawTxConfirmations {
    #[serde(default)]
    confirmations: Option<u64>,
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
struct RawBlockVerbosity1 {
    hash: String,
    height: Option<i64>,
    tx: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct RawBlockVerbosity2 {
    hash: String,
    height: Option<i64>,
    tx: Vec<RawTx>,
}

#[derive(Debug, Deserialize)]
struct RawTx {
    txid: String,
    vout: Vec<RawVout>,
}

#[derive(Debug, Deserialize)]
struct RawVout {
    value: Decimal,
    n: u32,
    #[serde(rename = "scriptPubKey")]
    script_pub_key: RawScriptPubKey,
}

#[derive(Debug, Deserialize)]
struct RawScriptPubKey {
    #[serde(default)]
    hex: String,
    #[serde(default)]
    address: Option<String>,
    #[serde(default)]
    addresses: Option<Vec<String>>,
}

impl From<RawVout> for ParsedVout {
    fn from(v: RawVout) -> Self {
        let addresses = v.script_pub_key.extract_addresses();
        Self {
            value: v.value,
            n: v.n,
            script_pubkey: v.script_pub_key.hex,
            addresses,
        }
    }
}

impl RawScriptPubKey {
    fn extract_addresses(&self) -> Vec<String> {
        let mut result = Vec::new();
        if let Some(ref addr) = self.address {
            if !addr.is_empty() {
                result.push(addr.clone());
            }
        }
        if let Some(ref addrs) = self.addresses {
            for addr in addrs {
                if !addr.is_empty() && !result.contains(addr) {
                    result.push(addr.clone());
                }
            }
        }
        result
    }
}

pub struct UtxoRpcClient {
    client: Client,
    endpoint: Url,
    credentials: Option<(String, String)>,
    #[allow(dead_code)]
    chain_id: String,
    block_fetch_mode: UtxoBlockFetchMode,
}

impl UtxoRpcClient {
    pub fn new(rpc_url_str: &str, chain_id: &str) -> Result<Self> {
        let mut endpoint =
            Url::parse(rpc_url_str).with_context(|| format!("Invalid RPC URL: {rpc_url_str}"))?;

        let env_prefix = chain_id.to_uppercase().replace('-', "_");
        let env_user = env::var(format!("{}_RPC_USER", env_prefix)).ok();
        let env_pass = env::var(format!("{}_RPC_PASSWORD", env_prefix))
            .or_else(|_| env::var(format!("{}_RPC_PASS", env_prefix)))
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

        let client = Client::builder().timeout(Duration::from_secs(30)).build()?;

        let block_fetch_mode = UtxoBlockFetchMode::for_chain(chain_id);

        Ok(Self {
            client,
            endpoint,
            credentials,
            chain_id: chain_id.to_string(),
            block_fetch_mode,
        })
    }

    async fn send_request_raw<T: for<'de> Deserialize<'de>>(
        &self,
        body: Value,
    ) -> Result<JsonRpcResponse<T>> {
        let mut req = self.client.post(self.endpoint.clone()).json(&body);

        if let Some((ref user, ref pass)) = self.credentials {
            req = req.basic_auth(user, Some(pass));
        }

        let resp = req.send().await.context("Failed to send RPC request")?;
        let status = resp.status();
        if !status.is_success() {
            let error_text = resp.text().await.unwrap_or_default();
            return Err(anyhow!("RPC server returned HTTP {status}: {error_text}"));
        }

        resp.json()
            .await
            .context("Failed to decode JSON-RPC response")
    }

    async fn send_request<T: for<'de> Deserialize<'de>>(&self, body: Value) -> Result<T> {
        let rpc_res: JsonRpcResponse<T> = self.send_request_raw(body).await?;

        if let Some(err) = rpc_res.error {
            return Err(anyhow!("RPC error ({}): {}", err.code, err.message));
        }

        rpc_res
            .result
            .ok_or_else(|| anyhow!("Empty result in RPC response"))
    }

    pub async fn get_block_count(&self) -> Result<u64> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": "rustody-tip",
            "method": "getblockcount",
            "params": []
        });

        self.send_request(body).await
    }

    pub async fn get_tx_out(
        &self,
        txid: &str,
        vout: u32,
        include_mempool: bool,
    ) -> Result<Option<GetTxOutResponse>> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": "rustody-txout",
            "method": "gettxout",
            "params": [txid, vout, include_mempool]
        });

        let rpc_res: JsonRpcResponse<GetTxOutResponse> = self.send_request_raw(body).await?;

        if let Some(err) = rpc_res.error {
            return Err(anyhow!("RPC error ({}): {}", err.code, err.message));
        }

        Ok(rpc_res.result)
    }

    pub async fn lookup_raw_transaction(&self, txid: &str) -> Result<RawTxLookup> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": "rustody-rawtx",
            "method": "getrawtransaction",
            "params": [txid, true]
        });

        let rpc_res: JsonRpcResponse<RawTxConfirmations> = self.send_request_raw(body).await?;

        if let Some(err) = rpc_res.error {
            if err.code == -5 {
                return Ok(RawTxLookup::NotFound);
            }
            return Err(anyhow!("RPC error ({}): {}", err.code, err.message));
        }

        match rpc_res.result {
            Some(tx) => match tx.confirmations {
                Some(confirmations) if confirmations > 0 => {
                    Ok(RawTxLookup::Confirmed { confirmations })
                }
                _ => Ok(RawTxLookup::InMempool),
            },
            None => Ok(RawTxLookup::NotFound),
        }
    }

    pub async fn fetch_block(&self, block_hash: &str) -> Result<ParsedBlock> {
        match self.block_fetch_mode {
            UtxoBlockFetchMode::InlineVerbosity2 => self.fetch_block_verbosity2(block_hash).await,
            UtxoBlockFetchMode::TxidsWithGetRawTransaction => {
                self.fetch_block_via_raw_txs(block_hash).await
            }
        }
    }

    async fn fetch_block_verbosity2(&self, block_hash: &str) -> Result<ParsedBlock> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": "rustody-btc",
            "method": "getblock",
            "params": [block_hash, 2]
        });

        let raw_block: RawBlockVerbosity2 = self.send_request(body).await?;

        let transactions = raw_block
            .tx
            .into_iter()
            .map(|tx| ParsedTx {
                txid: tx.txid,
                vout: tx.vout.into_iter().map(ParsedVout::from).collect(),
            })
            .collect();

        Ok(ParsedBlock {
            hash: raw_block.hash,
            height: raw_block.height,
            transactions,
        })
    }

    async fn fetch_block_via_raw_txs(&self, block_hash: &str) -> Result<ParsedBlock> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": "rustody-doge",
            "method": "getblock",
            "params": [block_hash, true]
        });

        let raw_block: RawBlockVerbosity1 = self.send_request(body).await?;
        let txids = raw_block.tx;

        let mut transactions = Vec::with_capacity(txids.len());

        for chunk in txids.chunks(50) {
            match self.fetch_raw_transactions_batch(chunk).await {
                Ok(mut txs) => transactions.append(&mut txs),
                Err(e) => {
                    warn!(error = %e, "Batch getrawtransaction failed, falling back to individual calls");
                    for txid in chunk {
                        let tx = self.fetch_single_raw_transaction(txid).await?;
                        transactions.push(tx);
                    }
                }
            }
        }

        Ok(ParsedBlock {
            hash: raw_block.hash,
            height: raw_block.height,
            transactions,
        })
    }

    async fn fetch_single_raw_transaction(&self, txid: &str) -> Result<ParsedTx> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": "rustody-doge-tx",
            "method": "getrawtransaction",
            "params": [txid, true]
        });

        let raw_tx: RawTx = self.send_request(body).await?;
        Ok(ParsedTx {
            txid: raw_tx.txid,
            vout: raw_tx.vout.into_iter().map(ParsedVout::from).collect(),
        })
    }

    async fn fetch_raw_transactions_batch(&self, txids: &[String]) -> Result<Vec<ParsedTx>> {
        let batch_requests: Vec<Value> = txids
            .iter()
            .enumerate()
            .map(|(idx, txid)| {
                json!({
                    "jsonrpc": "2.0",
                    "id": idx,
                    "method": "getrawtransaction",
                    "params": [txid, true]
                })
            })
            .collect();

        let mut req = self
            .client
            .post(self.endpoint.clone())
            .json(&batch_requests);
        if let Some((ref user, ref pass)) = self.credentials {
            req = req.basic_auth(user, Some(pass));
        }

        let resp = req.send().await.context("Batch request failed")?;
        let status = resp.status();
        if !status.is_success() {
            return Err(anyhow!("Batch request returned HTTP {status}"));
        }

        let responses: Vec<JsonRpcResponse<RawTx>> = resp.json().await?;

        let mut results = Vec::with_capacity(responses.len());
        for res in responses {
            if let Some(raw_tx) = res.result {
                results.push(ParsedTx {
                    txid: raw_tx.txid,
                    vout: raw_tx.vout.into_iter().map(ParsedVout::from).collect(),
                });
            } else if let Some(err) = res.error {
                return Err(anyhow!(
                    "Batch tx item error ({}): {}",
                    err.code,
                    err.message
                ));
            }
        }

        Ok(results)
    }
}
