use crate::tron::address::{tron_base58_to_bytes21, TronAddressError};
use prost::Message;
use sha2::{Digest, Sha256};
use thiserror::Error;

const TRANSFER_CONTRACT_TYPE: i32 = 1;
const TRIGGER_SMART_CONTRACT_TYPE: i32 = 31;
const TRANSFER_CONTRACT_TYPE_URL: &str = "type.googleapis.com/protocol.TransferContract";
const TRIGGER_SMART_CONTRACT_TYPE_URL: &str = "type.googleapis.com/protocol.TriggerSmartContract";
const TRC20_TRANSFER_SELECTOR: [u8; 4] = [0xa9, 0x05, 0x9c, 0xbb];
const TX_EXPIRATION_MS: i64 = 60_000;

#[derive(Debug, Error)]
pub enum TronTxBuildError {
    #[error("Address error: {0}")]
    Address(#[from] TronAddressError),
    #[error("Invalid hex: {0}")]
    Hex(#[from] hex::FromHexError),
    #[error("Invalid ref block ID length: expected 32 bytes, got {0}")]
    InvalidRefBlockId(usize),
    #[error("Invalid TRC-20 amount length: exceeds 32 bytes")]
    AmountOverflow,
    #[error("Invalid signature length: expected 65 bytes, got {0}")]
    InvalidSignatureLength(usize),
}

#[derive(Clone, PartialEq, Message)]
pub struct TransferContract {
    #[prost(bytes = "vec", tag = "1")]
    pub owner_address: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub to_address: Vec<u8>,
    #[prost(int64, tag = "3")]
    pub amount: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct TriggerSmartContract {
    #[prost(bytes = "vec", tag = "1")]
    pub owner_address: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub contract_address: Vec<u8>,
    #[prost(int64, tag = "3")]
    pub call_value: i64,
    #[prost(bytes = "vec", tag = "4")]
    pub data: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct ProtoAny {
    #[prost(string, tag = "1")]
    pub type_url: String,
    #[prost(bytes = "vec", tag = "2")]
    pub value: Vec<u8>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TransactionContract {
    #[prost(int32, tag = "1")]
    pub r#type: i32,
    #[prost(message, optional, tag = "2")]
    pub parameter: Option<ProtoAny>,
}

#[derive(Clone, PartialEq, Message)]
pub struct TransactionRaw {
    #[prost(bytes = "vec", tag = "1")]
    pub ref_block_bytes: Vec<u8>,
    #[prost(bytes = "vec", tag = "4")]
    pub ref_block_hash: Vec<u8>,
    #[prost(int64, tag = "8")]
    pub expiration: i64,
    #[prost(message, repeated, tag = "11")]
    pub contract: Vec<TransactionContract>,
    #[prost(int64, tag = "14")]
    pub timestamp: i64,
    #[prost(int64, tag = "18")]
    pub fee_limit: i64,
}

#[derive(Clone, PartialEq, Message)]
pub struct ProtoTransaction {
    #[prost(message, optional, tag = "1")]
    pub raw_data: Option<TransactionRaw>,
    #[prost(bytes = "vec", repeated, tag = "2")]
    pub signature: Vec<Vec<u8>>,
}

#[derive(Debug, Clone)]
pub struct BuiltTronTx {
    pub raw: TransactionRaw,
    pub raw_bytes: Vec<u8>,
    pub txid: String,
}

fn tapos_fields(
    ref_block_num: u64,
    ref_block_id_hex: &str,
) -> Result<(Vec<u8>, Vec<u8>), TronTxBuildError> {
    let ref_block_bytes = ref_block_num.to_be_bytes()[6..8].to_vec();
    let clean = ref_block_id_hex
        .trim()
        .strip_prefix("0x")
        .or_else(|| ref_block_id_hex.trim().strip_prefix("0X"))
        .unwrap_or(ref_block_id_hex.trim());
    let id_bytes = hex::decode(clean)?;
    if id_bytes.len() != 32 {
        return Err(TronTxBuildError::InvalidRefBlockId(id_bytes.len()));
    }
    let ref_block_hash = id_bytes[8..16].to_vec();
    Ok((ref_block_bytes, ref_block_hash))
}

fn finalize_raw(
    contract: TransactionContract,
    fee_limit: i64,
    ref_block_num: u64,
    ref_block_id_hex: &str,
    timestamp_ms: i64,
) -> Result<BuiltTronTx, TronTxBuildError> {
    let (ref_block_bytes, ref_block_hash) = tapos_fields(ref_block_num, ref_block_id_hex)?;
    let raw = TransactionRaw {
        ref_block_bytes,
        ref_block_hash,
        expiration: timestamp_ms + TX_EXPIRATION_MS,
        contract: vec![contract],
        timestamp: timestamp_ms,
        fee_limit,
    };

    let raw_bytes = raw.encode_to_vec();
    let txid = hex::encode(Sha256::digest(&raw_bytes));

    Ok(BuiltTronTx {
        raw,
        raw_bytes,
        txid,
    })
}

pub fn encode_trc20_transfer_data(
    to_bytes21: &[u8; 21],
    amount_be: &[u8],
) -> Result<Vec<u8>, TronTxBuildError> {
    if amount_be.len() > 32 {
        return Err(TronTxBuildError::AmountOverflow);
    }

    let mut data = Vec::with_capacity(68);
    data.extend_from_slice(&TRC20_TRANSFER_SELECTOR);
    // Left-pad 20-byte recipient address (without leading 0x41) to 32 bytes
    data.extend_from_slice(&[0u8; 12]);
    data.extend_from_slice(&to_bytes21[1..21]);
    // Left-pad big-endian uint256 amount to 32 bytes
    let pad = 32 - amount_be.len();
    data.resize(data.len() + pad, 0u8);
    data.extend_from_slice(amount_be);
    Ok(data)
}

pub fn build_trx_raw(
    owner_b58: &str,
    to_b58: &str,
    amount_sun: i64,
    ref_block_num: u64,
    ref_block_id_hex: &str,
    timestamp_ms: i64,
) -> Result<BuiltTronTx, TronTxBuildError> {
    let owner = tron_base58_to_bytes21(owner_b58)?;
    let to = tron_base58_to_bytes21(to_b58)?;

    let payload = TransferContract {
        owner_address: owner.to_vec(),
        to_address: to.to_vec(),
        amount: amount_sun,
    };

    let contract = TransactionContract {
        r#type: TRANSFER_CONTRACT_TYPE,
        parameter: Some(ProtoAny {
            type_url: TRANSFER_CONTRACT_TYPE_URL.to_string(),
            value: payload.encode_to_vec(),
        }),
    };

    finalize_raw(contract, 0, ref_block_num, ref_block_id_hex, timestamp_ms)
}

#[allow(clippy::too_many_arguments)]
pub fn build_trc20_raw(
    owner_b58: &str,
    contract_b58: &str,
    to_b58: &str,
    amount_be: &[u8],
    fee_limit_sun: i64,
    ref_block_num: u64,
    ref_block_id_hex: &str,
    timestamp_ms: i64,
) -> Result<BuiltTronTx, TronTxBuildError> {
    let owner = tron_base58_to_bytes21(owner_b58)?;
    let contract_addr = tron_base58_to_bytes21(contract_b58)?;
    let to = tron_base58_to_bytes21(to_b58)?;
    let data = encode_trc20_transfer_data(&to, amount_be)?;

    let payload = TriggerSmartContract {
        owner_address: owner.to_vec(),
        contract_address: contract_addr.to_vec(),
        call_value: 0,
        data,
    };

    let contract = TransactionContract {
        r#type: TRIGGER_SMART_CONTRACT_TYPE,
        parameter: Some(ProtoAny {
            type_url: TRIGGER_SMART_CONTRACT_TYPE_URL.to_string(),
            value: payload.encode_to_vec(),
        }),
    };

    finalize_raw(
        contract,
        fee_limit_sun,
        ref_block_num,
        ref_block_id_hex,
        timestamp_ms,
    )
}

pub fn attach_signature_and_encode_hex(
    raw: TransactionRaw,
    signature_hex: &str,
) -> Result<String, TronTxBuildError> {
    let clean = signature_hex
        .trim()
        .strip_prefix("0x")
        .or_else(|| signature_hex.trim().strip_prefix("0X"))
        .unwrap_or(signature_hex.trim());
    let sig_bytes = hex::decode(clean)?;
    if sig_bytes.len() != 65 {
        return Err(TronTxBuildError::InvalidSignatureLength(sig_bytes.len()));
    }

    let signed_tx = ProtoTransaction {
        raw_data: Some(raw),
        signature: vec![sig_bytes],
    };

    Ok(hex::encode(signed_tx.encode_to_vec()))
}
