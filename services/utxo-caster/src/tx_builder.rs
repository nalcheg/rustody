use crate::coin_selector::UtxoCandidate;
use anyhow::{anyhow, Context, Result};
use bitcoin::{
    absolute::LockTime,
    consensus::encode::serialize_hex,
    opcodes::all::{OP_CHECKSIG, OP_DUP, OP_EQUALVERIFY, OP_HASH160},
    script::{Builder, PushBytesBuf},
    transaction::Version,
    Amount, OutPoint, ScriptBuf, Sequence, Transaction, TxIn, TxOut, Txid, Witness,
};
use rustody_core::UtxoScriptType;
use std::str::FromStr;

pub fn address_to_script_pubkey(chain_id: &str, addr: &str) -> Result<ScriptBuf> {
    let trimmed = addr.trim();
    match chain_id {
        "btc" => segwit_address_to_script(trimmed, "bc"),
        "btc-testnet3" | "btc-testnet4" => segwit_address_to_script(trimmed, "tb"),
        "btc-regtest" => segwit_address_to_script(trimmed, "bcrt"),
        "ltc" => segwit_address_to_script(trimmed, "ltc"),
        "ltc-testnet" => segwit_address_to_script(trimmed, "tltc"),
        "ltc-regtest" => segwit_address_to_script(trimmed, "rltc"),
        "doge" => p2pkh_address_to_script(trimmed, 0x1e),
        "doge-testnet" => p2pkh_address_to_script(trimmed, 0x71),
        "doge-regtest" => p2pkh_address_to_script(trimmed, 0x6f),
        _ => Err(anyhow!("Unsupported UTXO chain_id: {chain_id}")),
    }
}

fn segwit_address_to_script(addr: &str, expected_hrp: &str) -> Result<ScriptBuf> {
    let (hrp, version, program) =
        bech32::segwit::decode(addr).map_err(|e| anyhow!("Invalid Bech32 address: {e}"))?;

    if !hrp.as_str().eq_ignore_ascii_case(expected_hrp) {
        return Err(anyhow!(
            "Address HRP mismatch: expected '{expected_hrp}', got '{}'",
            hrp.as_str()
        ));
    }

    let push_bytes =
        PushBytesBuf::try_from(program).map_err(|_| anyhow!("Invalid witness program length"))?;

    Ok(Builder::new()
        .push_int(version.to_u8() as i64)
        .push_slice(push_bytes)
        .into_script())
}

fn p2pkh_address_to_script(addr: &str, expected_version: u8) -> Result<ScriptBuf> {
    let decoded = bs58::decode(addr)
        .with_check(None)
        .into_vec()
        .map_err(|e| anyhow!("Invalid Base58Check address: {e}"))?;

    if decoded.len() != 21 {
        return Err(anyhow!("Invalid P2PKH decoded length: {}", decoded.len()));
    }
    if decoded[0] != expected_version {
        return Err(anyhow!(
            "Address version byte mismatch: expected 0x{expected_version:02x}, got 0x{:02x}",
            decoded[0]
        ));
    }

    let pubkey_hash: [u8; 20] = decoded[1..21]
        .try_into()
        .map_err(|_| anyhow!("Invalid pubkey hash length"))?;

    Ok(Builder::new()
        .push_opcode(OP_DUP)
        .push_opcode(OP_HASH160)
        .push_slice(pubkey_hash)
        .push_opcode(OP_EQUALVERIFY)
        .push_opcode(OP_CHECKSIG)
        .into_script())
}

pub fn build_unsigned_tx(
    chain_id: &str,
    script_type: UtxoScriptType,
    selected: &[UtxoCandidate],
    to_address: &str,
    target_amount: u64,
    change_amount: u64,
) -> Result<String> {
    if selected.is_empty() {
        return Err(anyhow!("Cannot build transaction with zero inputs"));
    }

    let (version, sequence) = match script_type {
        UtxoScriptType::SegWitV0 => (Version::TWO, Sequence::ENABLE_RBF_NO_LOCKTIME),
        UtxoScriptType::LegacyP2PKH => (Version::ONE, Sequence::MAX),
    };

    let inputs: Vec<TxIn> = selected
        .iter()
        .map(|utxo| {
            let txid = Txid::from_str(&utxo.tx_hash)
                .with_context(|| format!("Invalid input txid: {}", utxo.tx_hash))?;
            Ok(TxIn {
                previous_output: OutPoint {
                    txid,
                    vout: utxo.vout,
                },
                script_sig: ScriptBuf::new(),
                sequence,
                witness: Witness::new(),
            })
        })
        .collect::<Result<Vec<_>>>()?;

    let recipient_script = address_to_script_pubkey(chain_id, to_address)?;
    let mut outputs = vec![TxOut {
        value: Amount::from_sat(target_amount),
        script_pubkey: recipient_script,
    }];

    if change_amount > 0 {
        let change_script_bytes = hex::decode(&selected[0].script_pubkey).with_context(|| {
            format!(
                "Invalid change script_pubkey hex: {}",
                selected[0].script_pubkey
            )
        })?;
        outputs.push(TxOut {
            value: Amount::from_sat(change_amount),
            script_pubkey: ScriptBuf::from_bytes(change_script_bytes),
        });
    }

    let tx = Transaction {
        version,
        lock_time: LockTime::ZERO,
        input: inputs,
        output: outputs,
    };

    Ok(serialize_hex(&tx))
}
