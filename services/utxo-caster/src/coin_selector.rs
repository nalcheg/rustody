use chrono::{DateTime, Utc};
use rustody_core::UtxoScriptType;
use std::str::FromStr;
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct UtxoCandidate {
    pub id: Uuid,
    pub tx_hash: String,
    pub vout: u32,
    pub amount: u64,
    pub script_pubkey: String,
    pub address_id: Uuid,
    pub derivation_path: String,
    pub block_number: Option<i64>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct SelectionRequest {
    pub target_amount: u64,
    pub fee_rate_sat_per_vb: u64,
    pub script_type: UtxoScriptType,
    pub dust_limit: u64,
}

#[derive(Debug, Clone)]
pub struct SelectionResult {
    pub selected: Vec<UtxoCandidate>,
    pub total_input: u64,
    pub fee: u64,
    pub change_amount: u64,
}

#[derive(Debug, Error)]
pub enum CoinSelectionError {
    #[error("No available UTXO candidates")]
    NoCandidates,
    #[error("Target amount must be greater than zero")]
    InvalidTargetAmount,
    #[error("Insufficient funds: available {available}, required {required}")]
    InsufficientFunds { available: u64, required: u64 },
}

pub fn estimate_vsize(script_type: UtxoScriptType, inputs: usize, outputs: usize) -> u64 {
    let inputs = inputs as u64;
    let outputs = outputs as u64;
    match script_type {
        // 10.5 vB overhead + 68 vB/input + 31 vB/output (computed in half-vbytes with ceiling)
        UtxoScriptType::SegWitV0 => (21 + 136 * inputs + 62 * outputs).div_ceil(2),
        UtxoScriptType::LegacyP2PKH => 10 + 148 * inputs + 34 * outputs,
    }
}

pub trait CoinSelector: Send + Sync {
    fn select(
        &self,
        candidates: &[UtxoCandidate],
        req: &SelectionRequest,
    ) -> Result<SelectionResult, CoinSelectionError>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoinSelectionStrategy {
    OldestFirst,
}

impl FromStr for CoinSelectionStrategy {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.trim().to_ascii_lowercase().as_str() {
            "oldest_first" | "oldest-first" | "fifo" => Ok(Self::OldestFirst),
            other => Err(format!("Unsupported coin selection strategy: {other}")),
        }
    }
}

pub fn create_selector(strategy: CoinSelectionStrategy) -> Box<dyn CoinSelector> {
    match strategy {
        CoinSelectionStrategy::OldestFirst => Box::new(OldestFirstSelector),
    }
}

pub struct OldestFirstSelector;

impl CoinSelector for OldestFirstSelector {
    fn select(
        &self,
        candidates: &[UtxoCandidate],
        req: &SelectionRequest,
    ) -> Result<SelectionResult, CoinSelectionError> {
        if req.target_amount == 0 {
            return Err(CoinSelectionError::InvalidTargetAmount);
        }
        if candidates.is_empty() {
            return Err(CoinSelectionError::NoCandidates);
        }

        let mut sorted = candidates.to_vec();
        sorted.sort_by_key(|u| (u.block_number.unwrap_or(i64::MAX), u.created_at, u.id));

        let mut selected = Vec::new();
        let mut total_input: u64 = 0;

        for utxo in sorted {
            total_input = total_input.saturating_add(utxo.amount);
            selected.push(utxo);

            let fee_with_change = estimate_vsize(req.script_type, selected.len(), 2)
                .saturating_mul(req.fee_rate_sat_per_vb);
            let required_with_change = req.target_amount.saturating_add(fee_with_change);

            if total_input >= required_with_change {
                let raw_change = total_input - required_with_change;
                if raw_change >= req.dust_limit {
                    return Ok(SelectionResult {
                        selected,
                        total_input,
                        fee: fee_with_change,
                        change_amount: raw_change,
                    });
                } else {
                    return Ok(SelectionResult {
                        selected,
                        total_input,
                        fee: total_input - req.target_amount,
                        change_amount: 0,
                    });
                }
            }

            let fee_no_change = estimate_vsize(req.script_type, selected.len(), 1)
                .saturating_mul(req.fee_rate_sat_per_vb);
            let required_no_change = req.target_amount.saturating_add(fee_no_change);

            if total_input >= required_no_change {
                return Ok(SelectionResult {
                    selected,
                    total_input,
                    fee: total_input - req.target_amount,
                    change_amount: 0,
                });
            }
        }

        let required = req.target_amount.saturating_add(
            estimate_vsize(req.script_type, selected.len(), 1)
                .saturating_mul(req.fee_rate_sat_per_vb),
        );

        Err(CoinSelectionError::InsufficientFunds {
            available: total_input,
            required,
        })
    }
}
