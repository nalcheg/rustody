use bigdecimal::BigDecimal;
use thiserror::Error;

const TRON_ADDRESS_PREFIX: u8 = 0x41;

#[derive(Debug, Error)]
pub enum TronAddressError {
    #[error("Invalid Base58Check encoding: {0}")]
    InvalidBase58(String),
    #[error("Invalid hex encoding: {0}")]
    InvalidHex(#[from] hex::FromHexError),
    #[error("Invalid TRON address length: expected {expected} bytes, got {actual}")]
    InvalidLength { expected: usize, actual: usize },
    #[error("Invalid TRON address prefix: expected 0x41, got 0x{0:02x}")]
    InvalidPrefix(u8),
}

pub fn validate_tron_address(addr: &str) -> bool {
    tron_base58_to_bytes21(addr).is_ok()
}

pub fn tron_base58_to_bytes21(addr: &str) -> Result<[u8; 21], TronAddressError> {
    let decoded = bs58::decode(addr.trim())
        .with_check(None)
        .into_vec()
        .map_err(|e| TronAddressError::InvalidBase58(e.to_string()))?;

    if decoded.len() != 21 {
        return Err(TronAddressError::InvalidLength {
            expected: 21,
            actual: decoded.len(),
        });
    }
    if decoded[0] != TRON_ADDRESS_PREFIX {
        return Err(TronAddressError::InvalidPrefix(decoded[0]));
    }

    let mut out = [0u8; 21];
    out.copy_from_slice(&decoded);
    Ok(out)
}

pub fn tron_hex41_to_base58(hex41: &str) -> Result<String, TronAddressError> {
    let clean = hex41
        .trim()
        .strip_prefix("0x")
        .or_else(|| hex41.trim().strip_prefix("0X"))
        .unwrap_or(hex41.trim());
    let bytes = hex::decode(clean)?;

    if bytes.len() != 21 {
        return Err(TronAddressError::InvalidLength {
            expected: 21,
            actual: bytes.len(),
        });
    }
    if bytes[0] != TRON_ADDRESS_PREFIX {
        return Err(TronAddressError::InvalidPrefix(bytes[0]));
    }

    Ok(bs58::encode(bytes).with_check().into_string())
}

pub fn tron_hex20_to_base58(hex20: &str) -> Result<String, TronAddressError> {
    let clean = hex20
        .trim()
        .strip_prefix("0x")
        .or_else(|| hex20.trim().strip_prefix("0X"))
        .unwrap_or(hex20.trim());
    let bytes = hex::decode(clean)?;

    if bytes.len() != 20 {
        return Err(TronAddressError::InvalidLength {
            expected: 20,
            actual: bytes.len(),
        });
    }

    let mut full = [0u8; 21];
    full[0] = TRON_ADDRESS_PREFIX;
    full[1..].copy_from_slice(&bytes);

    Ok(bs58::encode(full).with_check().into_string())
}

pub fn parse_u256_hex_to_decimal(hex_str: &str) -> Result<BigDecimal, TronAddressError> {
    let clean = hex_str
        .trim()
        .strip_prefix("0x")
        .or_else(|| hex_str.trim().strip_prefix("0X"))
        .unwrap_or(hex_str.trim());
    if clean.is_empty() {
        return Ok(BigDecimal::from(0));
    }

    let bytes = hex::decode(clean)?;
    let mut acc = BigDecimal::from(0);
    let base = BigDecimal::from(256u32);
    for b in bytes {
        acc = acc * &base + BigDecimal::from(b);
    }
    Ok(acc)
}
