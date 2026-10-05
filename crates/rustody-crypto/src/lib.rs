use zeroize::Zeroize;

/// Wrapper around a private key to ensure it is zeroized on drop.
/// This prevents sensitive data from lingering in memory.
#[derive(Debug, Zeroize)]
#[zeroize(drop)]
pub struct PrivateKeyWrapper {
    key_material: Vec<u8>,
}

impl PrivateKeyWrapper {
    /// Creates a new PrivateKeyWrapper.
    pub fn new(key_material: Vec<u8>) -> Self {
        Self { key_material }
    }
}
