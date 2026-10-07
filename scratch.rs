use alloy::sol;
use alloy::sol_types::SolEvent;

sol! {
    event Transfer(address indexed from, address indexed to, uint256 value);
}

fn main() {
    let _ = Transfer::decode_log(&Default::default(), true);
}
