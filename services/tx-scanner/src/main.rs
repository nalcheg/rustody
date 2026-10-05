use anyhow::Result;
use std::time::Duration;

#[tokio::main]
async fn main() -> Result<()> {
    println!("Starting tx-scanner service...");
    
    loop {
        tokio::time::sleep(Duration::from_secs(5)).await;
    }
}
