mod caster;

use alloy::providers::{Provider, ProviderBuilder};
use anyhow::{Context, Result};
use async_nats::jetstream::{
    self,
    consumer::{pull::Config as ConsumerConfig, Consumer},
};
use caster::TxCaster;
use dotenvy::dotenv;
use futures::StreamExt;
use rustody_core::VaultClient;
use rustody_db::init_db_pool;
use rustody_telemetry::{global, init_telemetry, EgressTxMetrics, TelemetryConfig};
use std::env;
use std::time::Duration;
use tracing::{error, info};

#[tokio::main]
async fn main() -> Result<()> {
    dotenv().ok();

    let cfg = Config::from_env()?;
    let telemetry = init_telemetry(TelemetryConfig {
        service_name: "evm-caster".to_string(),
        chain_id: cfg.chain_id.clone(),
    })?;
    let metrics = EgressTxMetrics::new(&global::meter("evm-caster"));

    let pool = init_db_pool(&cfg.db_url)
        .await
        .context("Failed to init DB pool")?;
    info!("Database pool initialized");

    let vault = VaultClient::from_env();

    info!(url = %cfg.rpc_url, "Connecting to EVM RPC");
    let provider = ProviderBuilder::new().connect(&cfg.rpc_url).await?;

    let chain_id_u64: u64 = provider
        .get_chain_id()
        .await
        .context("Failed to get chain_id from RPC")?;
    info!(chain_id_u64, chain_id = %cfg.chain_id, "Resolved on-chain chain_id");

    let consumer = setup_nats_consumer(&cfg).await?;

    let caster = TxCaster::new(cfg.chain_id, chain_id_u64, pool, provider, vault, metrics);

    let mut messages = consumer.messages().await?;
    let shutdown = shutdown_signal();
    tokio::pin!(shutdown);

    info!("Waiting for EVM egress transaction requests");
    loop {
        tokio::select! {
            _ = &mut shutdown => {
                info!("Shutdown signal received, flushing telemetry");
                break;
            }
            maybe_msg = messages.next() => {
                let Some(msg_result) = maybe_msg else {
                    break;
                };

                match msg_result {
                    Ok(msg) => caster.process_message(msg).await,
                    Err(e) => error!(error = %e, "Error reading message from consumer"),
                }
            }
        }
    }

    telemetry.shutdown();
    Ok(())
}

struct Config {
    chain_id: String,
    env_prefix: String,
    rpc_url: String,
    nats_url: String,
    db_url: String,
}

impl Config {
    fn from_env() -> Result<Self> {
        let chain_id = env::args().nth(1).unwrap_or_else(|| {
            eprintln!("Usage: evm-caster <chain_id>");
            std::process::exit(1);
        });

        let env_prefix = chain_id.to_uppercase().replace('-', "_");
        let rpc_env_key = format!("{}_RPC", env_prefix);
        let rpc_url = env::var(&rpc_env_key).with_context(|| format!("{rpc_env_key} must be set"))?;
        let nats_url = env::var("NATS_URL").context("NATS_URL must be set")?;
        let db_url = env::var("DATABASE_URL").context("DATABASE_URL must be set")?;

        Ok(Self {
            chain_id,
            env_prefix,
            rpc_url,
            nats_url,
            db_url,
        })
    }
}

async fn setup_nats_consumer(cfg: &Config) -> Result<Consumer<ConsumerConfig>> {
    info!("Connecting to NATS");
    let nats_client = async_nats::connect(&cfg.nats_url).await?;
    let jetstream = jetstream::new(nats_client);

    let stream_name = format!("EVM_TX_REQUEST_{}", cfg.env_prefix);
    let topic = format!("evm.tx.request.{}", cfg.chain_id);

    let stream = jetstream
        .get_or_create_stream(async_nats::jetstream::stream::Config {
            name: stream_name.clone(),
            subjects: vec![topic.clone()],
            max_age: Duration::from_secs(86400),
            ..Default::default()
        })
        .await
        .context("Failed to get or create stream for evm-caster")?;

    let durable_name = format!("evm_caster_{}", cfg.env_prefix);
    let consumer = stream
        .get_or_create_consumer(
            &durable_name,
            ConsumerConfig {
                durable_name: Some(durable_name.clone()),
                filter_subject: topic.clone(),
                ..Default::default()
            },
        )
        .await
        .context("Failed to get or create consumer")?;

    info!(
        stream = %stream_name,
        durable = %durable_name,
        topic = %topic,
        "Pull consumer ready"
    );

    Ok(consumer)
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
}
