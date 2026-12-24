use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use std::str::FromStr;
use thiserror::Error;

pub mod balance_worker;
pub mod models;

pub use balance_worker::{spawn_balance_worker, BalanceUpdate};

#[derive(Debug, Error)]
pub enum DbError {
    #[error("Database error: {0}")]
    Sqlx(#[from] sqlx::Error),
    #[error("Migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
}

pub async fn init_db_pool(db_url: &str) -> Result<PgPool, DbError> {
    let connection_options = PgConnectOptions::from_str(db_url)?;

    let pool = PgPoolOptions::new()
        .connect_with(connection_options)
        .await?;
    Ok(pool)
}

pub async fn run_migrations(pool: &PgPool) -> Result<(), DbError> {
    sqlx::migrate!("./migrations").run(pool).await?;
    Ok(())
}

pub async fn run_fixtures(pool: &PgPool) -> Result<(), DbError> {
    let sql = include_str!("../fixtures/01_initial_data.sql");
    use sqlx::Executor;
    pool.execute(sql).await?;
    Ok(())
}

pub async fn is_address_tracked(pool: &PgPool, address_hash: &str) -> Result<bool, DbError> {
    let address_lower = address_hash.to_lowercase();

    let row: Option<(String,)> =
        sqlx::query_as("SELECT address_hash FROM addresses WHERE LOWER(address_hash) = $1")
            .bind(address_lower)
            .fetch_optional(pool)
            .await?;

    Ok(row.is_some())
}

pub async fn get_tracked_addresses_by_network(
    pool: &PgPool,
    network_id: &str,
) -> Result<std::collections::HashSet<String>, DbError> {
    let rows: Vec<(String,)> =
        sqlx::query_as("SELECT LOWER(address_hash) FROM addresses WHERE network_id = $1")
            .bind(network_id)
            .fetch_all(pool)
            .await?;

    Ok(rows.into_iter().map(|(addr,)| addr).collect())
}

pub async fn get_tracked_addresses_map_by_network(
    pool: &PgPool,
    network_id: &str,
) -> Result<std::collections::HashMap<String, uuid::Uuid>, DbError> {
    let rows: Vec<(String, uuid::Uuid)> =
        sqlx::query_as("SELECT LOWER(address_hash), id FROM addresses WHERE network_id = $1")
            .bind(network_id)
            .fetch_all(pool)
            .await?;

    Ok(rows.into_iter().collect())
}

pub async fn get_tracked_addresses_map_exact_by_network(
    pool: &PgPool,
    network_id: &str,
) -> Result<std::collections::HashMap<String, uuid::Uuid>, DbError> {
    let rows: Vec<(String, uuid::Uuid)> =
        sqlx::query_as("SELECT address_hash, id FROM addresses WHERE network_id = $1")
            .bind(network_id)
            .fetch_all(pool)
            .await?;

    Ok(rows.into_iter().collect())
}
pub use models::{EgressTransaction, IngressTransaction, Utxo};

pub async fn insert_ingress_transaction<'a, E>(
    executor: E,
    tx: IngressTransaction,
) -> Result<(), sqlx::Error>
where
    E: sqlx::Executor<'a, Database = sqlx::Postgres>,
{
    sqlx::query(
        r#"
        INSERT INTO ingress_transactions (
            id, chain_id, address_id, tx_hash, output_index, amount, asset_id, block_number, status, created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::transaction_status, $10)
        ON CONFLICT (chain_id, tx_hash, address_id, asset_id, output_index) DO NOTHING
        "#,
    )
    .bind(tx.id)
    .bind(tx.chain_id)
    .bind(tx.address_id)
    .bind(tx.tx_hash)
    .bind(tx.output_index)
    .bind(tx.amount)
    .bind(tx.asset_id)
    .bind(tx.block_number)
    .bind(tx.status)
    .bind(tx.created_at)
    .execute(executor)
    .await?;

    Ok(())
}

pub async fn insert_utxo<'a, E>(executor: E, utxo: Utxo) -> Result<(), sqlx::Error>
where
    E: sqlx::Executor<'a, Database = sqlx::Postgres>,
{
    sqlx::query(
        r#"
        INSERT INTO utxos (
            id, chain_id, address_id, tx_hash, vout, amount, script_pubkey,
            block_number, status, is_change, locked_by_tx_id, spent_tx_hash, created_at, updated_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::utxo_status, $10, $11, $12, $13, $14)
        ON CONFLICT (chain_id, tx_hash, vout) DO UPDATE
        SET block_number = COALESCE(utxos.block_number, EXCLUDED.block_number),
            updated_at = NOW()
        WHERE utxos.block_number IS NULL AND EXCLUDED.block_number IS NOT NULL
        "#,
    )
    .bind(utxo.id)
    .bind(utxo.chain_id)
    .bind(utxo.address_id)
    .bind(utxo.tx_hash)
    .bind(utxo.vout)
    .bind(utxo.amount)
    .bind(utxo.script_pubkey)
    .bind(utxo.block_number)
    .bind(utxo.status)
    .bind(utxo.is_change)
    .bind(utxo.locked_by_tx_id)
    .bind(utxo.spent_tx_hash)
    .bind(utxo.created_at)
    .bind(utxo.updated_at)
    .execute(executor)
    .await?;

    Ok(())
}

pub async fn get_pending_utxos_for_finalization(
    pool: &PgPool,
    chain_id: &str,
    best_height: i64,
    min_confirmations: i64,
) -> Result<Vec<Utxo>, sqlx::Error> {
    sqlx::query_as::<_, Utxo>(
        r#"
        SELECT id, chain_id, address_id, tx_hash, vout, amount, script_pubkey,
               block_number, status::text AS status, is_change, locked_by_tx_id, spent_tx_hash,
               created_at, updated_at
        FROM utxos
        WHERE chain_id = $1
          AND status = 'PENDING'::utxo_status
          AND (block_number IS NULL OR ($2 - block_number + 1) >= $3)
        ORDER BY block_number ASC NULLS LAST, created_at ASC
        "#,
    )
    .bind(chain_id)
    .bind(best_height)
    .bind(min_confirmations)
    .fetch_all(pool)
    .await
}

pub async fn confirm_utxo(pool: &PgPool, utxo: &Utxo, asset_id: &str) -> Result<bool, sqlx::Error> {
    transition_pending_utxo_and_ingress(pool, utxo, asset_id, "AVAILABLE", "CONFIRMED").await
}

async fn transition_pending_utxo_and_ingress(
    pool: &PgPool,
    utxo: &Utxo,
    asset_id: &str,
    utxo_status: &str,
    ingress_status: &str,
) -> Result<bool, sqlx::Error> {
    let mut tx = pool.begin().await?;

    let updated = sqlx::query(
        r#"
        UPDATE utxos
        SET status = $2::utxo_status, updated_at = NOW()
        WHERE id = $1 AND status = 'PENDING'::utxo_status
        "#,
    )
    .bind(utxo.id)
    .bind(utxo_status)
    .execute(&mut *tx)
    .await?;

    if updated.rows_affected() != 1 {
        tx.rollback().await?;
        return Ok(false);
    }

    if !utxo.is_change {
        sqlx::query(
            r#"
            UPDATE ingress_transactions
            SET status = $6::transaction_status
            WHERE chain_id = $1 AND tx_hash = $2 AND address_id = $3
              AND asset_id = $4 AND output_index = $5
              AND status = 'PENDING'::transaction_status
            "#,
        )
        .bind(&utxo.chain_id)
        .bind(&utxo.tx_hash)
        .bind(utxo.address_id)
        .bind(asset_id)
        .bind(utxo.vout)
        .bind(ingress_status)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(true)
}

pub async fn mark_utxo_spent(
    pool: &PgPool,
    utxo: &Utxo,
    asset_id: &str,
) -> Result<bool, sqlx::Error> {
    transition_pending_utxo_and_ingress(pool, utxo, asset_id, "SPENT", "CONFIRMED").await
}

pub async fn mark_utxo_dropped(
    pool: &PgPool,
    utxo: &Utxo,
    asset_id: &str,
) -> Result<bool, sqlx::Error> {
    transition_pending_utxo_and_ingress(pool, utxo, asset_id, "DROPPED", "DROPPED").await
}

pub async fn get_egress_change_vouts<'a, E>(
    executor: E,
    chain_id: &str,
    tx_hashes: &[String],
) -> Result<std::collections::HashMap<String, Option<i32>>, sqlx::Error>
where
    E: sqlx::Executor<'a, Database = sqlx::Postgres>,
{
    if tx_hashes.is_empty() {
        return Ok(std::collections::HashMap::new());
    }

    let rows: Vec<(String, Option<i32>)> = sqlx::query_as(
        r#"
        SELECT tx_hash, change_vout
        FROM egress_transactions
        WHERE chain_id = $1 AND tx_hash = ANY($2)
        "#,
    )
    .bind(chain_id)
    .bind(tx_hashes)
    .fetch_all(executor)
    .await?;

    Ok(rows.into_iter().collect())
}

#[derive(Debug, Clone, sqlx::FromRow)]
pub struct AvailableUtxoRow {
    pub id: uuid::Uuid,
    pub tx_hash: String,
    pub vout: i32,
    pub amount: sqlx::types::BigDecimal,
    pub script_pubkey: String,
    pub address_id: uuid::Uuid,
    pub derivation_path: String,
    pub block_number: Option<i64>,
    pub created_at: chrono::NaiveDateTime,
}

pub async fn fetch_available_utxos_for_update<'c>(
    tx: &mut sqlx::Transaction<'c, sqlx::Postgres>,
    tenant_id: uuid::Uuid,
    chain_id: &str,
) -> Result<Vec<AvailableUtxoRow>, sqlx::Error> {
    sqlx::query_as::<_, AvailableUtxoRow>(
        r#"
        SELECT u.id, u.tx_hash, u.vout, u.amount, u.script_pubkey,
               u.address_id, a.derivation_path, u.block_number, u.created_at
        FROM utxos u
        INNER JOIN addresses a ON a.id = u.address_id
        WHERE a.tenant_id = $1
          AND u.chain_id = $2
          AND u.status = 'AVAILABLE'::utxo_status
        ORDER BY u.block_number ASC NULLS LAST, u.created_at ASC, u.id ASC
        FOR UPDATE OF u SKIP LOCKED
        "#,
    )
    .bind(tenant_id)
    .bind(chain_id)
    .fetch_all(&mut **tx)
    .await
}

pub async fn lock_utxos<'c>(
    tx: &mut sqlx::Transaction<'c, sqlx::Postgres>,
    utxo_ids: &[uuid::Uuid],
    egress_tx_id: uuid::Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        UPDATE utxos
        SET status = 'LOCKED'::utxo_status,
            locked_by_tx_id = $2,
            updated_at = NOW()
        WHERE id = ANY($1)
        "#,
    )
    .bind(utxo_ids)
    .bind(egress_tx_id)
    .execute(&mut **tx)
    .await?;

    Ok(())
}

pub async fn mark_egress_failed(
    pool: &PgPool,
    egress_tx_id: uuid::Uuid,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        UPDATE egress_transactions
        SET status = 'FAILED'::transaction_status,
            updated_at = NOW()
        WHERE id = $1
        "#,
    )
    .bind(egress_tx_id)
    .execute(pool)
    .await?;

    Ok(())
}

pub async fn unlock_utxos_for_tx(
    pool: &PgPool,
    egress_tx_id: uuid::Uuid,
    mark_failed: bool,
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;

    sqlx::query(
        r#"
        UPDATE utxos
        SET status = 'AVAILABLE'::utxo_status,
            locked_by_tx_id = NULL,
            updated_at = NOW()
        WHERE locked_by_tx_id = $1 AND status = 'LOCKED'::utxo_status
        "#,
    )
    .bind(egress_tx_id)
    .execute(&mut *tx)
    .await?;

    if mark_failed {
        sqlx::query(
            r#"
            UPDATE egress_transactions
            SET status = 'FAILED'::transaction_status,
                updated_at = NOW()
            WHERE id = $1
            "#,
        )
        .bind(egress_tx_id)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub async fn finalize_utxo_broadcast(
    pool: &PgPool,
    egress_tx_id: uuid::Uuid,
    chain_id: &str,
    txid: &str,
    first_input_address_id: uuid::Uuid,
    fee: u64,
    change_output: Option<(u32, u64, &str)>,
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    let change_vout = change_output.map(|(vout, _, _)| vout as i32);

    sqlx::query(
        r#"
        UPDATE egress_transactions
        SET status = 'PENDING'::transaction_status,
            tx_hash = $2,
            address_id = $3,
            change_vout = $4,
            fee = $5,
            updated_at = NOW()
        WHERE id = $1
        "#,
    )
    .bind(egress_tx_id)
    .bind(txid)
    .bind(first_input_address_id)
    .bind(change_vout)
    .bind(sqlx::types::BigDecimal::from(fee))
    .execute(&mut *tx)
    .await?;

    sqlx::query(
        r#"
        UPDATE utxos
        SET status = 'SPENT'::utxo_status,
            spent_tx_hash = $2,
            updated_at = NOW()
        WHERE locked_by_tx_id = $1
        "#,
    )
    .bind(egress_tx_id)
    .bind(txid)
    .execute(&mut *tx)
    .await?;

    if let Some((vout, amount, script_pubkey)) = change_output {
        sqlx::query(
            r#"
            INSERT INTO utxos (
                id, chain_id, address_id, tx_hash, vout, amount, script_pubkey,
                block_number, status, is_change, locked_by_tx_id, spent_tx_hash, created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, NULL, 'PENDING'::utxo_status, TRUE, NULL, NULL, NOW(), NOW())
            ON CONFLICT (chain_id, tx_hash, vout) DO NOTHING
            "#,
        )
        .bind(uuid::Uuid::new_v4())
        .bind(chain_id)
        .bind(first_input_address_id)
        .bind(txid)
        .bind(vout as i32)
        .bind(sqlx::types::BigDecimal::from(amount))
        .bind(script_pubkey)
        .execute(&mut *tx)
        .await?;
    }

    tx.commit().await?;
    Ok(())
}

pub async fn get_pending_ingress_for_finalization(
    pool: &PgPool,
    chain_id: &str,
    max_block_number: i64,
) -> Result<Vec<IngressTransaction>, sqlx::Error> {
    sqlx::query_as::<_, IngressTransaction>(
        r#"
        SELECT id, chain_id, address_id, tx_hash, output_index, amount, asset_id,
               block_number, status::text AS status, created_at
        FROM ingress_transactions
        WHERE chain_id = $1
          AND status = 'PENDING'::transaction_status
          AND block_number IS NOT NULL
          AND block_number <= $2
        ORDER BY block_number ASC, created_at ASC
        "#,
    )
    .bind(chain_id)
    .bind(max_block_number)
    .fetch_all(pool)
    .await
}

pub async fn transition_pending_ingress_status(
    pool: &PgPool,
    id: uuid::Uuid,
    new_status: &str,
) -> Result<bool, sqlx::Error> {
    let res = sqlx::query(
        r#"
        UPDATE ingress_transactions
        SET status = $2::transaction_status
        WHERE id = $1 AND status = 'PENDING'::transaction_status
        "#,
    )
    .bind(id)
    .bind(new_status)
    .execute(pool)
    .await?;

    Ok(res.rows_affected() == 1)
}
