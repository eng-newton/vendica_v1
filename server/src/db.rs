use anyhow::Result;
use sha2::{Digest, Sha256};
use sqlx::{sqlite::SqliteConnectOptions, SqlitePool};
use std::str::FromStr;

pub fn hash_password(pin_or_password: &str, salt: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(salt.as_bytes());
    hasher.update(b":");
    hasher.update(pin_or_password.as_bytes());
    format!("{:x}", hasher.finalize())
}

pub async fn init_db(db_url: &str) -> Result<SqlitePool> {
    let opts = SqliteConnectOptions::from_str(db_url)?.create_if_missing(true);
    let pool = SqlitePool::connect_with(opts).await?;

    sqlx::query(
        r#"
        PRAGMA journal_mode = WAL;
        PRAGMA foreign_keys = ON;

        CREATE TABLE IF NOT EXISTS machine_config (
            id INTEGER PRIMARY KEY CHECK (id = 1),
            machine_id TEXT NOT NULL,
            cloud_url TEXT NOT NULL,
            cloud_api_key TEXT NOT NULL,
            paybill TEXT NOT NULL DEFAULT '',
            till TEXT NOT NULL DEFAULT '',
            account_prefix TEXT NOT NULL DEFAULT 'VEND',
            config_version INTEGER NOT NULL DEFAULT 0
        );

        CREATE TABLE IF NOT EXISTS slots (
            slot_code TEXT PRIMARY KEY,
            item_name TEXT NOT NULL,
            price_kes INTEGER NOT NULL,
            stock INTEGER NOT NULL DEFAULT 0,
            servo_ms INTEGER NOT NULL DEFAULT 900,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS rfid_wallets (
            rfid_uid TEXT PRIMARY KEY,
            student_name TEXT NOT NULL,
            balance_kes INTEGER NOT NULL DEFAULT 0,
            password_salt TEXT NOT NULL,
            password_hash TEXT NOT NULL,
            active INTEGER NOT NULL DEFAULT 1,
            updated_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS staff_badges (
            badge_uid TEXT PRIMARY KEY,
            name TEXT NOT NULL,
            role TEXT NOT NULL, -- 'stocker' | 'technician' | 'admin'
            active INTEGER NOT NULL DEFAULT 1
        );

        CREATE TABLE IF NOT EXISTS fault_logs (
            id TEXT PRIMARY KEY,
            badge_uid TEXT NOT NULL,
            slot_code TEXT,
            description TEXT NOT NULL,
            resolved INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS gsm_payments (
            mpesa_ref TEXT PRIMARY KEY,
            amount_kes INTEGER NOT NULL,
            raw_sms TEXT NOT NULL,
            consumed_by_tx TEXT,
            received_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS sales (
            tx_id TEXT PRIMARY KEY,
            slot_code TEXT NOT NULL,
            amount_kes INTEGER NOT NULL,
            payment_method TEXT NOT NULL, -- 'rfid_wallet' | 'mpesa_stk' | 'mpesa_gsm'
            payer_ref TEXT NOT NULL,
            dispensed INTEGER NOT NULL DEFAULT 0,
            failure_reason TEXT,
            created_at TEXT NOT NULL
        );

        CREATE TABLE IF NOT EXISTS outbox (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            event_type TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            synced INTEGER NOT NULL DEFAULT 0,
            attempts INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL
        );
        "#,
    )
    .execute(&pool)
    .await?;

    Ok(pool)
}

pub async fn enqueue_outbox(pool: &SqlitePool, event_type: &str, payload_json: &str) -> Result<()> {
    let now = chrono::Utc::now().to_rfc3339();
    sqlx::query(
        "INSERT INTO outbox (event_type, payload_json, synced, attempts, created_at) VALUES (?1, ?2, 0, 0, ?3)",
    )
    .bind(event_type)
    .bind(payload_json)
    .bind(now)
    .execute(pool)
    .await?;
    Ok(())
}