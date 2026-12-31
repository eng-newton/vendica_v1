mod db;
mod mpesa;
mod protocol;
mod serial_io;
mod sync;

use axum::{
    extract::{Json, State},
    http::StatusCode,
    routing::{get, post},
    Router,
};
use db::{enqueue_outbox, hash_password, init_db};
use mpesa::{consume_gsm_payment, MpesaCoordinator};
use serde::{Deserialize, Serialize};
use serial_io::{spawn_serial_bridge, SerialBridge};
use sqlx::SqlitePool;
use std::net::SocketAddr;
use sync::spawn_cloud_sync;
use uuid::Uuid;

#[derive(Clone)]
struct AppState {
    db: SqlitePool,
    serial: SerialBridge,
    mpesa: MpesaCoordinator,
    stk_endpoint: String,
    machine_id: String,
}

#[derive(Deserialize)]
struct RegisterWalletReq {
    rfid_uid: String,
    student_name: String,
    password: String,
    initial_balance_kes: Option<i64>,
}

#[derive(Deserialize)]
struct CheckoutReq {
    slot_code: String,
    method: String, // "rfid_wallet" | "mpesa_stk" | "mpesa_gsm"
    rfid_uid: Option<String>,
    password: Option<String>,
    phone: Option<String>,
    gsm_mpesa_ref: Option<String>,
}

#[derive(Serialize)]
struct CheckoutResp {
    tx_id: String,
    dispensed: bool,
    amount_kes: i64,
    message: String,
}

#[derive(Deserialize)]
struct StkCallbackReq {
    checkout_request_id: String,
    result_code: i32,
}

#[derive(Deserialize)]
struct StockUpdateReq {
    badge_uid: String,
    slot_code: String,
    item_name: String,
    price_kes: i64,
    stock: i64,
    servo_ms: Option<u32>,
}

#[derive(Deserialize)]
struct FaultLogReq {
    badge_uid: String,
    slot_code: Option<String>,
    description: String,
}

#[derive(Deserialize)]
struct PayConfigReq {
    paybill: String,
    till: String,
    account_prefix: String,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .with_env_filter(std::env::var("RUST_LOG").unwrap_or_else(|_| "info".into()))
        .init();

    let db_url = std::env::var("DATABASE_URL").unwrap_or_else(|_| "sqlite:vend_edge.db".into());
    let serial_port = std::env::var("SERIAL_PORT").unwrap_or_else(|_| "/dev/ttyUSB0".into());
    let baud: u32 = std::env::var("SERIAL_BAUD").ok().and_then(|s| s.parse().ok()).unwrap_or(115200);
    let stk_endpoint = std::env::var("STK_ENDPOINT")
        .unwrap_or_else(|_| "https://api.example.com/api/v1/mpesa/stk-push".into());
    let machine_id = std::env::var("MACHINE_ID").unwrap_or_else(|_| "VEND-001".into());
    let cloud_url = std::env::var("CLOUD_URL").unwrap_or_else(|_| "https://api.example.com".into());
    let cloud_api_key = std::env::var("CLOUD_API_KEY").unwrap_or_else(|_| "dev-key".into());

    let db = init_db(&db_url).await?;
    sqlx::query(
        "INSERT OR IGNORE INTO machine_config (id, machine_id, cloud_url, cloud_api_key) VALUES (1, ?1, ?2, ?3)",
    )
    .bind(&machine_id)
    .bind(&cloud_url)
    .bind(&cloud_api_key)
    .execute(&db)
    .await?;

    let serial = spawn_serial_bridge(serial_port, baud, db.clone());
    spawn_cloud_sync(db.clone(), serial.clone());

    let state = AppState {
        db,
        serial,
        mpesa: MpesaCoordinator::new(),
        stk_endpoint,
        machine_id,
    };

    let app = Router::new()
        .route("/api/v1/rfid/latest", get(latest_rfid))
        .route("/api/v1/wallets/register", post(register_wallet))
        .route("/api/v1/checkout", post(checkout))
        .route("/api/v1/mpesa/stk-callback", post(stk_callback))
        .route("/api/v1/staff/stock", post(update_stock))
        .route("/api/v1/staff/fault", post(log_fault))
        .route("/api/v1/staff/pay-config", post(set_pay_config))
        .with_state(state);

    // let addr: SocketAddr = "0.0.0.0:8080".parse()?;
    let bind_addr = std::env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into());
    let addr: SocketAddr = bind_addr.parse()?;
    let listener = tokio::net::TcpListener::bind(addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn latest_rfid(State(state): State<AppState>) -> Json<serde_json::Value> {
    let val = state.serial.latest_rfid.lock().await.clone();
    Json(serde_json::json!({ "latest_rfid": val }))
}

async fn register_wallet(
    State(state): State<AppState>,
    Json(req): Json<RegisterWalletReq>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, String)> {
    let salt = Uuid::new_v4().to_string();
    let pw_hash = hash_password(&req.password, &salt);
    let balance = req.initial_balance_kes.unwrap_or(0);
    let now = chrono::Utc::now().to_rfc3339();

    sqlx::query(
        r#"
        INSERT INTO rfid_wallets (rfid_uid, student_name, balance_kes, password_salt, password_hash, active, updated_at)
        VALUES (?1, ?2, ?3, ?4, ?5, 1, ?6)
        ON CONFLICT(rfid_uid) DO UPDATE SET
            student_name = excluded.student_name,
            password_salt = excluded.password_salt,
            password_hash = excluded.password_hash,
            active = 1,
            updated_at = excluded.updated_at
        "#,
    )
    .bind(&req.rfid_uid)
    .bind(&req.student_name)
    .bind(balance)
    .bind(&salt)
    .bind(&pw_hash)
    .bind(&now)
    .execute(&state.db)
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let _ = enqueue_outbox(
        &state.db,
        "wallet_registered",
        &serde_json::json!({ "rfid_uid": req.rfid_uid, "student_name": req.student_name }).to_string(),
    )
    .await;

    Ok((StatusCode::CREATED, Json(serde_json::json!({ "status": "registered" }))))
}

async fn checkout(
    State(state): State<AppState>,
    Json(req): Json<CheckoutReq>,
) -> Result<Json<CheckoutResp>, (StatusCode, String)> {
    let tx_id = Uuid::new_v4().to_string();
    let now = chrono::Utc::now().to_rfc3339();

    let slot: Option<(String, i64, i64, i64)> = sqlx::query_as(
        "SELECT item_name, price_kes, stock, servo_ms FROM slots WHERE slot_code = ?1",
    )
    .bind(&req.slot_code)
    .fetch_optional(&state.db)
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let (_name, price_kes, stock, servo_ms) =
        slot.ok_or((StatusCode::NOT_FOUND, "slot_not_found".into()))?;
    if stock <= 0 {
        return Err((StatusCode::CONFLICT, "out_of_stock".into()));
    }

    let payer_ref = match req.method.as_str() {
        "rfid_wallet" => {
            let uid = req.rfid_uid.as_deref().ok_or((StatusCode::BAD_REQUEST, "missing_rfid_uid".into()))?;
            let pw = req.password.as_deref().ok_or((StatusCode::BAD_REQUEST, "missing_password".into()))?;

            let wallet: Option<(i64, String, String, i64)> = sqlx::query_as(
                "SELECT balance_kes, password_salt, password_hash, active FROM rfid_wallets WHERE rfid_uid = ?1",
            )
            .bind(uid)
            .fetch_optional(&state.db)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

            let (bal, salt, expected_hash, active) =
                wallet.ok_or((StatusCode::UNAUTHORIZED, "rfid_not_registered".into()))?;
            if active != 1 {
                return Err((StatusCode::FORBIDDEN, "rfid_inactive".into()));
            }
            if hash_password(pw, &salt) != expected_hash {
                return Err((StatusCode::UNAUTHORIZED, "invalid_wallet_password".into()));
            }
            if bal < price_kes {
                return Err((StatusCode::PAYMENT_REQUIRED, "insufficient_balance".into()));
            }

            let mut tx = state.db.begin().await.map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
            sqlx::query("UPDATE rfid_wallets SET balance_kes = balance_kes - ?1 WHERE rfid_uid = ?2")
                .bind(price_kes)
                .bind(uid)
                .execute(&mut *tx)
                .await
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
            tx.commit().await.map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
            uid.to_string()
        }
        "mpesa_stk" => {
            let phone = req.phone.as_deref().ok_or((StatusCode::BAD_REQUEST, "missing_phone".into()))?;
            let paid = state
                .mpesa
                .trigger_stk_and_wait(&state.stk_endpoint, &state.machine_id, &tx_id, phone, price_kes, 90)
                .await
                .map_err(|e| (StatusCode::PAYMENT_REQUIRED, e.to_string()))?;
            if !paid {
                return Err((StatusCode::PAYMENT_REQUIRED, "stk_rejected".into()));
            }
            phone.to_string()
        }
        "mpesa_gsm" => {
            let mpesa_ref = req
                .gsm_mpesa_ref
                .as_deref()
                .ok_or((StatusCode::BAD_REQUEST, "missing_gsm_mpesa_ref".into()))?;
            consume_gsm_payment(&state.db, mpesa_ref, price_kes, &tx_id)
                .await
                .map_err(|e| (StatusCode::PAYMENT_REQUIRED, e.to_string()))?;
            mpesa_ref.to_string()
        }
        _ => return Err((StatusCode::BAD_REQUEST, "invalid_payment_method".into())),
    };

    let outcome = state
        .serial
        .dispense_and_wait(&tx_id, &req.slot_code, servo_ms as u32, 15)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    if outcome.ok {
        let _ = sqlx::query("UPDATE slots SET stock = MAX(stock - 1, 0) WHERE slot_code = ?1")
            .bind(&req.slot_code)
            .execute(&state.db)
            .await;
    } else if req.method == "rfid_wallet" {
        // Refund wallet on hardware jam/timeout
        let _ = sqlx::query("UPDATE rfid_wallets SET balance_kes = balance_kes + ?1 WHERE rfid_uid = ?2")
            .bind(price_kes)
            .bind(&payer_ref)
            .execute(&state.db)
            .await;
    }

    sqlx::query(
        r#"
        INSERT INTO sales (tx_id, slot_code, amount_kes, payment_method, payer_ref, dispensed, failure_reason, created_at)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)
        "#,
    )
    .bind(&tx_id)
    .bind(&req.slot_code)
    .bind(price_kes)
    .bind(&req.method)
    .bind(&payer_ref)
    .bind(if outcome.ok { 1 } else { 0 })
    .bind(&outcome.reason)
    .bind(&now)
    .execute(&state.db)
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let sale_json = serde_json::json!({
        "tx_id": tx_id,
        "slot_code": req.slot_code,
        "amount_kes": price_kes,
        "payment_method": req.method,
        "payer_ref": payer_ref,
        "dispensed": outcome.ok,
        "created_at": now,
    })
    .to_string();
    let _ = enqueue_outbox(&state.db, "sale", &sale_json).await;

    Ok(Json(CheckoutResp {
        tx_id,
        dispensed: outcome.ok,
        amount_kes: price_kes,
        message: if outcome.ok {
            "Dispensed".into()
        } else {
            outcome.reason.unwrap_or_else(|| "dispense_failed".into())
        },
    }))
}

async fn stk_callback(State(state): State<AppState>, Json(req): Json<StkCallbackReq>) -> StatusCode {
    state.mpesa.resolve_stk(&req.checkout_request_id, req.result_code == 0).await;
    StatusCode::OK
}

async fn update_stock(
    State(state): State<AppState>,
    Json(req): Json<StockUpdateReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let staff: Option<(String, i64)> =
        sqlx::query_as("SELECT role, active FROM staff_badges WHERE badge_uid = ?1")
            .bind(&req.badge_uid)
            .fetch_optional(&state.db)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let (role, active) = staff.ok_or((StatusCode::UNAUTHORIZED, "unknown_badge".into()))?;
    if active != 1 || !matches!(role.as_str(), "stocker" | "technician" | "admin") {
        return Err((StatusCode::FORBIDDEN, "unauthorized_badge".into()));
    }

    let now = chrono::Utc::now().to_rfc3339();
    let servo_ms = req.servo_ms.unwrap_or(900);

    sqlx::query(
        r#"
        INSERT INTO slots (slot_code, item_name, price_kes, stock, servo_ms, updated_at)
        VALUES (?1, ?2, ?3, ?4, ?5, ?6)
        ON CONFLICT(slot_code) DO UPDATE SET
            item_name = excluded.item_name,
            price_kes = excluded.price_kes,
            stock = excluded.stock,
            servo_ms = excluded.servo_ms,
            updated_at = excluded.updated_at
        "#,
    )
    .bind(&req.slot_code)
    .bind(&req.item_name)
    .bind(req.price_kes)
    .bind(req.stock)
    .bind(servo_ms as i64)
    .bind(&now)
    .execute(&state.db)
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let payload = serde_json::json!({
        "badge_uid": req.badge_uid,
        "slot_code": req.slot_code,
        "item_name": req.item_name,
        "price_kes": req.price_kes,
        "stock": req.stock,
    })
    .to_string();
    let _ = enqueue_outbox(&state.db, "stock_updated", &payload).await;

    Ok(Json(serde_json::json!({ "status": "stocked" })))
}

async fn log_fault(
    State(state): State<AppState>,
    Json(req): Json<FaultLogReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let staff: Option<(String, i64)> =
        sqlx::query_as("SELECT role, active FROM staff_badges WHERE badge_uid = ?1")
            .bind(&req.badge_uid)
            .fetch_optional(&state.db)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let (role, active) = staff.ok_or((StatusCode::UNAUTHORIZED, "unknown_badge".into()))?;
    if active != 1 || !matches!(role.as_str(), "technician" | "admin") {
        return Err((StatusCode::FORBIDDEN, "technician_badge_required".into()));
    }

    let id = Uuid::new_v4().to_string();
    let now = chrono::Utc::now().to_rfc3339();

    sqlx::query(
        "INSERT INTO fault_logs (id, badge_uid, slot_code, description, resolved, created_at) VALUES (?1, ?2, ?3, ?4, 1, ?5)",
    )
    .bind(&id)
    .bind(&req.badge_uid)
    .bind(&req.slot_code)
    .bind(&req.description)
    .bind(&now)
    .execute(&state.db)
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let payload = serde_json::json!({
        "id": id,
        "badge_uid": req.badge_uid,
        "slot_code": req.slot_code,
        "description": req.description,
        "created_at": now,
    })
    .to_string();
    let _ = enqueue_outbox(&state.db, "fault_logged", &payload).await;

    Ok(Json(serde_json::json!({ "status": "logged", "id": id })))
}

async fn set_pay_config(
    State(state): State<AppState>,
    Json(req): Json<PayConfigReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    sqlx::query(
        "UPDATE machine_config SET paybill = ?1, till = ?2, account_prefix = ?3, config_version = config_version + 1 WHERE id = 1",
    )
    .bind(&req.paybill)
    .bind(&req.till)
    .bind(&req.account_prefix)
    .execute(&state.db)
    .await
    .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

    let _ = state
        .serial
        .send_cmd(&protocol::PiCommand::SetPayConfig {
            paybill: req.paybill,
            till: req.till,
            account_prefix: req.account_prefix,
        })
        .await;

    Ok(Json(serde_json::json!({ "status": "updated" })))
}