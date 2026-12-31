use anyhow::{anyhow, Result};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use sqlx::SqlitePool;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::sync::{oneshot, Mutex};

#[derive(Clone)]
pub struct MpesaCoordinator {
    pub http: Client,
    pub stk_callbacks: Arc<Mutex<HashMap<String, oneshot::Sender<bool>>>>,
}

impl MpesaCoordinator {
    pub fn new() -> Self {
        Self {
            http: Client::builder().timeout(Duration::from_secs(15)).build().unwrap(),
            stk_callbacks: Arc::new(Mutex::new(HashMap::new())),
        }
    }

    pub async fn resolve_stk(&self, checkout_request_id: &str, success: bool) {
        if let Some(ch) = self.stk_callbacks.lock().await.remove(checkout_request_id) {
            let _ = ch.send(success);
        }
    }

    pub async fn trigger_stk_and_wait(
        &self,
        stk_endpoint: &str,
        machine_id: &str,
        tx_id: &str,
        phone: &str,
        amount_kes: i64,
        timeout_secs: u64,
    ) -> Result<bool> {
        #[derive(Serialize)]
        struct StkReq<'a> {
            machine_id: &'a str,
            tx_id: &'a str,
            phone: &'a str,
            amount_kes: i64,
        }
        #[derive(Deserialize)]
        struct StkResp {
            checkout_request_id: String,
        }

        let resp: StkResp = self
            .http
            .post(stk_endpoint)
            .json(&StkReq {
                machine_id,
                tx_id,
                phone,
                amount_kes,
            })
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;

        let (tx, rx) = oneshot::channel();
        self.stk_callbacks.lock().await.insert(resp.checkout_request_id.clone(), tx);

        match tokio::time::timeout(Duration::from_secs(timeout_secs), rx).await {
            Ok(Ok(paid)) => Ok(paid),
            _ => {
                self.stk_callbacks.lock().await.remove(&resp.checkout_request_id);
                Err(anyhow!("stk_timeout_or_cancelled"))
            }
        }
    }
}

pub async fn consume_gsm_payment(
    pool: &SqlitePool,
    mpesa_ref: &str,
    expected_amount_kes: i64,
    tx_id: &str,
) -> Result<()> {
    let mut tx = pool.begin().await?;
    let row: Option<(i64, Option<String>)> = sqlx::query_as(
        "SELECT amount_kes, consumed_by_tx FROM gsm_payments WHERE mpesa_ref = ?1",
    )
    .bind(mpesa_ref)
    .fetch_optional(&mut *tx)
    .await?;

    let (amount_kes, consumed) = row.ok_or_else(|| anyhow!("gsm_payment_not_found"))?;
    if consumed.is_some() {
        return Err(anyhow!("gsm_payment_already_used"));
    }
    if amount_kes != expected_amount_kes {
        return Err(anyhow!("amount_mismatch: expected {expected_amount_kes}, got {amount_kes}"));
    }

    sqlx::query("UPDATE gsm_payments SET consumed_by_tx = ?1 WHERE mpesa_ref = ?2")
        .bind(tx_id)
        .bind(mpesa_ref)
        .execute(&mut *tx)
        .await?;

    tx.commit().await?;
    Ok(())
}