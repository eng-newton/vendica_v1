use crate::protocol::{parse_mpesa_sms, McuEvent, PiCommand};
use anyhow::Result;
use sqlx::SqlitePool;
use std::{collections::HashMap, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, WriteHalf},
    sync::{mpsc, oneshot, Mutex},
};
use tokio_serial::{SerialPortBuilderExt, SerialStream};
use tracing::{error, info, warn};

#[derive(Debug, Clone)]
pub struct DispenseOutcome {
    pub ok: bool,
    pub reason: Option<String>,
}

#[derive(Clone)]
pub struct SerialBridge {
    pub tx: mpsc::Sender<String>,
    pub pending_dispenses: Arc<Mutex<HashMap<String, oneshot::Sender<DispenseOutcome>>>>,
    pub latest_rfid: Arc<Mutex<Option<(String, String)>>>, // (uid, timestamp)
    pub connected: Arc<Mutex<bool>>,
}

impl SerialBridge {
    pub async fn send_cmd(&self, cmd: &PiCommand) -> Result<()> {
        let mut line = serde_json::to_string(cmd)?;
        line.push('\n');
        self.tx.send(line).await?;
        Ok(())
    }

    pub async fn dispense_and_wait(
        &self,
        tx_id: &str,
        slot: &str,
        servo_ms: u32,
        timeout_secs: u64,
    ) -> Result<DispenseOutcome> {
        let (resp_tx, resp_rx) = oneshot::channel();
        {
            let mut map = self.pending_dispenses.lock().await;
            map.insert(tx_id.to_string(), resp_tx);
        }

        self.send_cmd(&PiCommand::Dispense {
            tx_id: tx_id.to_string(),
            slot: slot.to_string(),
            servo_ms,
        })
        .await?;

        match tokio::time::timeout(Duration::from_secs(timeout_secs), resp_rx).await {
            Ok(Ok(outcome)) => Ok(outcome),
            Ok(Err(_)) => Ok(DispenseOutcome {
                ok: false,
                reason: Some("mcu_channel_closed".into()),
            }),
            Err(_) => {
                self.pending_dispenses.lock().await.remove(tx_id);
                Ok(DispenseOutcome {
                    ok: false,
                    reason: Some("dispense_timeout".into()),
                })
            }
        }
    }

    pub async fn is_connected(&self) -> bool {
        *self.connected.lock().await
    }
}

pub fn spawn_serial_bridge(port_path: String, baud: u32, db: SqlitePool) -> SerialBridge {
    let (out_tx, mut out_rx) = mpsc::channel::<String>(256);
    let pending_dispenses = Arc::new(Mutex::new(HashMap::new()));
    let latest_rfid = Arc::new(Mutex::new(None));
    let connected = Arc::new(Mutex::new(false));

    // Shared active serial writer replaced on every reconnect.
    let active_writer: Arc<Mutex<Option<WriteHalf<SerialStream>>>> = Arc::new(Mutex::new(None));

    let bridge = SerialBridge {
        tx: out_tx.clone(),
        pending_dispenses: pending_dispenses.clone(),
        latest_rfid: latest_rfid.clone(),
        connected: connected.clone(),
    };

    // Dedicated writer task: never aborted, never holds a lock across reconnects.
    let writer_slot = active_writer.clone();
    tokio::spawn(async move {
        while let Some(frame) = out_rx.recv().await {
            let mut guard = writer_slot.lock().await;
            if let Some(writer) = guard.as_mut() {
                if let Err(e) = writer.write_all(frame.as_bytes()).await {
                    error!(error = %e, "Serial write failed; dropping active writer");
                    *guard = None;
                }
            } else {
                warn!("Dropping outbound MCU frame because serial port is disconnected");
            }
        }
    });

    // Reader + reconnect supervisor task.
    let reader_writer_slot = active_writer;
    let reader_tx = out_tx;

    tokio::spawn(async move {
        loop {
            match tokio_serial::new(&port_path, baud).open_native_async() {
                Ok(port) => {
                    info!(port = %port_path, baud, "Connected to MCU serial");
                    let (reader_half, writer_half) = tokio::io::split(port);

                    {
                        let mut guard = reader_writer_slot.lock().await;
                        *guard = Some(writer_half);
                    }
                    *connected.lock().await = true;

                    let mut lines = BufReader::new(reader_half).lines();
                    while let Ok(Some(line)) = lines.next_line().await {
                        let trimmed = line.trim();
                        if trimmed.is_empty() {
                            continue;
                        }

                        match serde_json::from_str::<McuEvent>(trimmed) {
                            Ok(McuEvent::RfidScanned { uid, .. }) => {
                                handle_rfid_scanned(&db, &latest_rfid, &reader_tx, uid).await;
                            }
                            Ok(McuEvent::DispenseResult { tx_id, ok, reason, .. }) => {
                                if let Some(ch) = pending_dispenses.lock().await.remove(&tx_id) {
                                    let _ = ch.send(DispenseOutcome { ok, reason });
                                }
                            }
                            Ok(McuEvent::GsmSms { body, .. }) => {
                                handle_gsm_sms(&db, body).await;
                            }
                            Ok(McuEvent::Heartbeat { fw, temp_c }) => {
                                let payload =
                                    serde_json::json!({ "fw": fw, "temp_c": temp_c }).to_string();
                                let _ = crate::db::enqueue_outbox(&db, "heartbeat", &payload).await;
                            }
                            Err(e) => warn!(raw = trimmed, error = %e, "Invalid MCU JSON frame"),
                        }
                    }

                    *connected.lock().await = false;
                    {
                        let mut guard = reader_writer_slot.lock().await;
                        *guard = None;
                    }
                    warn!(port = %port_path, "MCU serial disconnected; reconnecting in 3s");
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
                Err(e) => {
                    *connected.lock().await = false;
                    warn!(port = %port_path, error = %e, "MCU serial unavailable, retrying in 3s");
                    tokio::time::sleep(Duration::from_secs(3)).await;
                }
            }
        }
    });

    bridge
}

async fn handle_rfid_scanned(
    db: &SqlitePool,
    latest_rfid: &Arc<Mutex<Option<(String, String)>>>,
    out_tx: &mpsc::Sender<String>,
    uid: String,
) {
    let now = chrono::Utc::now().to_rfc3339();
    *latest_rfid.lock().await = Some((uid.clone(), now));

    let wallet = sqlx::query_as::<_, (String, i32)>(
        "SELECT student_name, active FROM rfid_wallets WHERE rfid_uid = ?1",
    )
    .bind(&uid)
    .fetch_optional(db)
    .await
    .ok()
    .flatten();

    let (registered, masked) = match wallet {
        Some((name, active)) if active == 1 => {
            let prefix: String = name.chars().take(2).collect();
            (true, Some(format!("{prefix}***")))
        }
        _ => (false, None),
    };

    let cmd = PiCommand::RfidStatus {
        uid,
        registered,
        requires_password: registered,
        masked_holder: masked,
    };

    if let Ok(mut frame) = serde_json::to_string(&cmd) {
        frame.push('\n');
        let _ = out_tx.try_send(frame);
    }
}

async fn handle_gsm_sms(db: &SqlitePool, body: String) {
    let Some(sms) = parse_mpesa_sms(&body) else {
        warn!("Ignored GSM SMS that did not match M-Pesa format");
        return;
    };

    let now = chrono::Utc::now().to_rfc3339();
    let res = sqlx::query(
        "INSERT OR IGNORE INTO gsm_payments (mpesa_ref, amount_kes, raw_sms, received_at) VALUES (?1, ?2, ?3, ?4)",
    )
    .bind(&sms.reference)
    .bind(sms.amount_kes)
    .bind(&body)
    .bind(now)
    .execute(db)
    .await;

    match res {
        Ok(_) => {
            info!(
                ref_code = %sms.reference,
                amount = sms.amount_kes,
                "Recorded GSM M-Pesa SMS"
            );
        }
        Err(e) => error!(error = %e, "Failed to persist GSM M-Pesa SMS"),
    }
}