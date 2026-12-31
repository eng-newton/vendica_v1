use serde::{Deserialize, Serialize};

#[derive(Debug, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum McuEvent {
    RfidScanned {
        uid: String,
        reader: Option<String>,
    },
    DispenseResult {
        tx_id: String,
        slot: String,
        ok: bool,
        reason: Option<String>,
    },
    GsmSms {
        from: String,
        body: String,
    },
    Heartbeat {
        fw: String,
        temp_c: Option<f32>,
    },
}

#[derive(Debug, Serialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum PiCommand {
    RfidStatus {
        uid: String,
        registered: bool,
        requires_password: bool,
        masked_holder: Option<String>,
    },
    Dispense {
        tx_id: String,
        slot: String,
        servo_ms: u32,
    },
    ShowPrompt {
        title: String,
        message: String,
    },
    SetPayConfig {
        paybill: String,
        till: String,
        account_prefix: String,
    },
}

#[derive(Debug, Clone)]
pub struct ParsedMpesaSms {
    pub reference: String,
    pub amount_kes: i64,
    pub payer_phone: Option<String>,
}

/// Parses typical Safaricom M-Pesa confirmation SMS text from GSM modem.
/// Example: "TKL1234567 Confirmed. Ksh120.00 sent to PAYBILL 522522..."
pub fn parse_mpesa_sms(body: &str) -> Option<ParsedMpesaSms> {
    let parts: Vec<&str> = body.split_whitespace().collect();
    let reference = parts.first()?.trim_matches(|c: char| !c.is_alphanumeric()).to_string();
    if reference.is_empty() {
        return None;
    }

    let lower = body.to_lowercase();
    let idx = lower.find("ksh")?;
    let after = &body[idx + 3..];
    let num_str: String = after
        .chars()
        .skip_while(|c| c.is_whitespace())
        .take_while(|c| c.is_ascii_digit() || *c == '.' || *c == ',')
        .filter(|c| *c != ',')
        .collect();

    let amount_f64: f64 = num_str.parse().ok()?;
    let amount_kes = amount_f64.round() as i64;

    Some(ParsedMpesaSms {
        reference,
        amount_kes,
        payer_phone: None,
    })
}