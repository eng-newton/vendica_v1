#include <Arduino.h>
#include <Wire.h>
#include <SPI.h>
#include <MFRC522.h>
#include <ArduinoJson.h>
#include <ESP32Servo.h>
#include <LiquidCrystal_I2C.h>
#include "config.h"

HardwareSerial GsmSerial(1);
MFRC522 rfid(RFID_SS_PIN, RFID_RST_PIN);
LiquidCrystal_I2C lcd(LCD_ADDR, LCD_COLS, LCD_ROWS);

static String piLineBuf;
static String gsmLineBuf;
static String pendingSmsSender;
static bool awaitingSmsBody = false;

static String lastUid;
static uint32_t lastRfidMs = 0;
static uint32_t lastHeartbeatMs = 0;

static String paybill = "522522";
static String till = "";
static String accountPrefix = "VEND";

int findSlotPin(const char* code) {
  for (size_t i = 0; i < SLOT_PIN_COUNT; ++i) {
    if (strcmp(SLOT_PINS[i].code, code) == 0) {
      return SLOT_PINS[i].pin;
    }
  }
  return -1;
}

void lcdShow(const String& line1, const String& line2) {
  lcd.clear();
  lcd.setCursor(0, 0);
  lcd.print(line1.substring(0, LCD_COLS));
  lcd.setCursor(0, 1);
  lcd.print(line2.substring(0, LCD_COLS));
}

void sendJson(const JsonDocument& doc) {
  serializeJson(doc, Serial);
  Serial.write('\n');
}

void emitHeartbeat() {
  JsonDocument doc;
  doc["type"] = "heartbeat";
  doc["fw"] = FW_VERSION;
  doc["temp_c"] = temperatureRead();
  sendJson(doc);
}

void emitRfidScanned(const String& uid) {
  JsonDocument doc;
  doc["type"] = "rfid_scanned";
  doc["uid"] = uid;
  doc["reader"] = "mfrc522_spi";
  sendJson(doc);
}

void emitDispenseResult(const String& txId, const String& slot, bool ok, const char* reason = nullptr) {
  JsonDocument doc;
  doc["type"] = "dispense_result";
  doc["tx_id"] = txId;
  doc["slot"] = slot;
  doc["ok"] = ok;
  if (reason != nullptr) {
    doc["reason"] = reason;
  }
  sendJson(doc);
}

void emitGsmSms(const String& from, const String& body) {
  JsonDocument doc;
  doc["type"] = "gsm_sms";
  doc["from"] = from;
  doc["body"] = body;
  sendJson(doc);
}

bool runServoDispense(int pin, uint32_t servoMs) {
  if (pin < 0) return false;

  Servo servo;
  servo.setPeriodHertz(50);
  if (servo.attach(pin, 500, 2400) < 0) {
    return false;
  }

  // Rotate forward to push spiral/tray, then return to home
  servo.write(160);
  delay(servoMs);
  servo.write(90);
  delay(350);
  servo.detach();

  if (DROP_SENSOR_PIN >= 0) {
    uint32_t start = millis();
    bool dropped = false;
    while (millis() - start < DROP_WAIT_MS) {
      if (digitalRead(DROP_SENSOR_PIN) == LOW) {
        dropped = true;
        break;
      }
      delay(10);
    }
    return dropped;
  }

  return true;
}

void handlePiCommand(const String& rawLine) {
  JsonDocument doc;
  DeserializationError err = deserializeJson(doc, rawLine);
  if (err) {
    return;
  }

  const char* cmd = doc["cmd"] | "";

  if (strcmp(cmd, "rfid_status") == 0) {
    bool registered = doc["registered"] | false;
    bool reqPw = doc["requires_password"] | false;
    const char* holder = doc["masked_holder"] | "";
    if (!registered) {
      lcdShow("Card Unregistered", "Create Wallet");
    } else if (reqPw) {
      lcdShow(String("Hi ") + holder, "Enter PIN on UI");
    } else {
      lcdShow(String("Card OK: ") + holder, "Select Item");
    }
  } else if (strcmp(cmd, "dispense") == 0) {
    String txId = doc["tx_id"] | "";
    String slot = doc["slot"] | "";
    uint32_t servoMs = doc["servo_ms"] | 900;

    int pin = findSlotPin(slot.c_str());
    if (pin < 0) {
      emitDispenseResult(txId, slot, false, "unknown_slot_pin");
      lcdShow("Slot Error", slot);
      return;
    }

    lcdShow("Dispensing...", slot);
    bool ok = runServoDispense(pin, servoMs);
    if (ok) {
      emitDispenseResult(txId, slot, true, nullptr);
      lcdShow("Collect Item", slot);
    } else {
      emitDispenseResult(txId, slot, false, "jam_or_no_drop");
      lcdShow("Dispense Failed", "Refunded/Check");
    }
  } else if (strcmp(cmd, "show_prompt") == 0) {
    String title = doc["title"] | "";
    String msg = doc["message"] | "";
    lcdShow(title, msg);
  } else if (strcmp(cmd, "set_pay_config") == 0) {
    paybill = (const char*)(doc["paybill"] | paybill.c_str());
    till = (const char*)(doc["till"] | till.c_str());
    accountPrefix = (const char*)(doc["account_prefix"] | accountPrefix.c_str());
    lcdShow("Pay Config Synced", paybill.length() ? ("PB:" + paybill) : ("Till:" + till));
  }
}

void pollPiSerial() {
  while (Serial.available() > 0) {
    char c = (char)Serial.read();
    if (c == '\n') {
      piLineBuf.trim();
      if (!piLineBuf.isEmpty()) {
        handlePiCommand(piLineBuf);
      }
      piLineBuf = "";
    } else if (c != '\r') {
      piLineBuf += c;
    }
  }
}

void pollRfid() {
  if (!rfid.PICC_IsNewCardPresent() || !rfid.PICC_ReadCardSerial()) {
    return;
  }

  String uid;
  uid.reserve(rfid.uid.size * 2);
  for (byte i = 0; i < rfid.uid.size; ++i) {
    if (rfid.uid.uidByte[i] < 0x10) uid += '0';
    uid += String(rfid.uid.uidByte[i], HEX);
  }
  uid.toUpperCase();

  rfid.PICC_HaltA();
  rfid.PCD_StopCrypto1();

  uint32_t now = millis();
  if (uid == lastUid && (now - lastRfidMs) < RFID_DEBOUNCE_MS) {
    return;
  }
  lastUid = uid;
  lastRfidMs = now;

  lcdShow("RFID Scanned", uid);
  emitRfidScanned(uid);
}

void initGsmModem() {
  if (!ENABLE_GSM_MODEM) return;
  GsmSerial.begin(GSM_SERIAL_BAUD, SERIAL_8N1, GSM_RX_PIN, GSM_TX_PIN);
  delay(300);
  GsmSerial.println("AT");
  delay(200);
  GsmSerial.println("AT+CMGF=1");      // Text SMS mode
  delay(200);
  GsmSerial.println("AT+CNMI=2,2,0,0,0"); // Stream incoming SMS directly over UART
}

void pollGsmSerial() {
  if (!ENABLE_GSM_MODEM) return;

  while (GsmSerial.available() > 0) {
    char c = (char)GsmSerial.read();
    if (c == '\n') {
      gsmLineBuf.trim();
      if (!gsmLineBuf.isEmpty()) {
        if (gsmLineBuf.startsWith("+CMT:")) {
          int q1 = gsmLineBuf.indexOf('"');
          int q2 = q1 >= 0 ? gsmLineBuf.indexOf('"', q1 + 1) : -1;
          pendingSmsSender = (q1 >= 0 && q2 > q1) ? gsmLineBuf.substring(q1 + 1, q2) : "MPESA";
          awaitingSmsBody = true;
        } else if (awaitingSmsBody) {
          emitGsmSms(pendingSmsSender, gsmLineBuf);
          awaitingSmsBody = false;
          pendingSmsSender = "";
        }
      }
      gsmLineBuf = "";
    } else if (c != '\r') {
      gsmLineBuf += c;
    }
  }
}

void setup() {
  Serial.begin(PI_SERIAL_BAUD);
  delay(300);

  Wire.begin();
  lcd.init();
  lcd.backlight();
  lcdShow("VENDICA BOOTING", FW_VERSION);

  if (DROP_SENSOR_PIN >= 0) {
    pinMode(DROP_SENSOR_PIN, INPUT_PULLUP);
  }

  SPI.begin();
  rfid.PCD_Init();

  initGsmModem();
  emitHeartbeat();
  lastHeartbeatMs = millis();

  lcdShow("Ready to Vend", "Tap RFID or Pay");
}

void loop() {
  pollPiSerial();
  pollRfid();
  pollGsmSerial();

  uint32_t now = millis();
  if (now - lastHeartbeatMs >= HEARTBEAT_INTERVAL_MS) {
    lastHeartbeatMs = now;
    emitHeartbeat();
  }

  delay(10);
}