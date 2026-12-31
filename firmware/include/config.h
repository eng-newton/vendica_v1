#pragma once

#include <Arduino.h>

// Firmware identity
static constexpr const char* FW_VERSION = "vendica-mcu-1.0.0";

// UART serial links
static constexpr uint32_t PI_SERIAL_BAUD = 115200;
static constexpr uint32_t GSM_SERIAL_BAUD = 9600;
static constexpr int GSM_RX_PIN = 16;
static constexpr int GSM_TX_PIN = 17;
static constexpr bool ENABLE_GSM_MODEM = true;

// MFRC522 SPI pins (VSPI)
static constexpr int RFID_SS_PIN  = 5;
static constexpr int RFID_RST_PIN = 22;

// I2C LCD
static constexpr uint8_t LCD_ADDR = 0x27;
static constexpr uint8_t LCD_COLS = 16;
static constexpr uint8_t LCD_ROWS = 2;

// Optional IR drop sensor (active LOW when item drops; -1 to disable)
static constexpr int DROP_SENSOR_PIN = -1;
static constexpr uint32_t DROP_WAIT_MS = 2500;

// Slot-to-GPIO mapping (update to match your servo/MOSFET driver channels)
struct SlotPin {
  const char* code;
  int pin;
};

static constexpr SlotPin SLOT_PINS[] = {
  {"A1", 25},
  {"A2", 26},
  {"B1", 27},
  {"B2", 14},
};
static constexpr size_t SLOT_PIN_COUNT = sizeof(SLOT_PINS) / sizeof(SLOT_PINS[0]);

// Timing
static constexpr uint32_t HEARTBEAT_INTERVAL_MS = 15000;
static constexpr uint32_t RFID_DEBOUNCE_MS      = 1500;