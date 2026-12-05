#include <Arduino.h>
#include <M5Cardputer.h>
#include <SD.h>
#include <SPI.h>
#include <WiFi.h>
#include <BLEDevice.h>
#include <BLEScan.h>
#include <TinyGPS++.h>
#include <esp_gap_ble_api.h>
#include <esp_timer.h>
#include <esp_arduino_version.h>
#include <vector>
#include <algorithm>
#include <atomic>
#include <math.h>
#include "freertos/FreeRTOS.h"
#include "freertos/queue.h"
#include "freertos/semphr.h"

// Target: Arduino-ESP32 3.2.x, Bluedroid BLE API (not NimBLE).
#if ESP_ARDUINO_VERSION_MAJOR != 3 || ESP_ARDUINO_VERSION_MINOR != 2
#error Select an Arduino-ESP32 3.2.x based board package; BLE APIs differ in later releases.
#endif
namespace Config {
constexpr size_t CACHE=280, LOG_BYTES=24576, MAX_TRIPS=64;
constexpr uint32_t FLUSH=30000, FIX_AGE=3000;
}
struct Telemetry {
  uint32_t ms=0, fixMs=0; bool fix=false, imu=false, utc=false;
  double lat=0, lon=0, speed=NAN, altitude=NAN, course=NAN;
  float g=NAN; char date[24]="uptime"; char clock[9]="00:00:00";
};
struct Signature {
  char mac[18]="", name[33]=""; bool ble=false, located=false;
  uint16_t company=0xffff; uint8_t channel=0;
  int rssi=-127, peak=-127; uint32_t seen=0, last=0;
  double lat=0,lon=0;
};
struct Trip {
  char id[32]="", date[24]="";
  uint64_t elapsed=0; double distance=0, maxAlt=NAN;
  uint32_t wifi=0,ble=0, samples=0; bool active=false,paused=false;
};
struct Shared {
  Trip trip; std::vector<Signature> sigs; std::vector<Trip> saved;
  char status[48]="Initializing SD / radios";
};
struct Command { char op; };
struct Lookup { uint32_t key; const char* vendor; const char* kind; };
// Hints only: OUIs identify an address registrant, not a verified product.
const Lookup oui[]={
 {0x001CB3,"Apple","Phone/Wearable?"},{0xF0D1A9,"Apple","Phone/Wearable?"},
 {0x001A11,"Google","Unknown"},{0x3C5AB4,"Google","Unknown"},
 {0x001632,"Samsung","Phone/Wearable?"},{0x00166B,"Samsung","Phone/Wearable?"},
 {0x001EAE,"Continental","Unknown"},{0x001DD8,"Microsoft","Unknown"},
 {0x001B21,"Intel","Computer?"},{0x3C6AA7,"Intel","Computer?"},
 {0x24A160,"Espressif","IoT?"},{0x246F28,"Espressif","IoT?"},
 {0x30AEA4,"Espressif","IoT?"},{0xB827EB,"Raspberry Pi","Computer?"},
 {0xDCA632,"Raspberry Pi","Computer?"},{0x001E2A,"NETGEAR","AP/Router?"},
 {0xC04A00,"TP-Link","AP/Router?"},{0x001217,"Cisco-Linksys","AP/Router?"},
 {0x000C43,"Ralink","Unknown"},{0x001A2B,"Ayecom","Unknown"},
 {0x0013A9,"Sony","Audio?"},{0x000EED,"Nokia","Phone?"},
 {0x001DD9,"Hon Hai","Unknown"},{0x60601F,"SZ DJI","Drone?"},
 {0x001E10,"HUAWEI","Unknown"},{0x000E8E,"SparkLAN","Unknown"},
 {0x001B63,"Apple","Phone/Wearable?"},{0x001C42,"Parallels","Computer?"},
 {0x001A7D,"cyber-blue","Unknown"},{0x000AF5,"Airgo","Unknown"}
};
const Lookup companies[]={
 {0x012D,"Sony","Audio?"},{0x02E5,"Espressif","IoT?"},{0x00E0,"Google","Unknown"},
 {0x004C,"Apple","Phone/Wearable?"},{0x0075,"Samsung","Phone/Wearable?"},
 {0x0087,"Garmin","Wearable?"},{0x009E,"Bose","Audio?"},
 {0x0002,"Intel","Computer?"},{0x0006,"Microsoft","Unknown"},
 {0x0000,"Ericsson","Unknown"},{0x0001,"Nokia","Phone?"},
 {0x0003,"IBM","Computer?"},{0x0004,"Toshiba","Unknown"},
 {0x0008,"Motorola","Unknown"},{0x0009,"Infineon","IoT?"},
 {0x000A,"Qualcomm QTIL","Unknown"},{0x000D,"Texas Instruments","IoT?"},
 {0x000F,"Broadcom","Unknown"},{0x0013,"Atmel","IoT?"},
 {0x001D,"Qualcomm","Unknown"},{0x0025,"NXP","IoT?"},
 {0x0030,"STMicroelectronics","IoT?"},{0x0036,"Renesas","IoT?"},
 {0x003A,"Panasonic","Unknown"},{0x003C,"BlackBerry","Phone?"},
 {0x0040,"Seiko Epson","Unknown"},{0x0046,"MediaTek","Unknown"},
 {0x0055,"Plantronics","Audio?"},{0x0056,"Sony Ericsson","Phone?"},
 {0x0057,"Harman","Audio?"},{0x0059,"Nordic","Beacon/IoT?"},
 {0x006B,"Polar","Wearable?"},{0x0077,"Laird","IoT?"},
 {0x0078,"Nike","Wearable?"},{0x0094,"Airoha","Audio?"}
};
TinyGPSPlus gps;
M5Canvas canvas(&M5Cardputer.Display);
QueueHandle_t telemetryQueue, commandQueue;
SemaphoreHandle_t stateLock;
Shared shared,view;
Telemetry live;
BLEScan* scanner=nullptr;
esp_timer_handle_t scanTimer=nullptr;
void endBleWindow(void*) {esp_ble_gap_stop_scanning();}
QueueHandle_t bleQueue;
std::atomic<uint32_t> droppedBle{0};
bool screenAsleep=false,dirty=true;
uint32_t lastInput=0,lastFrame=0,lastSensor=0;
int page=0,sub=0,cursor=0,kind=0,detailPage=0;
char selectedMac[18]="";
bool selectedBle=false;
std::vector<size_t> listing;
String logBuffer,tripBase;
File logFile;
Trip trip;
std::vector<Signature> cache;
std::vector<Trip> savedTrips;
Telemetry sample;
bool sdReady=false,storageError=false,stopPending=false,quitPending=false;
uint32_t lastFlush=0,lastSample=0,lastTick=0;
bool anchor=false; double anchorLat=0,anchorLon=0;
uint32_t anchorMs=0;
// Exact per-trip uniqueness lives in a disk index; cache eviction never changes totals.
std::vector<String> pendingKeys;

String number(double n,int precision=1) { return isfinite(n)?String(n,precision):String("--"); }
String duration(uint64_t ms) {
  uint64_t s=ms/1000; char b[32];
  snprintf(b,sizeof(b),"%llu:%02u:%02u",(unsigned long long)(s/3600),unsigned((s/60)%60),unsigned(s%60)); return b;
}
String csv(String s) {
  s.replace("\r"," "); s.replace("\n"," "); s.replace("\"","\"\""); return "\""+s+"\"";
}
void status(const char* s) {
  xSemaphoreTake(stateLock,portMAX_DELAY); strlcpy(shared.status,s,sizeof(shared.status)); xSemaphoreGive(stateLock);
}
void publish() {
  xSemaphoreTake(stateLock,portMAX_DELAY);
