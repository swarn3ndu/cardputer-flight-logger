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
  shared.trip=trip; shared.sigs=cache; shared.saved=savedTrips;
  xSemaphoreGive(stateLock);
}
String pathFor(const char* id,const char* ext) { return String("/trips/")+id+ext; }
bool appendLog(const String& line) {
  if(logBuffer.length()+line.length()>Config::LOG_BYTES) {
    storageError=true; trip.paused=true; anchor=false; status("BUFFER FULL: paused; X retries save"); return false;
  }
  if(!logBuffer.concat(line)){storageError=true;trip.paused=true;status("RAM allocation failed: paused");return false;} return true;
}
bool flushLogs() {
  if(!logFile || storageError) {
    if(!sdReady) return false;
    if(logFile) logFile.close();
    logFile=SD.open(tripBase+".csv",FILE_APPEND);
    if(!logFile) {storageError=true;status("SD open failed: X retries save");return false;}
  }
  if(logBuffer.length()) {
    size_t n=logFile.write((const uint8_t*)logBuffer.c_str(),logBuffer.length());
    logBuffer.remove(0,n); logFile.flush();
    if(logBuffer.length()) {storageError=true;trip.paused=true;status("SD short write: X retries save");return false;}
  }
  File index=SD.open(tripBase+".idx",FILE_APPEND);
  if(!index) {storageError=true;trip.paused=true;status("SD index error: X retries save");return false;}
  for(const auto& k:pendingKeys) {
    if(index.print(k+"\n")!=k.length()+1) {index.close();storageError=true;trip.paused=true;return false;}
  }
  index.flush();index.close();pendingKeys.clear();storageError=false;lastFlush=millis();return true;
}
bool newTripKey(const String& key) {
  for(const auto& k:pendingKeys) if(k==key) return false;
  File f=SD.open(tripBase+".idx",FILE_READ);
  if(!f && SD.exists(tripBase+".idx")){storageError=true;trip.paused=true;status("Index read failed: paused");return false;}
  if(f) { while(f.available()) {String s=f.readStringUntil('\n');s.trim();if(s==key){f.close();return false;}} f.close(); }
  // Bound RAM even in a stadium; flush early only under memory pressure.
  if(pendingKeys.size()>=300 && !flushLogs()) return false;
  pendingKeys.push_back(key);return true;
}
bool saveSummary() {
  String tmp=tripBase+".tmp", dest=tripBase+".sum";
  File f=SD.open(tmp,FILE_WRITE);if(!f)return false;
  String row=String(trip.id)+","+trip.date+","+String((unsigned long long)trip.elapsed)+","+
    String(trip.distance,8)+","+number(trip.maxAlt,2)+","+String(trip.wifi)+","+String(trip.ble)+","+String(trip.samples)+"\n";
  bool ok=f.print(row)==row.length();f.flush();f.close();
  if(!ok)return false;
  if(SD.exists(dest)) SD.remove(dest);
  return SD.rename(tmp,dest);
}
void loadTrips() {
  savedTrips.clear();File dir=SD.open("/trips");if(!dir)return;
  for(File f=dir.openNextFile();f;f=dir.openNextFile()) {
    String name=f.name();
    if(!f.isDirectory() && name.endsWith(".sum")) {
      String row=f.readStringUntil('\n');Trip t;char maxA[32];unsigned long long elapsed;
      int n=sscanf(row.c_str(),"%31[^,],%23[^,],%llu,%lf,%31[^,],%u,%u,%u",t.id,t.date,&elapsed,&t.distance,maxA,&t.wifi,&t.ble,&t.samples);
      if(n==8) {t.elapsed=elapsed;t.maxAlt=String(maxA)=="--"?NAN:atof(maxA);savedTrips.push_back(t);}
      if(savedTrips.size()>Config::MAX_TRIPS) {
        std::sort(savedTrips.begin(),savedTrips.end(),[](const Trip&a,const Trip&b){return strcmp(a.id,b.id)>0;});savedTrips.pop_back();
      }
    } f.close();
  }dir.close();
  std::sort(savedTrips.begin(),savedTrips.end(),[](const Trip&a,const Trip&b){return strcmp(a.id,b.id)>0;});
}
void startTrip() {
  if(trip.active){if(!storageError){trip.paused=false;anchor=false;status("Recording");}return;}
  if(!sdReady){status("No SD: trip cannot start");return;}
  trip=Trip();
  uint32_t id=0;
  File counter=SD.open("/trips/sequence",FILE_READ);if(counter){id=counter.parseInt();counter.close();}
  do {++id;snprintf(trip.id,sizeof(trip.id),"T%010lu",(unsigned long)id);tripBase=pathFor(trip.id,"");}while(SD.exists(tripBase+".csv"));
  counter=SD.open("/trips/sequence",FILE_WRITE);if(counter){counter.print(id);counter.close();}
  strlcpy(trip.date,sample.date,sizeof(trip.date));
  logFile=SD.open(tripBase+".csv",FILE_WRITE);
  if(!logFile){status("Cannot create trip CSV");return;}
  logBuffer="record,uptime_ms,utc,lat,lon,speed_kmh,alt_m,course_deg,g,radio,mac,name,rssi,peak,channel,company,sightings\n";
  pendingKeys.clear();trip.active=true;trip.paused=false;storageError=false;anchor=false;
  lastTick=millis();lastFlush=lastTick;status("Recording");
}
bool stopTrip() {
  if(!trip.active)return true;
  trip.paused=true;anchor=false;
  if(!flushLogs() || !saveSummary()){status("SAVE FAILED: X retries; no restart");return false;}
  logFile.close();trip.active=false;trip.paused=false;loadTrips();status("Trip saved");return true;
}
String prefix() {
  return String(sample.ms)+","+(sample.utc?String(sample.date)+"T"+sample.clock+"Z":String())+","+
    (sample.fix?String(sample.lat,7):String())+","+(sample.fix?String(sample.lon,7):String())+",";
}
void observe(Signature incoming) {
  incoming.last=sample.ms;incoming.located=sample.fix;incoming.lat=sample.lat;incoming.lon=sample.lon;
  auto it=std::find_if(cache.begin(),cache.end(),[&](const Signature&s){return s.ble==incoming.ble && strcmp(s.mac,incoming.mac)==0;});
  if(it!=cache.end()) {
    incoming.seen=it->seen+1;incoming.peak=std::max(it->peak,incoming.rssi);
    if(!incoming.name[0])strlcpy(incoming.name,it->name,sizeof(incoming.name));
    if(incoming.company==0xffff)incoming.company=it->company;
    *it=incoming;
  } else {
    incoming.seen=1;incoming.peak=incoming.rssi;
    if(cache.size()>=Config::CACHE)cache.erase(std::max_element(cache.begin(),cache.end(),[](const Signature&a,const Signature&b){return uint32_t(millis()-a.last)<uint32_t(millis()-b.last);}));
    cache.push_back(incoming);
  }
  if(trip.active && !trip.paused) {
    String row="SIG,"+prefix()+",,,,"+(incoming.ble?String("BLE"):String("WIFI"))+","+incoming.mac+","+csv(incoming.name)+","+
      String(incoming.rssi)+","+String(incoming.peak)+","+String(incoming.channel)+","+String(incoming.company)+","+String(incoming.seen)+"\n";
    if(appendLog(row) && newTripKey(String(incoming.ble?"B":"W")+incoming.mac)) {if(incoming.ble)++trip.ble;else ++trip.wifi;}
  }
}
class Advertisements:public BLEAdvertisedDeviceCallbacks {
  char windowMac[280][18]{}; size_t windowCount=0;
  std::atomic<uint32_t> epoch{0}; uint32_t callbackEpoch=0;
public:
  void resetWindow() {epoch.fetch_add(1);}
  void onResult(BLEAdvertisedDevice d) override {
    uint32_t e=epoch.load();if(e!=callbackEpoch){windowCount=0;callbackEpoch=e;}
    Signature s;s.ble=true;s.rssi=d.getRSSI();
    strlcpy(s.mac,d.getAddress().toString().c_str(),sizeof(s.mac));
    for(size_t i=0;i<windowCount;++i)if(strcmp(windowMac[i],s.mac)==0)return;
    if(windowCount>=280){++droppedBle;return;}
    strlcpy(windowMac[windowCount++],s.mac,18);
    if(d.haveName())strlcpy(s.name,d.getName().c_str(),sizeof(s.name));
    if(d.haveManufacturerData()) {auto m=d.getManufacturerData();if(m.length()>=2)s.company=uint8_t(m[0])|(uint16_t(uint8_t(m[1]))<<8);}
    if(xQueueSend(bleQueue,&s,0)!=pdTRUE)++droppedBle;
  }
} advertisements;
void bleDone(BLEScanResults) {}
void sampleTrip(uint32_t now) {
  uint32_t dt=now-lastTick;lastTick=now;
  if(!trip.active || trip.paused){anchor=false;return;}
  trip.elapsed+=dt;
  if(sample.fix && (!anchor || sample.fixMs!=anchorMs)) {
    if(isfinite(sample.altitude) && (!isfinite(trip.maxAlt)||sample.altitude>trip.maxAlt))trip.maxAlt=sample.altitude;
    if(anchor && uint32_t(sample.fixMs-anchorMs)>0 && uint32_t(sample.fixMs-anchorMs)<5000) {
      double d=TinyGPSPlus::distanceBetween(anchorLat,anchorLon,sample.lat,sample.lon);
      // Reject impossible jumps; suppress stationary jitter below GPS speed 3 km/h.
      if(d>0 && d<400.0*(uint32_t(sample.fixMs-anchorMs)/1000.0) && isfinite(sample.speed)&&sample.speed>=3)trip.distance+=d/1000.0;
    }
    anchor=true;anchorLat=sample.lat;anchorLon=sample.lon;anchorMs=sample.fixMs;
  }else if(!sample.fix)anchor=false;
  if(uint32_t(now-lastSample)>=1000) {
    lastSample=now;
    String row="TELEM,"+prefix()+number(sample.speed,2)+","+number(sample.altitude,2)+","+number(sample.course,2)+","+number(sample.g,3)+",,,,,,,,\n";
    if(appendLog(row))++trip.samples;
  }
}
void worker(void*) {
  sdReady=SD.begin(12,SPI,10000000);if(sdReady)sdReady=SD.exists("/trips")||SD.mkdir("/trips");
  if(sdReady)loadTrips();status(sdReady?"Ready":"SD unavailable: live mode");
  WiFi.persistent(false);WiFi.mode(WIFI_STA);WiFi.setAutoReconnect(false);WiFi.disconnect();WiFi.mode(WIFI_OFF);
  esp_timer_create_args_t timerArgs{};timerArgs.callback=endBleWindow;timerArgs.name="ble-dwell";
  if(esp_timer_create(&timerArgs,&scanTimer)!=ESP_OK){status("BLE timer failed");vTaskDelete(nullptr);}
  BLEDevice::init("");scanner=BLEDevice::getScan();scanner->setActiveScan(false);
  scanner->setInterval(160);scanner->setWindow(80);scanner->setAdvertisedDeviceCallbacks(&advertisements,true);
  enum Phase {Idle,Wifi,Ble};Phase phase=Idle;
  uint32_t cycle=millis()-10000,bleStart=0,pub=0;lastTick=millis();
  for(;;) {
    Telemetry t;if(xQueueReceive(telemetryQueue,&t,0)==pdTRUE)sample=t;
    uint32_t now=millis();sampleTrip(now);
    Command c;while(phase!=Ble && xQueueReceive(commandQueue,&c,0)==pdTRUE) {
      if(c.op=='s')startTrip();
      if(c.op=='p'&&trip.active){trip.paused=true;anchor=false;status("Paused");}
      if(c.op=='x')stopPending=true;
      if(c.op=='q'){stopPending=true;quitPending=true;}
    }
    if(stopPending) {
      bool ok=stopTrip();stopPending=false;
      if(ok&&quitPending)ESP.restart();quitPending=false;
    }
    if(phase==Idle && uint32_t(now-cycle)>=(trip.active&&!trip.paused?5000u:10000u)) {
      cycle=now;WiFi.mode(WIFI_STA);int n=WiFi.scanNetworks(true,true,true,120);
      if(n==WIFI_SCAN_RUNNING || n>=0)phase=Wifi;else WiFi.mode(WIFI_OFF);
    }
    if(phase==Wifi) {
      int n=WiFi.scanComplete();
      if(n>=0 || n==WIFI_SCAN_FAILED || uint32_t(now-cycle)>8000) {
        for(int i=0;i<n;++i){Signature s;s.rssi=WiFi.RSSI(i);s.channel=WiFi.channel(i);strlcpy(s.mac,WiFi.BSSIDstr(i).c_str(),sizeof(s.mac));strlcpy(s.name,WiFi.SSID(i).c_str(),sizeof(s.name));observe(s);}
        if(n==WIFI_SCAN_RUNNING) {WiFi.mode(WIFI_OFF);WiFi.mode(WIFI_STA);}
        WiFi.scanDelete();WiFi.mode(WIFI_OFF);
        // Explicit completion callback selects the non-blocking Bluedroid overload.
        advertisements.resetWindow();if(scanner->start(0,bleDone,false)){phase=Ble;bleStart=millis();esp_timer_start_once(scanTimer,1500000);}else phase=Idle;
      }
    }
    Signature s;while(xQueueReceive(bleQueue,&s,0)==pdTRUE)observe(s);
    if(phase==Ble && uint32_t(millis()-bleStart)>=1500) {
      esp_timer_stop(scanTimer);scanner->stop();scanner->clearResults();
      while(xQueueReceive(bleQueue,&s,0)==pdTRUE)observe(s);
      phase=Idle;
    }
    if(phase!=Ble && trip.active && uint32_t(now-lastFlush)>=Config::FLUSH) {
      if(flushLogs()) {if(!saveSummary()){storageError=true;trip.paused=true;status("Summary write failed: X retries");}}
      else {trip.paused=true;lastFlush=now;}
    }
    if(droppedBle.load())status("BLE queue overflow: observations lost");
    if(uint32_t(now-pub)>=200){publish();pub=now;}
    vTaskDelay(pdMS_TO_TICKS(5));
  }
}
void readSensors() {
  // Bound the UART drain so a noisy GPS cannot monopolize the input loop.
  for(int n=0;n<512 && Serial1.available();++n)gps.encode(Serial1.read());
  uint32_t now=millis();if(uint32_t(now-lastSensor)<50)return;lastSensor=now;
  live.ms=now;live.fix=gps.location.isValid()&&gps.location.age()<Config::FIX_AGE;
  live.fixMs=now-gps.location.age();live.lat=gps.location.lat();live.lon=gps.location.lng();
  live.speed=live.fix&&gps.speed.isValid()&&gps.speed.age()<Config::FIX_AGE?gps.speed.kmph():NAN;
  live.altitude=live.fix&&gps.altitude.isValid()&&gps.altitude.age()<Config::FIX_AGE?gps.altitude.meters():NAN;
  live.course=live.fix&&gps.course.isValid()&&gps.course.age()<Config::FIX_AGE?gps.course.deg():NAN;
  live.utc=gps.date.isValid()&&gps.time.isValid()&&gps.time.age()<Config::FIX_AGE;
  if(live.utc) {
    snprintf(live.date,sizeof(live.date),"%04u-%02u-%02u",gps.date.year(),gps.date.month(),gps.date.day());
    snprintf(live.clock,sizeof(live.clock),"%02u:%02u:%02u",gps.time.hour(),gps.time.minute(),gps.time.second());
  } else {strlcpy(live.date,"uptime",sizeof(live.date));snprintf(live.clock,sizeof(live.clock),"%02u:%02u:%02u",unsigned((now/3600000)%100),unsigned((now/60000)%60),unsigned((now/1000)%60));}
  if(M5Cardputer.Imu.update()) {float ax,ay,az;M5Cardputer.Imu.getAccelData(&ax,&ay,&az);live.g=sqrtf(ax*ax+ay*ay+az*az);live.imu=true;}
  xQueueOverwrite(telemetryQueue,&live);
}
String fit(String text,int width) {
  for(size_t i=0;i<text.length();++i)if(uint8_t(text[i])<32 || uint8_t(text[i])>126)text.setCharAt(i,'?');
  if(canvas.textWidth(text)<=width)return text;
  while(text.length() && canvas.textWidth(text+"..")>width)text.remove(text.length()-1);
  return text+"..";
}
void text(String s,int x,int y,int width=236,uint16_t color=WHITE,bool big=false) {
  if(big)canvas.setFont(&fonts::FreeSansBold12pt7b);else canvas.setFont(&fonts::Font2);canvas.setTextSize(1);
  canvas.setTextColor(color);canvas.drawString(fit(s,width),x,y);
}
void row(String s,int y,bool selected,int width=236) {
  if(selected)canvas.fillRoundRect(1,y,238,21,3,0x2248);text(s,4,y+1,width);
}
void buildListing() {
  listing.clear();for(size_t i=0;i<view.sigs.size();++i)if(view.sigs[i].ble==bool(kind))listing.push_back(i);
  std::sort(listing.begin(),listing.end(),[](size_t a,size_t b){return uint32_t(millis()-view.sigs[a].last)<uint32_t(millis()-view.sigs[b].last);});
}
const Lookup* identity(const Signature&s) {
  if(s.ble&&s.company!=0xffff){for(const auto&v:companies)if(v.key==s.company)return &v;}
  unsigned a,b,c;if(sscanf(s.mac,"%02x:%02x:%02x",&a,&b,&c)!=3 || (a&2))return nullptr;
  // BLE random addresses do not have a meaningful OUI; company data takes precedence.
  if(s.ble)return nullptr;
  uint32_t k=(a<<16)|(b<<8)|c;for(const auto&v:oui)if(v.key==k)return &v;return nullptr;
}
void summary(const Trip&t,bool active) {
  double avg=t.elapsed?t.distance/(t.elapsed/3600000.0):0;
  text(active?(t.paused?"PAUSED":"RECORDING"):String(t.date),4,24,232,t.paused?YELLOW:GREEN);
  text(number(t.distance,2)+" km   Avg "+number(avg)+" km/h",4,44);
  text(duration(t.elapsed)+"  Max "+number(t.maxAlt,0)+"m",4,64);
  text("Wi-Fi "+String(t.wifi)+"   BLE "+String(t.ble),4,84);
  text(active?(t.paused?"[S]Resume [X]Save":"[P]Pause [X]Save"):"Back: ` / Backspace",4,114);
}
void render() {
  canvas.fillScreen(BLACK);
  const char* titles[]={"[1/3] TELEM","[2/3] TRIP","[3/3] SIGS"};
  text(titles[page],2,2,92);
  if(view.trip.active&&!view.trip.paused){canvas.fillCircle(98,10,3,RED);text("REC",104,2,28,RED);}
  String battery=String(M5Cardputer.Power.getBatteryLevel())+"%";
  text(String(live.clock).substring(0,5)+(M5Cardputer.Power.isCharging()?" CHG ":" BAT ")+battery,134,2,104);
  canvas.drawFastHLine(0,21,240,0x7BEF);
  if(page==0) {
    String labels[]={"Speed km/h","Altitude m","Heading deg","G-Force"};
    static const char* dirs[]={"N","NE","E","SE","S","SW","W","NW"};
    String values[]={live.fix?number(live.speed):String("NO FIX"),number(live.altitude,0),isfinite(live.course)?number(live.course,0)+" "+dirs[int((live.course+22.5)/45)%8]:String("--"),live.imu?number(live.g,2)+" G":String("NO IMU")};
    for(int i=0;i<4;++i){int x=(i%2)*120,y=24+(i/2)*50;canvas.drawRoundRect(x+1,y,118,49,3,0x4228);text(labels[i],x+5,y+1,110);text(values[i],x+5,y+19,110,WHITE,true);}
    text(String(view.status),3,121,234,YELLOW);
  } else if(page==1) {
    if(view.trip.active)summary(view.trip,true);
    else if(sub==1 && cursor<int(view.saved.size()))summary(view.saved[cursor],false);
    else {
      text("[S] Start New Trip",4,24,232,GREEN);
      if(view.saved.empty())text("No saved trips / SD absent",4,50);
      int first=(cursor/3)*3;
      for(int i=first;i<int(view.saved.size())&&i<first+3;++i)row(String(view.saved[i].id)+" "+number(view.saved[i].distance,1)+"km",45+(i-first)*22,i==cursor);
      text(view.status,4,114,232,YELLOW);
    }
  } else if(sub==0) {
    size_t w=0,b=0;for(const auto&s:view.sigs)(s.ble?b:w)++;
    row("Wi-Fi Signatures: "+String(w),35,cursor==0);row("BLE Signatures: "+String(b),64,cursor==1);
    text("Cached / latest 280 combined",4,95);text("Enter: open   Q: quit",4,114);
  } else if(sub==1) {
    buildListing();text(kind?"BLE LIST":"WI-FI LIST",4,24);
    if(cursor>=int(listing.size()))cursor=std::max(0,int(listing.size())-1);
    int first=(cursor/4)*4;
    for(int i=first;i<int(listing.size())&&i<first+4;++i) {
      const auto&s=view.sigs[listing[i]];int y=45+(i-first)*22;
      row(s.name[0]?String(s.name):String(s.mac),y,i==cursor,162);text(String(s.rssi)+"dBm",170,y+1,68);
    }
  } else {
    auto it=std::find_if(view.sigs.begin(),view.sigs.end(),[](const Signature&s){return s.ble==selectedBle&&strcmp(s.mac,selectedMac)==0;});
    if(it==view.sigs.end()){text("Entry evicted from cache",4,30);text("Back: ` / Backspace",4,55);}
    else {
      const auto&s=*it;const Lookup* id=identity(s);
      text(s.name[0]?String(s.name):String("Hidden / unnamed"),4,24);text(s.mac,4,44);
      if(detailPage==0) {
        text(id?String(id->vendor):String("Unknown / private address"),4,64);
        text(id?String(id->kind):String(s.ble?"BLE / Unknown":"AP/Router?"),4,84);
        text(String(s.rssi)+" / "+String(s.peak)+"dBm Ch "+String(s.channel),4,104);
      } else {
        text("Seen "+String(s.seen)+"  "+String(uint32_t(millis()-s.last)/1000)+"s ago",4,64);
        text(s.located?String(s.lat,5)+", "+String(s.lon,5):String("No GPS Fix"),4,84);
        text("CID "+String(s.company,HEX)+"  ;/. details",4,104);
      }
      text(detailPage?"2/2  Back: `":"1/2  ;/. more  Back: `",4,119);
    }
  }
  canvas.pushSprite(0,0);dirty=false;
}
void send(char op) {Command c{op};if(xQueueSend(commandQueue,&c,0)!=pdTRUE){strlcpy(view.status,"Command queue busy: retry",sizeof(view.status));}dirty=true;}
void key(char k) {
  k=tolower(static_cast<unsigned char>(k));
  if(k==','||k=='/'){page=(page+(k==','?2:1))%3;sub=0;cursor=0;return;}
  if(k=='`'||k==8||k==27){if(sub==2)sub=1;else sub=0;detailPage=0;return;}
  if(k=='q'&&sub==0){send('q');return;}
  if(page==1&&sub==0&&(k=='s'||k=='p'||k=='x')){send(k);return;}
  if(k==';'||k=='.') {
    if(page==2&&sub==2){detailPage=1-detailPage;return;}
    int count=0;
    if(page==1&&sub==0&&!view.trip.active)count=view.saved.size();
    if(page==2){if(sub==0)count=2;else if(sub==1){buildListing();count=listing.size();}}
    if(count)cursor=(cursor+(k==';'?count-1:1))%count;
  }
  if(k=='\n'||k=='\r') {
    if(page==1&&sub==0&&!view.trip.active&&!view.saved.empty()){cursor=std::min(cursor,int(view.saved.size())-1);sub=1;}
    else if(page==2&&sub==0){kind=cursor;cursor=0;sub=1;}
    else if(page==2&&sub==1){buildListing();if(cursor<int(listing.size())){strlcpy(selectedMac,view.sigs[listing[cursor]].mac,sizeof(selectedMac));selectedBle=view.sigs[listing[cursor]].ble;sub=2;detailPage=0;}}
  }
}
void inputs() {
  uint32_t now=millis();
  if(M5Cardputer.BtnA.wasPressed()) {screenAsleep=!screenAsleep;lastInput=now;M5Cardputer.Display.setBrightness(screenAsleep?0:60);dirty=true;return;}
  if(M5Cardputer.Keyboard.isChange() && M5Cardputer.Keyboard.isPressed()) {
    lastInput=now;M5Cardputer.Display.setBrightness(60);
    if(screenAsleep){screenAsleep=false;dirty=true;return;}
    auto keys=M5Cardputer.Keyboard.keysState();
    if(keys.backspace)key(8);else if(keys.enter)key('\n');else if(keys.esc)key(27);else for(char c:keys.word)key(c);
    dirty=true;
  }
  uint32_t idle=now-lastInput;
  if(!screenAsleep&&idle>=60000){screenAsleep=true;M5Cardputer.Display.setBrightness(0);}
  else if(!screenAsleep&&idle>=30000)M5Cardputer.Display.setBrightness(15);
}
void setup() {
  auto cfg=M5.config();M5Cardputer.begin(cfg,true);
  setCpuFrequencyMhz(80);
  M5Cardputer.Display.setRotation(1);M5Cardputer.Display.setBrightness(60);
  canvas.setColorDepth(8);canvas.createSprite(240,135);canvas.setTextSize(1);canvas.setTextWrap(false);canvas.setTextDatum(TL_DATUM);
  SPI.begin(40,39,14,12);Serial1.begin(9600,SERIAL_8N1,1,2);
  stateLock=xSemaphoreCreateMutex();telemetryQueue=xQueueCreate(1,sizeof(Telemetry));commandQueue=xQueueCreate(8,sizeof(Command));bleQueue=xQueueCreate(96,sizeof(Signature));
  if(!stateLock||!telemetryQueue||!commandQueue||!bleQueue||!canvas.getBuffer())ESP.restart();
  cache.reserve(Config::CACHE);shared.sigs.reserve(Config::CACHE);view.sigs.reserve(Config::CACHE);listing.reserve(Config::CACHE);
  if(!logBuffer.reserve(Config::LOG_BYTES))ESP.restart();pendingKeys.reserve(300);
  lastInput=millis();
  if(xTaskCreatePinnedToCore(worker,"storage-radio",12288,nullptr,1,nullptr,0)!=pdPASS)ESP.restart();
}
void loop() {
  M5Cardputer.update();inputs();readSensors();
  if(xSemaphoreTake(stateLock,0)==pdTRUE){view=shared;xSemaphoreGive(stateLock);}
  uint32_t now=millis();
  if(!screenAsleep&&(dirty||uint32_t(now-lastFrame)>=250)){render();lastFrame=now;}
  // One scheduler tick lets the idle task run; input polling never waits on I/O.
  vTaskDelay(1);
}
