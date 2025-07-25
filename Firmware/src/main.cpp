#include <Adafruit_Sensor.h>
#include <Arduino.h>
#include <DFRobot_BMX160.h>
#include <WiFi.h>
#include <time.h>

//#include "Adafruit_BMP3XX.h"
#include "M5Unified.h"
#include "freertos/FreeRTOS.h"
#include "freertos/task.h"

#define DEBUG true

// Sensor config
int8_t SDA_1 = 6;
int8_t SCL_1 = 5;
int8_t SDA_2 = 38;
int8_t SCL_2 = 39;

DFRobot_BMX160 bmx160;
//Adafruit_BMP3XX bmp388;

// device config
const char *deviceId = "5";
const int serverPort = 3000;

// Wi-Fi credentials list with associated server IPs
struct WiFiCredential {
    const char *ssid;
    const char *password;
    const char *serverIP;
};
WiFiCredential wifiCredentials[] = {
    {"SSID", "13950057", "192.168.178.21"}
};
int currentWiFiIndex = 0;
const char *serverIP = wifiCredentials[0].serverIP;

// UDP client management
WiFiUDP dataUdp;
bool udpInitialized = false;

// synchronization related
WiFiUDP udp;
unsigned int localPort = 2390;
const char *ntpServer = serverIP;
const int ntpPort = 5123;
// const char *ntpServer = "pool.ntp.org"; // We're using our server for shorter delays and RTT
// const int ntpPort = 123;
const int timeZone = 0;
const int NTP_PACKET_SIZE = 48;
byte packetBuffer[NTP_PACKET_SIZE];
unsigned long syncedTime = 0;
unsigned long startMillis = 0;

const int READINGS_PER_PACKET = 30;  // Total readings to collect before sending -> 2+(8+4*11)*10 = 522 bytes for UDP packet
                                     // Max safe packet size is 508 bytes, but this is okay in this local network
                                     // But we can't increase the READINGS_PER_PACKET to more than ~32 without packet fragmentation
                                     // Without the pressure and altitude data, the packet size is 442 bytes

// Structure for binary data format
#pragma pack(push, 1)
struct SensorReading {
    uint64_t timestamp;
    float ax, ay, az;
    float gx, gy, gz;
    float mx, my, mz;
    // float pressure;
    // float altitude;
};

struct SensorPacket {
    uint8_t deviceId;
    uint8_t numReadings;
    SensorReading readings[READINGS_PER_PACKET];
};
#pragma pack(pop)

// Single packet buffer for sensor data
SensorPacket dataPacket;
volatile int currentReadingIndex = 0;

// State machine enum for managing device states to enable switching WiFi
enum DeviceState {
    STATE_CONNECTING_WIFI,
    STATE_SYNCING_NTP,
    STATE_COLLECTING_DATA
};

DeviceState currentState = STATE_CONNECTING_WIFI;
unsigned long lastConnectionAttempt = 0;
unsigned long lastNtpAttempt = 0;
int ntpAttemptCount = 0;
bool ntpPacketSent = false;

void connectToWiFi() {
    WiFi.disconnect();
    delay(100);

    WiFi.begin(wifiCredentials[currentWiFiIndex].ssid, wifiCredentials[currentWiFiIndex].password);

    M5.Lcd.fillScreen(BLACK);

    // Display "IMU + id" again after clearing
    M5.Lcd.setTextSize(2);
    M5.Lcd.setTextColor(GREEN);
    M5.Lcd.setCursor(0, 0);
    M5.Lcd.printf("   IMU %s", deviceId);
    M5.Lcd.setTextSize(1.5);
    M5.Lcd.setTextColor(WHITE);
    M5.Lcd.setCursor(0, 60);
    M5.Lcd.printf("Connecting to %s...", wifiCredentials[currentWiFiIndex].ssid);

    lastConnectionAttempt = millis();
    currentState = STATE_CONNECTING_WIFI;

    Serial.printf("Attempting to connect to WiFi: %s\n", wifiCredentials[currentWiFiIndex].ssid);
}

// Non-blocking WiFi connection check
bool checkWiFiConnection() {
    const unsigned long timeout = 10000;  // 10 seconds timeout

    if (WiFi.status() == WL_CONNECTED) {
        serverIP = wifiCredentials[currentWiFiIndex].serverIP;
        ntpServer = wifiCredentials[currentWiFiIndex].serverIP;

        M5.Lcd.fillScreen(BLACK);
        M5.Lcd.setTextSize(2);
        M5.Lcd.setTextColor(GREEN);
        M5.Lcd.setCursor(0, 0);
        M5.Lcd.printf("   IMU %s", deviceId);

        M5.Lcd.setTextSize(1.5);
        M5.Lcd.setTextColor(WHITE);
        M5.Lcd.setCursor(0, 60);
        M5.Lcd.printf("WiFi: %s", wifiCredentials[currentWiFiIndex].ssid);

        Serial.printf("Connected to WiFi: %s\n", wifiCredentials[currentWiFiIndex].ssid);
        Serial.printf("IP address: %s\n", WiFi.localIP().toString().c_str());

        udp.begin(localPort);
        currentState = STATE_SYNCING_NTP;
        ntpAttemptCount = 0;
        ntpPacketSent = false;
        lastNtpAttempt = 0;
        return true;
    }

    if (millis() - lastConnectionAttempt > timeout) {
        Serial.println("Wi-Fi connection timeout. Retrying...");

        lastConnectionAttempt = millis();
        WiFi.disconnect();
        delay(100);
        WiFi.begin(wifiCredentials[currentWiFiIndex].ssid, wifiCredentials[currentWiFiIndex].password);

        M5.Lcd.fillRect(0, 60, 128, 15, BLACK);
        M5.Lcd.setCursor(0, 60);
        M5.Lcd.printf("Reconnecting %s...", wifiCredentials[currentWiFiIndex].ssid);
    }

    return false;
}

void sendNTPpacket(const char *address) {
    memset(packetBuffer, 0, NTP_PACKET_SIZE);
    packetBuffer[0] = 0b11100011;  // LI, Version, Mode
    packetBuffer[1] = 0;           // Stratum, or type of clock
    packetBuffer[2] = 6;           // Polling Interval
    packetBuffer[3] = 0xEC;        // Peer Clock Precision
    // 8 bytes of zero for Root Delay & Root Dispersion
    packetBuffer[12] = 49;
    packetBuffer[13] = 0x4E;
    packetBuffer[14] = 49;
    packetBuffer[15] = 52;

    udp.beginPacket(address, ntpPort);
    udp.write(packetBuffer, NTP_PACKET_SIZE);
    udp.endPacket();
}

// Add these variables for NTP interpolation
static int ntpCurrentIteration = 0;
static unsigned long ntpEstimatedTimes[5]; // Support up to 5 iterations
static unsigned long ntpRttValues[5];

// Updated syncNtpTime function with interpolation and unlimited retries
bool syncNtpTime(int iterations = 1) {
    static bool iterationsComplete = false;
    
    // If we've already completed all iterations, reset for next time
    if (iterationsComplete && !ntpPacketSent) {
        ntpCurrentIteration = 0;
        iterationsComplete = false;
    }
    
    // Check if packet was already sent
    if (!ntpPacketSent) {
        sendNTPpacket(ntpServer);
        ntpPacketSent = true;
        lastNtpAttempt = millis();
        return false;
    }
    
    // Check for response
    int responseSize = udp.parsePacket();
    if (responseSize > 0) {
        unsigned long postRequestMillis = millis();
        udp.read(packetBuffer, NTP_PACKET_SIZE);
        
        // Process the NTP response
        unsigned long secsSince1900 = word(packetBuffer[40], packetBuffer[41]) << 16 | word(packetBuffer[42], packetBuffer[43]);
        unsigned long fraction = word(packetBuffer[44], packetBuffer[45]) << 16 | word(packetBuffer[46], packetBuffer[47]);
        unsigned long milliseconds = (unsigned long)((double)fraction / 0x100000000 * 1000.0);
        
        // Calculate RTT and adjust the milliseconds
        unsigned long rtt = postRequestMillis - lastNtpAttempt;
        milliseconds = (milliseconds + rtt / 2) % 1000;
        
        // Convert NTP time to UNIX epoch time in milliseconds
        const unsigned long seventyYears = 2208988800UL;
        unsigned long epochMillis = (secsSince1900 - seventyYears) * 1000 + milliseconds;
        
        // Store this iteration's data
        ntpEstimatedTimes[ntpCurrentIteration] = epochMillis;
        ntpRttValues[ntpCurrentIteration] = rtt;
        ntpCurrentIteration++;
        
        // Check if we need more iterations
        if (ntpCurrentIteration < iterations) {
            // Reset for next iteration
            ntpPacketSent = false;
            // Add a small delay before next request
            delay(200);
            return false;
        }
        
        // All iterations complete, calculate final time
        if (iterations > 1) {
            // Interpolate the timestamps to estimate the true current time
            unsigned long sumTimes = 0;
            unsigned long sumRtts = 0;
            for (int i = 0; i < iterations; i++) {
                sumTimes += ntpEstimatedTimes[i];
                sumRtts += ntpRttValues[i];
            }
            unsigned long averageTime = sumTimes / iterations;
            unsigned long averageRtt = sumRtts / iterations;
            
            // Adjust the average time based on the average RTT
            syncedTime = averageTime - averageRtt / 2;
            
            Serial.println("NTP interpolation complete.");
            Serial.printf("Synced time (averaged over %d samples): %lu\n", iterations, syncedTime);
        } else {
            // Just use the single measurement
            syncedTime = epochMillis;
            Serial.println("NTP response received.");
            Serial.printf("Synced time: %lu\n", syncedTime);
        }
        
        // Mark completion and move to next state
        iterationsComplete = true;
        startMillis = millis();
        currentState = STATE_COLLECTING_DATA;
        return true;
    }
    
    // Check for timeout (2 seconds) - just retry indefinitely
    if (millis() - lastNtpAttempt > 2000) {
        ntpAttemptCount++;
        ntpPacketSent = false;
        Serial.printf("NTP attempt %d failed, retrying...\n", ntpAttemptCount);
        
        // No max retries check - will retry forever
    }
    
    return false;
}

bool initializeUDP() {
    if (WiFi.status() != WL_CONNECTED) return false;

    if (!udpInitialized) {
        if (dataUdp.begin(localPort + 1)) {
            Serial.println("UDP initialized for data transmission");
            udpInitialized = true;
            return true;
        } else {
            Serial.println("UDP initialization failed");
            return false;
        }
    }
    return true;
}

void sendPacketOverUDP() {
    if (initializeUDP()) {
        dataUdp.beginPacket(serverIP, serverPort);
        dataUdp.write((uint8_t *)&dataPacket, sizeof(dataPacket));
        dataUdp.endPacket();

        Serial.printf("Sent packet with %d readings with size %d over UDP\n", READINGS_PER_PACKET, sizeof(dataPacket));

        M5.Lcd.fillRect(0, 45, 128, 15, BLACK);
        M5.Lcd.setTextSize(1.5);
        M5.Lcd.setCursor(0, 45);
        M5.Lcd.printf("Packet sent!");
    } else {
        Serial.println("Failed to send packet - UDP not initialized");
        M5.Lcd.fillRect(0, 45, 128, 15, BLACK);
        M5.Lcd.setTextSize(1.5);
        M5.Lcd.setCursor(0, 45);
        M5.Lcd.printf("UDP failed!");
    }
}

void collectSensorData() {
    //const int interval = 20;  // Reading interval
    const int interval = 6;  // Reading interval -> 166.67Hz
    M5.update();
    unsigned long long currentMillis = syncedTime + millis();
    unsigned long long readInterval = (currentMillis - startMillis) / interval;

    static unsigned long lastReadCount = 0;

    if (readInterval > lastReadCount) {
        lastReadCount = readInterval;

        sBmx160SensorData_t magn, gyro, accel;
        bmx160.getAllData(&magn, &gyro, &accel);

        // float pressure = 0;
        // float altitude = 0;

        // if (bmp388.performReading()) {
        //     pressure = bmp388.pressure;
        //     altitude = bmp388.readAltitude(1013.25);
        // } else if (DEBUG) {
        //     Serial.println("Failed to read BMP388");
        // }

        dataPacket.readings[currentReadingIndex].timestamp = currentMillis - startMillis;
        dataPacket.readings[currentReadingIndex].ax = accel.x;
        dataPacket.readings[currentReadingIndex].ay = accel.y;
        dataPacket.readings[currentReadingIndex].az = accel.z;
        dataPacket.readings[currentReadingIndex].gx = gyro.x;
        dataPacket.readings[currentReadingIndex].gy = gyro.y;
        dataPacket.readings[currentReadingIndex].gz = gyro.z;
        dataPacket.readings[currentReadingIndex].mx = magn.x;
        dataPacket.readings[currentReadingIndex].my = magn.y;
        dataPacket.readings[currentReadingIndex].mz = magn.z;
        // dataPacket.readings[currentReadingIndex].pressure = pressure;
        // dataPacket.readings[currentReadingIndex].altitude = altitude;

        currentReadingIndex++;

        // Display reading counter
        M5.Lcd.fillRect(0, 30, 128, 30, BLACK);
        M5.Lcd.setCursor(0, 30);
        M5.Lcd.printf("Data: %d/%d", currentReadingIndex, READINGS_PER_PACKET);

        if (currentReadingIndex >= READINGS_PER_PACKET) {
            // Send packet directly from this core
            sendPacketOverUDP();
            currentReadingIndex = 0;
        }
    }
}

void setup() {
    Serial.begin(115200);
    delay(2000);

    auto cfg = M5.config();
    M5.begin(cfg);

    M5.Lcd.clear();
    M5.Lcd.setTextSize(2);
    M5.Lcd.setTextColor(GREEN);
    M5.Lcd.setCursor(0, 0);
    M5.Lcd.printf("   IMU %s", deviceId);

    M5.Lcd.setTextSize(2);
    M5.Lcd.setTextColor(WHITE);

    dataPacket.deviceId = atoi(deviceId);
    dataPacket.numReadings = READINGS_PER_PACKET;

    connectToWiFi();

    Wire.begin(SDA_1, SCL_1, 100000);
    Wire1.begin(SDA_2, SCL_2, 100000);

    bmx160 = DFRobot_BMX160(&Wire);

    while (bmx160.begin() != true) {
        Serial.println("BMX160 sensor error, retrying...");
        delay(1000);
    }
    bmx160.setGyroRange(eGyroRange_500DPS);
    bmx160.setAccelRange(eAccelRange_4G);

    // while (!bmp388.begin_I2C(0x76, &Wire1)) {
    //     Serial.println("BMP388 sensor error, retrying...");
    //     delay(1000);
    // }  
    // bmp388.setTemperatureOversampling(BMP3_NO_OVERSAMPLING);
    // bmp388.setPressureOversampling(BMP3_NO_OVERSAMPLING);
    // bmp388.setIIRFilterCoeff(BMP3_IIR_FILTER_DISABLE);
    // bmp388.setOutputDataRate(BMP3_ODR_200_HZ);

    Serial.println("Setup running on Core " + String(xPortGetCoreID()));

    startMillis = millis();
}

void loop() {
    // Print which core the loop is running on (should be Core 1)
    static bool coreInfoPrinted = false;
    if (!coreInfoPrinted) {
        Serial.println("Loop running on Core " + String(xPortGetCoreID()));
        coreInfoPrinted = true;
    }

    // Check for button press
    M5.update();
    if (M5.BtnA.wasPressed()) {
        currentWiFiIndex = (currentWiFiIndex + 1) % (sizeof(wifiCredentials) / sizeof(wifiCredentials[0]));
        Serial.println("Switching Wi-Fi...");
        connectToWiFi();
    }

    switch (currentState) {
        case STATE_CONNECTING_WIFI:
            checkWiFiConnection();
            break;

        case STATE_SYNCING_NTP:
            // Call syncNtpTime with 3 iterations for better accuracy
            syncNtpTime(3);
            break;

        case STATE_COLLECTING_DATA:
            collectSensorData();
            break;
    }
}