# Rideau Canal Skateway · Real-time Monitoring System

**CST8916 · Remote Data and Real-time Applications · Final Project · Fall 2026**

A real-time data streaming and visualization system that monitors ice and weather conditions at three locations of the Rideau Canal Skateway in Ottawa, and shows a live safety status for skaters.

---

## Student Information

- **Name:** Georges Ndongmo Ngepi
- **Student ID:** 041131489
- **Repositories:**
  - Main documentation (this repo): https://github.com/NgepiGeorges/rideau-canal-monitoring
  - Sensor simulation: https://github.com/NgepiGeorges/rideau-canal-sensor-simulation
  - Web dashboard: https://github.com/NgepiGeorges/rideau-canal-dashboard
- **Live dashboard:** `[ADD YOUR APP SERVICE URL HERE]`
- **Video demonstration:** https://youtu.be/9E_rBR_As98

All links are also in [LINKS.md](LINKS.md).

---

## 1. Scenario Overview

### Problem statement

The Rideau Canal Skateway is a historic attraction used by thousands of skaters. Ice conditions change quickly with the weather. The National Capital Commission (NCC) needs to know, **in near real time**, whether each part of the skateway is safe, instead of relying only on manual checks.

### System objectives

1. Collect sensor readings (ice thickness, surface temperature, snow accumulation, external temperature) from **three locations**: Dow's Lake, Fifth Avenue and NAC.
2. Process the stream in real time with **5-minute aggregation windows**.
3. Decide a **safety status** for each location: Safe, Caution or Unsafe.
4. Store the processed data in **Cosmos DB** for fast dashboard queries, and archive it in **Blob Storage**.
5. Show the live status and the last-hour trends on a **web dashboard** hosted on **Azure App Service**.

---

## 2. System Architecture

![Architecture diagram](architecture/architecture-diagram.png)

### Data flow

1. **Sensors → IoT Hub:** the Python simulator sends one JSON message per sensor **every 10 seconds** to Azure IoT Hub (3 registered devices).
2. **IoT Hub → Stream Analytics:** the job reads the IoT Hub stream (input `iothub-input`) and groups readings **per location** in **5-minute tumbling windows**, using the sensor's own timestamp (`TIMESTAMP BY timestamp`).
3. **Stream Analytics → Cosmos DB:** each window becomes one document (averages, min/max, reading count, safety status) in `RideauCanalDB / SensorAggregations`.
4. **Stream Analytics → Blob Storage:** the same rows are archived as line-separated JSON in `historical-data/aggregations/{date}/{time}`.
5. **Cosmos DB → Dashboard:** the Node.js server queries Cosmos DB, and the browser refreshes the cards and charts every 30 seconds.

### Azure services used

| Service | Role | Tier used |
| --- | --- | --- |
| Azure IoT Hub | Ingests sensor messages from 3 devices | Free (F1) |
| Azure Stream Analytics | Real-time 5-minute aggregations + safety status | Standard V2, smallest streaming unit size |
| Azure Cosmos DB for NoSQL | Stores processed windows for fast dashboard queries | Free tier discount / 400 RU/s |
| Azure Blob Storage | Archives historical aggregations | Standard LRS |
| Azure App Service | Hosts the Node.js dashboard | Free (F1), Linux, Node 22 LTS |

---

## 3. Implementation Overview

### 3.1 IoT Sensor Simulation

Repository: [rideau-canal-sensor-simulation](https://github.com/NgepiGeorges/rideau-canal-sensor-simulation)

- Python with the **Azure IoT Device SDK**. One `IoTHubDeviceClient` per device, each with its own device connection string from `.env`.
- Each location has a baseline in `config/sensor_config.json`. Values change with a small **random walk**, so the three locations show different, realistic conditions.
- Messages are JSON (`content_type = application/json`, UTF-8) with a UTC timestamp.

Example message:

```json
{"deviceId": "sensor-nac", "location": "NAC", "timestamp": "2026-12-12T15:18:39+00:00", "iceThickness": 23.4, "surfaceTemperature": 0.7, "snowAccumulation": 10.4, "externalTemperature": -2.3}
```

### 3.2 Azure IoT Hub configuration

- IoT Hub, **Free F1** tier (8,000 messages/day; 3 sensors every 10 s ≈ 1,080 messages per hour).
- **3 devices** registered with symmetric keys: `sensor-dows-lake`, `sensor-fifth-avenue`, `sensor-nac`.
- Consumer group **`asa`** on the built-in endpoint, used only by Stream Analytics.

### 3.3 Stream Analytics job

- **Input:** `iothub-input` (IoT Hub, consumer group `asa`, JSON, UTF-8).
- **Outputs:** `cosmos-output` (Cosmos DB, document id = `id`) and `blob-output` (Blob, JSON line separated).
- Full query: [`stream-analytics/query.sql`](stream-analytics/query.sql)

```sql
WITH Aggregations AS (
    SELECT
        location,
        System.Timestamp() AS windowEnd,
        AVG(iceThickness) AS avgIceThickness,
        MIN(iceThickness) AS minIceThickness,
        MAX(iceThickness) AS maxIceThickness,
        AVG(surfaceTemperature) AS avgSurfaceTemperature,
        MIN(surfaceTemperature) AS minSurfaceTemperature,
        MAX(surfaceTemperature) AS maxSurfaceTemperature,
        MAX(snowAccumulation) AS maxSnowAccumulation,
        AVG(externalTemperature) AS avgExternalTemperature,
        COUNT(*) AS readingCount
    FROM [iothub-input] TIMESTAMP BY [timestamp]
    GROUP BY location, TumblingWindow(minute, 5)
),
WithStatus AS (
    SELECT
        CONCAT(location, '-', CAST(windowEnd AS nvarchar(max))) AS id,
        location, windowEnd,
        ROUND(avgIceThickness, 2) AS avgIceThickness, minIceThickness, maxIceThickness,
        ROUND(avgSurfaceTemperature, 2) AS avgSurfaceTemperature, minSurfaceTemperature, maxSurfaceTemperature,
        maxSnowAccumulation, ROUND(avgExternalTemperature, 2) AS avgExternalTemperature, readingCount,
        CASE
            WHEN avgIceThickness >= 30 AND avgSurfaceTemperature <= -2 THEN 'Safe'
            WHEN avgIceThickness >= 25 AND avgSurfaceTemperature <= 0 THEN 'Caution'
            ELSE 'Unsafe'
        END AS safetyStatus
    FROM Aggregations
)
SELECT * INTO [cosmos-output] FROM WithStatus
SELECT * INTO [blob-output] FROM WithStatus
```

**Design choices**

- **Tumbling window (5 min):** fixed, non-overlapping windows, so each reading is counted exactly once and each location gets one row every 5 minutes.
- **`TIMESTAMP BY timestamp`:** the window follows the time the sensor recorded the reading, not the arrival time.
- **Safety status on the window averages:** the rule (Safe: ice ≥ 30 cm AND surface ≤ −2 °C; Caution: ice ≥ 25 cm AND surface ≤ 0 °C; else Unsafe) is checked in order, so the strictest status that matches wins.
- **Two steps (`WITH`):** the aggregation is computed once and sent to two outputs, so Cosmos DB and Blob Storage always hold the same rows.
- **Document id `{location}-{windowEnd}`:** unique per location and window. If the job writes the same window twice after a restart, Cosmos DB **updates** the document instead of creating a duplicate.

### 3.4 Cosmos DB setup

- Account: Azure Cosmos DB for **NoSQL**, region **West US 2**, Free tier discount applied.
- Database **`RideauCanalDB`**, container **`SensorAggregations`**, partition key **`/location`**, 400 RU/s.
- `/location` as partition key: the dashboard asks "latest window **for one location**", so each query stays inside one partition.

Example document (from my run):

```json
{
  "id": "Dow's Lake-2026-12-12T15:20:00.0000000Z",
  "location": "Dow's Lake",
  "windowEnd": "2026-12-12T15:20:00.0000000Z",
  "avgIceThickness": 32.98,
  "minIceThickness": 32.6,
  "maxIceThickness": 33.4,
  "avgSurfaceTemperature": -5.88,
  "minSurfaceTemperature": -6.2,
  "maxSurfaceTemperature": -5.4,
  "maxSnowAccumulation": 4.7,
  "avgExternalTemperature": -11.25,
  "readingCount": 8,
  "safetyStatus": "Safe"
}
```

### 3.5 Blob Storage configuration

- Storage account (Standard, LRS), private container **`historical-data`**.
- Path pattern **`aggregations/{date}/{time}`** (date `YYYY/MM/DD`, time `HH`), format **JSON, line separated**: one window per line.

### 3.6 Web Dashboard

Repository: [rideau-canal-dashboard](https://github.com/NgepiGeorges/rideau-canal-dashboard)

- **Backend:** Node.js + Express + `@azure/cosmos`. Endpoints: `/api/latest` (latest window per location + overall status), `/api/history?hours=1` (last-hour windows for the charts), `/health`.
- **Frontend:** HTML/CSS/JavaScript + Chart.js. 3 location cards with safety badges, overall status, two last-hour charts (ice thickness, surface temperature), auto-refresh every 30 seconds.
- The Cosmos DB key stays on the server (`.env` locally, App settings on Azure). It never reaches the browser.

### 3.7 Azure App Service deployment

- Web App, Linux, **Node 22 LTS**, **Free F1**, region **West US 2** (same as the other resources).
- App settings: `COSMOS_ENDPOINT`, `COSMOS_KEY`, `COSMOS_DATABASE`, `COSMOS_CONTAINER`.
- Deployed from GitHub with **Deployment Center** (GitHub Actions workflow).

---

## 4. Repository Links

- **Sensor simulation:** https://github.com/NgepiGeorges/rideau-canal-sensor-simulation
- **Web dashboard:** https://github.com/NgepiGeorges/rideau-canal-dashboard
- **Live dashboard:** `[ADD YOUR APP SERVICE URL HERE]`

---

## 5. Video Demonstration

**YouTube (unlisted):** https://youtu.be/9E_rBR_As98

---

## 6. Setup Instructions

### Prerequisites

- Azure subscription
- Python 3.10+ and Node.js 20+
- Git and a GitHub account

### High-level setup

1. Create one resource group (`cst8916-final-rg`), and use **one region** for all resources (I used **West US 2**).
2. **IoT Hub** (F1): register the 3 devices; add consumer group `asa`.
3. **Storage account**: create the private container `historical-data`.
4. **Cosmos DB for NoSQL**: database `RideauCanalDB`, container `SensorAggregations`, partition key `/location`.
5. **Stream Analytics job**: input `iothub-input`, outputs `cosmos-output` and `blob-output`, paste [`query.sql`](stream-analytics/query.sql), **Save query**, then **Start** (Now).
6. **Simulator**: follow the [simulator README](https://github.com/NgepiGeorges/rideau-canal-sensor-simulation#readme) and run it for at least 30 minutes.
7. **Dashboard**: follow the [dashboard README](https://github.com/NgepiGeorges/rideau-canal-dashboard#readme) to run it locally and deploy it to App Service.
8. **Clean up:** stop the simulator and the Stream Analytics job, then delete the resource group.

---

## 7. Results and Analysis

### Screenshots

| # | Screenshot |
| --- | --- |
| 1 | IoT Hub with 3 registered devices: ![](screenshots/01-iot-hub-devices.png) |
| 2 | IoT Hub metrics, messages received: ![](screenshots/02-iot-hub-metrics.png) |
| 3 | Stream Analytics query editor: ![](screenshots/03-stream-analytics-query.png) |
| 4 | Stream Analytics job Running: ![](screenshots/04-stream-analytics-running.png) |
| 5 | Cosmos DB Data Explorer documents: ![](screenshots/05-cosmos-db-data.png) |
| 6 | Blob Storage archived files: ![](screenshots/06-blob-storage-files.png) |
| 7 | Dashboard running locally: ![](screenshots/07-dashboard-local.png) |
| 8 | Dashboard on Azure App Service: ![](screenshots/08-dashboard-azure.png) |

### Data analysis

Results from my run on **December 12, 2026** (simulator started at 15:18 UTC, more than 2 hours of data, 3 sensors every 10 seconds).

**Example: window ending 15:25 UTC** (from the Blob archive `aggregations/2026/12/12/15/`):

| Location | Avg ice (cm) | Min / Max ice | Avg surface (°C) | Max snow (cm) | Readings | Status |
| --- | ---: | --- | ---: | ---: | ---: | --- |
| Dow's Lake | 33.60 | 32.4 / 34.7 | −6.13 | 4.9 | 29 | **Safe** |
| Fifth Avenue | 26.94 | 25.2 / 28.7 | −1.04 | 9.0 | 29 | **Caution** |
| NAC | 21.90 | 21.0 / 23.3 | +1.48 | 12.4 | 29 | **Unsafe** |

- **Dow's Lake** stayed **Safe** for the whole run: average ice about 32–35 cm and surface about −5 to −7.5 °C.
- **Fifth Avenue** stayed **Caution**: ice between 25 and 30 cm and surface between −2.5 and 0 °C.
- **NAC** stayed **Unsafe**: ice below 25 cm and a surface temperature near or above 0 °C.
- The **overall status** was always **Unsafe**, because it shows the worst location.
- **Both conditions matter.** In the window ending 15:30 UTC, Fifth Avenue's surface was −2.25 °C (cold enough for Safe), but its ice was only 26.85 cm, so it stayed **Caution**. In the window ending 16:20 UTC, NAC's surface reached 0.0 °C (the Caution limit), but its ice was 23.4 cm, so it stayed **Unsafe**.
- The **first window** had only **8 readings** per location, because the simulator started in the middle of it. Full windows had **28–29 readings**, close to the expected 30 (6 per minute × 5 minutes); a reading that falls exactly on a window boundary goes to the next window.

### System performance observations

- Stream Analytics metrics during the run: **0 errors** (no input deserialization or data conversion errors), **0 backlogged input events**, watermark delay **about 1 second**, CPU about **1 %**. The smallest streaming unit size was more than enough.
- After the first window: **90 input events** and **6 output events** (3 locations × 2 outputs: Cosmos DB and Blob Storage).
- A new document appears in Cosmos DB a few seconds after each 5-minute window closes. Blob files are written in batches, so the archive can appear about a minute later.
- The dashboard queries are partition-scoped (`/location`) and small, so `/api/latest` answers quickly. The page refreshed every 30 seconds without errors.
- Free tiers were enough: IoT Hub F1 stayed well under 8,000 messages per day (about 1,080 per hour), and Cosmos DB used 400 RU/s inside the free 1,000 RU/s.

---

## 8. Challenges and Solutions

| Challenge | Solution |
| --- | --- |
| The simulator stopped with **`ValueError: Invalid Symmetric Key`** | One device key was copied incompletely. I copied the full **Primary connection string** again from IoT Hub → Devices, and the 3 devices connected |
| I first created the **Stream Analytics job in the wrong resource group** (from an earlier assignment) | I deleted it and created it again in `cst8916-final-rg`, so all resources are in one group and can be deleted together |
| **Built-in endpoints** was not in the IoT Hub menu where I expected it (new portal layout) | I found the consumer groups under **Hub settings → Message routing → Built-in endpoints → Event Hub Details**, and added the consumer group `asa` |
| The Cosmos DB portal proposed a special test region (**East US 2 EUAP**) by default | I chose **West US 2**, and created every other resource in the same region |
| PowerShell commands failed when the window opened in my user folder | I always ran `cd` to the project folder first (the path is in quotes because it contains spaces) |
| The same window could be written twice if the job restarts | Document id `{location}-{windowEnd}`:
