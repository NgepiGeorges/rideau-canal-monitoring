# Rideau Canal Skateway · Real-time Monitoring System

**CST8916 · Remote Data and Real-time Applications · Final Project · Fall 2026**

A real-time data streaming and visualization system that monitors ice and weather conditions at three locations of the Rideau Canal Skateway in Ottawa, and shows a live safety status for skaters.

---

## Student Information

- **Name:** Georges Ndongmo Ngepi
- **Student ID:** `[YOUR STUDENT ID]`
- **Repositories:**
  - Main documentation (this repo): https://github.com/NgepiGeorges/rideau-canal-monitoring
  - Sensor simulation: https://github.com/NgepiGeorges/rideau-canal-sensor-simulation
  - Web dashboard: https://github.com/NgepiGeorges/rideau-canal-dashboard
- **Live dashboard:** `[ADD YOUR APP SERVICE URL HERE]`
- **Video demonstration:** `[ADD YOUR YOUTUBE LINK HERE]`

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
| Azure Stream Analytics | Real-time 5-minute aggregations + safety status | Standard V2, 1/3 streaming unit |
| Azure Cosmos DB for NoSQL | Stores processed windows for fast dashboard queries | Free tier discount / 400 RU/s |
| Azure Blob Storage | Archives historical aggregations | Standard LRS |
| Azure App Service | Hosts the Node.js dashboard | Free (F1), Linux, Node 20 |

---

## 3. Implementation Overview

### 3.1 IoT Sensor Simulation

Repository: [rideau-canal-sensor-simulation](https://github.com/NgepiGeorges/rideau-canal-sensor-simulation)

- Python with the **Azure IoT Device SDK**. One `IoTHubDeviceClient` per device, each with its own device connection string from `.env`.
- Each location has a baseline in `config/sensor_config.json`. Values change with a small **random walk**, so the three locations show different, realistic conditions.
- Messages are JSON (`content_type = application/json`, UTF-8) with a UTC timestamp.

Example message:

```json
{"deviceId": "sensor-nac", "location": "NAC", "timestamp": "2026-12-12T01:55:00+00:00", "iceThickness": 23.5, "surfaceTemperature": 0.7, "snowAccumulation": 10.2, "externalTemperature": -2.3}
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

- Account: Azure Cosmos DB for **NoSQL**, Free tier discount applied.
- Database **`RideauCanalDB`**, container **`SensorAggregations`**, partition key **`/location`**, 400 RU/s.
- `/location` as partition key: the dashboard asks "latest window **for one location**", so each query stays inside one partition.

Example document:

```json
{
  "id": "NAC-2026-12-12T15:30:00.0000000Z",
  "location": "NAC",
  "windowEnd": "2026-12-12T15:30:00.0000000Z",
  "avgIceThickness": 23.12,
  "minIceThickness": 22.3,
  "maxIceThickness": 24.0,
  "avgSurfaceTemperature": 0.48,
  "minSurfaceTemperature": 0.1,
  "maxSurfaceTemperature": 0.9,
  "maxSnowAccumulation": 10.6,
  "avgExternalTemperature": -2.11,
  "readingCount": 30,
  "safetyStatus": "Unsafe"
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

- Web App, Linux, **Node 20 LTS**, **Free F1**, same region as the other resources.
- App settings: `COSMOS_ENDPOINT`, `COSMOS_KEY`, `COSMOS_DATABASE`, `COSMOS_CONTAINER`.
- Deployed from GitHub with **Deployment Center** (GitHub Actions workflow).

---

## 4. Repository Links

- **Sensor simulation:** https://github.com/NgepiGeorges/rideau-canal-sensor-simulation
- **Web dashboard:** https://github.com/NgepiGeorges/rideau-canal-dashboard
- **Live dashboard:** `[ADD YOUR APP SERVICE URL HERE]`

---

## 5. Video Demonstration

**YouTube (unlisted):** `[ADD YOUR YOUTUBE LINK HERE]`

---

## 6. Setup Instructions

### Prerequisites

- Azure subscription
- Python 3.10+ and Node.js 20+
- Git and a GitHub account

### High-level setup

1. Create one resource group, and use **one region** for all resources.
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

`[EDIT AFTER YOUR RUN: replace the numbers below with what your dashboard and Cosmos DB show]`

- The simulator ran for about **`[XX]` minutes** and sent about **`[XX]`** messages (3 sensors × 6 per minute).
- Each 5-minute window holds about **30 readings per location** (`readingCount`), which matches 1 reading every 10 seconds.
- **Dow's Lake** stayed **Safe**: average ice around **`[XX]` cm** and surface around **`[XX]` °C**.
- **Fifth Avenue** stayed **Caution**: ice between 25 and 30 cm, surface between −2 and 0 °C.
- **NAC** was **Unsafe**: ice below 25 cm and a surface temperature near or above 0 °C.
- The **overall status** was therefore **Unsafe**, because it shows the worst location.

### System performance observations

- A new row appears in Cosmos DB about **5 minutes** after a window starts (the window must close first), plus a few seconds of processing.
- Blob output is written in batches, so archive files can appear up to about a minute after the Cosmos DB row.
- The dashboard queries are partition-scoped and small, so `/api/latest` answers quickly.
- Free tiers were enough: IoT Hub F1 stayed well under 8,000 messages per day, and Cosmos DB stayed within the free 1,000 RU/s.

---

## 8. Challenges and Solutions

`[EDIT: keep the ones you met, and add any real problem you had during setup]`

| Challenge | Solution |
| --- | --- |
| The same window could be written twice if the job restarts | Document id `{location}-{windowEnd}`: Cosmos DB updates the existing document instead of creating a duplicate |
| Different JSON fields between the simulator and the query | One data format, documented in the simulator README, with the same field names everywhere |
| Some Azure services were not available in every region on my subscription | I checked that all services could be created in one region before building the pipeline |
| Results appear only after a 5-minute window closes | The dashboard shows "Waiting for the first 5-minute window" and refreshes every 30 seconds |
| Keeping secrets out of GitHub | `.env` files are in `.gitignore`; only `.env.example` with placeholders is committed; Azure uses App settings |

---

## 9. AI Tools Disclosure

- **Tool:** Claude (Anthropic)
- **Purpose:** code generation (simulator, Stream Analytics query, dashboard), documentation drafting, troubleshooting Azure configuration
- **Extent:** Claude generated the first version of the code and the README text. I created and configured all the Azure resources, ran and tested the system, took the screenshots, adapted the documentation to my results, and recorded the video. I can explain every part of the code.

---

## 10. References

- Microsoft. (n.d.). *Send device-to-cloud messages with the Azure IoT device SDK for Python*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/iot-hub/
- Microsoft. (n.d.). *Introduction to Stream Analytics windowing functions*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/stream-analytics/stream-analytics-window-functions
- Microsoft. (n.d.). *Azure Cosmos DB output from Stream Analytics*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/stream-analytics/azure-cosmos-db-output
- Microsoft. (n.d.). *Blob storage and Azure Data Lake Gen2 output from Stream Analytics*. Microsoft Learn. https://learn.microsoft.com/en-us/azure/stream-analytics/blob-storage-azure-data-lake-gen2-output
- Microsoft. (n.d.). *Azure Cosmos DB JavaScript SDK (@azure/cosmos)*. Microsoft Learn. https://learn.microsoft.com/en-us/javascript/api/overview/azure/cosmos-readme
- Chart.js. (n.d.). *Chart.js documentation*. https://www.chartjs.org/docs/latest/
- Express. (n.d.). *Express 4.x API reference*. https://expressjs.com/en/4x/api.html
- Libraries: `azure-iot-device`, `python-dotenv`, `express`, `@azure/cosmos`, `dotenv`, `chart.js`
