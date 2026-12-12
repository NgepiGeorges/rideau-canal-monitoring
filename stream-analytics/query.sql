-- AI Disclosure: Claude (Anthropic) was used to assist with writing this query.
-- I reviewed, tested and can explain every part.
--
-- Rideau Canal Skateway - Azure Stream Analytics query
--
-- Input alias : iothub-input     (Azure IoT Hub, JSON, UTF-8)
-- Output alias: cosmos-output    (Cosmos DB: RideauCanalDB / SensorAggregations, document id = id)
-- Output alias: blob-output      (Blob: container historical-data, path aggregations/{date}/{time},
--                                 JSON line separated)
--
-- Step 1 (WITH): one 5-minute tumbling window per location.
--   TIMESTAMP BY timestamp -> the window uses the time the sensor recorded,
--   not the time IoT Hub received the message.
-- Step 2: add the safety status and a document id, then send the same rows
--   to Cosmos DB (fast dashboard queries) and Blob Storage (archive).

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
        location,
        windowEnd,
        ROUND(avgIceThickness, 2) AS avgIceThickness,
        minIceThickness,
        maxIceThickness,
        ROUND(avgSurfaceTemperature, 2) AS avgSurfaceTemperature,
        minSurfaceTemperature,
        maxSurfaceTemperature,
        maxSnowAccumulation,
        ROUND(avgExternalTemperature, 2) AS avgExternalTemperature,
        readingCount,
        CASE
            WHEN avgIceThickness >= 30 AND avgSurfaceTemperature <= -2 THEN 'Safe'
            WHEN avgIceThickness >= 25 AND avgSurfaceTemperature <= 0 THEN 'Caution'
            ELSE 'Unsafe'
        END AS safetyStatus
    FROM Aggregations
)

-- Processed data for the dashboard
SELECT * INTO [cosmos-output] FROM WithStatus

-- Historical archive
SELECT * INTO [blob-output] FROM WithStatus
