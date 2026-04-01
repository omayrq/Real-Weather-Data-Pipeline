CREATE DATABASE IF NOT EXISTS weather;

CREATE TABLE IF NOT EXISTS weather.readings (
    city        String,
    timestamp   DateTime,
    temperature Float32,
    humidity    Float32,
    pressure    Float32,
    wind_speed  Float32,
    description String
) ENGINE = MergeTree()
ORDER BY (city, timestamp);