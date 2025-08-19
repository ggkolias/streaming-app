# Sensor Data Streaming Application

A real-time streaming application that processes sensor data using Apache Spark Structured Streaming. The application reads sensor data from Kafka, calculates 1-minute averages per sensor, and publishes results back to Kafka.

## 📋 Repository Contents

✅ **Included in this repository:**
- Complete Spark streaming application (`streaming_app/spark_job.py`)
- Docker configuration for Spark job (`docker-compose.spark.yml`)
- Data models (`streaming_app/models.py`)

❌ **Not included (see setup instructions below):**
- Kafka infrastructure provided as a zip file

## Overview

This application implements the following data pipeline:
- **Input**: JSON sensor data from Kafka topic `sensor-input`
- **Processing**: 1-minute tumbling window aggregation per sensor using Apache Spark
- **Output**: Aggregated results to Kafka topic `sensor-output`

### Sample Data Format

**Input (sensor-input topic):**
```json
{
  "sensorId": "sensor-123",
  "value": 42.7,
  "timestamp": 1741032900000
}
```

**Output (sensor-output topic):**
```json
{
  "sensorId": "sensor-123",
  "windowStart": 1741032900000,
  "windowEnd": 1741032960000,
  "averageValue": 45.2
}
```

## Prerequisites

- Docker and Docker Compose
- Git
- At least 3GB RAM available for Docker containers (2GB minimum, 3GB recommended)
- No need to install Python, Java, or Apache Spark locally (all provided via Docker)

## ⚠️ Important: Missing Kafka Infrastructure

This repository contains only the **streaming application**. The **Kafka infrastructure**  is not included since the solution will be published in a public github repository.

### Required Kafka Setup

You need to create the following structure alongside this `streaming-app` directory:

```
fp                          # Just an example name of the main directory
├── streaming-app/          # This repository
└── fp-de-home-assignment/  # You need to create this
    ├── docker-compose.yml
    └── kafka/
        ├── producer.py
        ├── bootstrap_topics.txt
        └── Dockerfile.producer
```

## Project Structure

```
streaming-app/
├── docker-compose.spark.yml    # Spark job container configuration
├── README.md                   # This file
└── streaming_app/
    ├── models.py               # Pydantic data models
    └── spark_job.py            # Main Spark streaming job
```

## Setup Instructions

### Step 1: Clone and Navigate to Project

```bash
# Navigate to the streaming app directory
cd streaming-app
```

### Step 2: Start Kafka Infrastructure

First, ensure the Kafka stack is running:

```bash
# Navigate to the Kafka setup directory
cd ../fp-de-home-assignment

# Start Kafka, producer, and UI
docker compose up --build -d

# Wait 2-3 minutes for all containers to be ready
# Verify Kafka UI is accessible at: http://localhost:8080
```

### Step 3: Run the Spark Streaming Application

```bash
# Navigate back to streaming app
cd ../streaming-app

# Start the Spark job container
docker compose -f docker-compose.spark.yml up --build -d

# Monitor the logs
docker logs -f spark-job
```

## Usage

### Monitoring the Application

1. **Kafka UI**: Visit http://localhost:8080 to monitor topics and messages
2. **Spark Logs**: Follow the streaming job logs with `docker logs -f spark-job`
3. **Topic Inspection**: Check message counts and content in the Kafka UI

### Expected Behavior

- The Spark job will start processing sensor data from `sensor-input`
- Every minute, it will produce aggregated results to `sensor-output`
- Each result contains the average value for each sensor in that time window
- Values are rounded to 2 decimal places

### Stopping the Application

```bash
# Stop Spark job
docker compose -f docker-compose.spark.yml down

# Stop Kafka infrastructure (when done)
cd ../fp-de-home-assignment
docker compose down
```

## Technical Details

### Architecture

- **Apache Spark 3.5.1**: For distributed streaming processing
- **Kafka**: Message broker for data ingestion and output
- **Docker**: Containerized deployment for easy setup
- **Python**: Application logic and data processing

### Key Features

- **Rolling Windows**: 1-minute fixed-size time windows
- **Event Time Processing**: Based on message timestamps
- **Watermarking**: Handles late-arriving data (2-minute watermark)
- **Fault Tolerance**: Checkpoint-based recovery
- **Scalable**: Can be extended to multi-node Spark cluster

### Configuration

The application can be configured via command-line arguments:
- `--bootstrap-servers`: Kafka broker addresses
- `--input-topic`: Source topic name
- `--output-topic`: Destination topic name
- `--watermark`: Allowed lateness for late data

## Troubleshooting

### Common Issues

1. **Spark job not starting**: Check Docker logs for JAR download issues
2. **No output messages**: Verify Kafka topics exist and have data
3. **Connection errors**: Ensure Kafka stack is running before Spark job

### Logs and Debugging

```bash
# Check Spark job status
docker ps | grep spark

# View detailed logs
docker logs spark-job

# Check Kafka topics
docker exec broker kafka-topics --bootstrap-server localhost:9092 --list
```

## Files Overview

### Application Files
- `spark_job.py`: **Main streaming application** using Apache Spark Structured Streaming
- `models.py`: Pydantic data models for input/output validation
