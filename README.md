# Real-Time Stock Analytics Pipeline: Kafka, Spark & Streamlit

This project demonstrates a production-grade **end-to-end real-time data pipeline** designed to ingest, process, and visualize live stock market data. The architecture focuses on high-throughput ingestion, real-time stream processing for anomaly detection, and a reactive dashboard for business intelligence.

---

## Project Overview

The goal of this project is to build a robust system capable of handling live financial data streams. Using **Apache Kafka** as the message broker and **Apache Spark Structured Streaming** as the processing engine, the pipeline detects price anomalies in real time and persists processed data in **Parquet** format for downstream analytics and visualization.

---

## System Architecture

The pipeline follows a modern **stream processing architecture**:

1. **Data Source:** Live market data (AAPL) fetched using `yfinance`.
2. **Ingestion Layer:** A Kafka Producer publishes JSON-encoded stock ticks to the `stock_data` topic.
3. **Processing Layer:** Spark Structured Streaming performs:
   - Schema enforcement and JSON parsing  
   - Timestamp normalization using `from_unixtime`  
   - **Windowing & watermarking:** Aggregation over 1-minute event-time windows  
   - **Anomaly detection:** Rule-based flagging of abnormal price movements  
4. **Storage Layer:** Processed data is persisted in **Parquet** format with checkpointing for fault tolerance.
5. **Visualization Layer:** A **Streamlit** dashboard provides a real-time analytical view of market activity.

---

## Tech Stack & Compatibility

- **Language:** Python 3.x  
- **Streaming Platform:** Apache Kafka 3.x  
- **Processing Engine:** Apache Spark 3.5.0 (PySpark)  
- **Dashboard:** Streamlit, Plotly  
- **Data Formats:** JSON (ingestion), Parquet (storage)

---

## Engineering Challenges & Evolution

During development, several real-world engineering challenges were addressed:

- **Compatibility:** Configured `spark-sql-kafka-0-10` JARs for seamless Spark–Kafka integration.
- **Connectivity:** Resolved PySpark gateway, socket, and local environment issues.
- **Testing Strategy:**
  1. Validated data flow using a standard Python Kafka consumer  
  2. Verified Spark setup with a custom `test_spark.py` script  
  3. Finalized Structured Streaming logic with multi-sink output  

---

## 📂 Project Structure

### 1. Data Ingestion (`producer.py`)

Fetches real-time Apple (AAPL) stock data and ensures all fields are properly serialized before publishing messages to the Kafka cluster.

**Producer Console Output**  
<img width="706" height="428" alt="Producer Console" src="https://github.com/user-attachments/assets/158c0474-c29d-4b52-86bb-6157e4d0f180" />

---

### 2. Stream Processing (`spark_consumer.py`)

Handles real-time transformations, event-time processing, and anomaly detection using Spark Structured Streaming.

A rule-based anomaly detection mechanism is implemented as a baseline approach:

- `PRICE SPIKE` → Price > 260  
- `PRICE DROP` → Price < 257  
- `NORMAL` → Otherwise  

This logic serves as a simple and interpretable starting point, with clear scope for extension to statistical or machine learning–based methods.

**Spark Consumer Console Output**  
<img width="804" height="620" alt="Spark Consumer Console" src="https://github.com/user-attachments/assets/fa9b0bcf-8324-4909-944d-ebdf7203e9b1" />

---

### 3. Analytics Dashboard (`dashboard.py`)

Reads data from the Parquet sink and provides:

- **Live KPI Metrics:** Current price, anomaly status, and last update time  
- **Real-Time Trend:** Plotly line chart showing the last 50 processed records  
- **Anomaly Logs:** Filtered table displaying recent anomaly alerts  

---

## 📈 Visual Results

**Live Price Feed & Trends**  
Real-time visualization of stock price movements processed by Spark.  
<img width="1365" height="638" alt="Live Price Trend" src="https://github.com/user-attachments/assets/a8df410c-a076-4bd6-81a5-2620d6e2b35c" />

**Anomaly Detection Alerts**  
Automated detection and highlighting of irregular price behavior.  
<img width="1323" height="328" alt="Anomaly Alerts" src="https://github.com/user-attachments/assets/2145d74f-b635-4753-829c-862e224dd130" />

---

## How to Run

1. **Environment Setup**  
  ```bash
  Start Zookeeper and Kafka broker.
```

3. **Verify Spark**
   ```bash
   python test_spark.py
    ```

4.  **Start Ingestion**
   ```bash
   python producer.py
```
4.  **Start Processing**
   ```bash
   python spark_consumer.py
```
5. **Launch Dashboard**
  ```
bash streamlit run dashboard.py
```

Author
Engr. Aliza Memon
