# Real-Time Stock Analytics Pipeline: Kafka, Spark & Streamlit

This project demonstrates a production-grade **End-to-End Real-Time Data Pipeline** designed to ingest, process, and visualize live stock market data. The architecture focuses on high-throughput ingestion, stream processing for anomaly detection, and a reactive dashboard for business intelligence.

---

## Project Overview
The goal was to build a robust system capable of handling live financial data. Using **Apache Kafka** as the message broker and **Apache Spark Structured Streaming** as the processing engine, the pipeline detects price anomalies in real-time and persists data in **Parquet** format for downstream analytics.

## 🏗️ System Architecture
The pipeline follows a modern **Stream Processing Architecture**:

1.  **Data Source:** Live market data (AAPL) fetched via `yfinance`.
2.  **Ingestion Layer:** Kafka Producer sends JSON-encoded stock ticks to the `stock_data` topic.
3.  **Processing Layer:** Spark Consumer performs:
    * Schema Enforcement & JSON Parsing.
    * Timestamp Normalization (`from_unixtime`).
    * **Windowing & Watermarking:** Aggregating data in 1-minute intervals.
    * **Intelligent Anomaly Detection:** Rule-based flagging of price spikes/drops.
4.  **Storage Layer:** Data is persisted in **Parquet** format with checkpointing for fault tolerance.
5.  **Visualization:** A **Streamlit** dashboard provides a live "Glass View" of market metrics.

---

## Tech Stack & Compatibility
* **Language:** Python 3.x
* **Streaming:** Apache Kafka 3.x
* **Processing:** Apache Spark 3.5.0 (PySpark)
* **Dashboard:** Streamlit & Plotly
* **Data Format:** JSON (Ingestion), Parquet (Storage)

### Engineering Challenges & Evolution
During development, several real-world engineering hurdles were overcome:
* **Compatibility:** Configured `spark-sql-kafka-0-10` JARs for seamless Spark-Kafka integration.
* **Connectivity:** Resolved PySpark gateway secret and socket errors on local environment.
* **Testing Strategy:** 1.  Validated data flow using a standard **Python Kafka Consumer**.
    2.  Verified Spark environment using a custom `test_spark.py` script.
    3.  Finalized the **Structured Streaming** logic with multi-sink output.

---

## 📂 Project Structure

### 1. Data Ingestion (`producer.py`)
Fetches real-time Apple (AAPL) stock data. It ensures data types are serializable before sending them to the Kafka cluster.
#### Console window of producer.py
<img width="706" height="428" alt="image" src="https://github.com/user-attachments/assets/158c0474-c29d-4b52-86bb-6157e4d0f180" />

### 2. Stream Processing (`spark_consumer.py`)
The engine handles complex transformations and anomaly detection logic
A rule-based real-time anomaly detection mechanism flags abnormal price movements:
- `PRICE SPIKE` → Price > 260
- `PRICE DROP` → Price < 257
- `NORMAL` → Otherwise
)
#### Console window of spark_consumer.py
<img width="804" height="620" alt="image" src="https://github.com/user-attachments/assets/fa9b0bcf-8324-4909-944d-ebdf7203e9b1" />

### 3. Analytics Dashboard (`dashboard.py`)

Reads from the Parquet sink to display:

- **Live KPI Metrics**: Current Price, Anomaly Status, Last Update.  
- **Real-Time Trend**: A Plotly line chart of the last 50 data points.  
- **Anomaly Logs**: A filtered table showing recent alerts.  

#### 📈 Visual Results

**Live Price Feed & Trends**  
Real-time movement of stock prices as processed by the Spark engine.  
<img width="1365" height="638" alt="image" src="https://github.com/user-attachments/assets/a8df410c-a076-4bd6-81a5-2620d6e2b35c" />

**Anomaly Detection Alerts**  
Automated flagging of irregular price movements for immediate action.
<img width="1323" height="328" alt="image" src="https://github.com/user-attachments/assets/2145d74f-b635-4753-829c-862e224dd130" />

## How to Run

1. **Environment Setup**  
   Start Zookeeper and Kafka Server.

2. **Verify Spark**  
   ```bash
   python test_spark.py
   ```
3.  **Start Ingestion**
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
