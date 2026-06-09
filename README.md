# Real-Time Food Delivery Operations Monitoring

## Academic Context

This project was developed as part of a Real-Time Analytics course and demonstrates the use of Apache Kafka and Apache Spark Structured Streaming for real-time operational monitoring.

## Project Overview

This project demonstrates a real-time analytics pipeline for monitoring food delivery operations. The solution simulates incoming food delivery orders, streams them through Apache Kafka, and analyzes them using Apache Spark Structured Streaming.

The objective is to show how real-time data processing can support operational monitoring, anomaly detection, and business decision-making in food delivery platforms.

---

## Business Problem

Food delivery companies need immediate visibility into operational performance. Delays, cancellations, failed deliveries, and lost orders can negatively impact customer satisfaction and company revenue.

Traditional batch processing may identify problems too late. Real-time analytics enables operators to detect issues as they occur and react quickly.

---

## Project Architecture

Producer (Python)
→ Apache Kafka
→ Spark Structured Streaming
→ Real-Time Analytics and Monitoring

---

## Technologies Used

* Python
* Apache Kafka
* Apache Spark Structured Streaming
* Docker
* Jupyter Notebook
* SQL (Spark SQL)

---

## Simulated Order Lifecycle

Each generated order follows a realistic lifecycle:

* received
* preparing
* out_for_delivery
* delivered

The simulator also generates operational issues:

* late
* cancelled
* failed
* lost

These events enable monitoring of both normal and problematic operations.

---

## Real-Time Analytics

### Operational Alerts

Detection of problematic orders:

* Late deliveries
* Cancelled orders
* Failed orders
* Lost orders

### Business KPIs

* Revenue by restaurant
* Most active restaurants
* High-value orders

### Window-Based Analytics

* Orders per minute
* Revenue per minute

These metrics provide real-time visibility into operational load and financial performance.

---

## Repository Structure

Food_delivery/

├── README.md

├── docker/
│   └── docker-compose.yml

├── kafka/
│   └── producer/
│       └── producer_docker.py

├── notebooks/
│   └── streaming_kafka.ipynb

└── screenshots/

---

## How to Run

1. Start Docker containers:

docker compose up -d

2. Start the Kafka producer:

python producer_docker.py

3. Open Jupyter Notebook.

4. Run streaming_kafka.ipynb.

5. Execute the analytics queries to monitor operations in real time.

---

## Project Outcomes

The project successfully demonstrates:

* Real-time data ingestion using Kafka
* Stream processing using Spark Structured Streaming
* Event-time analytics
* Operational alerting
* Real-time KPI monitoring
* Window-based aggregations

This solution illustrates how modern streaming architectures can support operational decision-making in food delivery businesses.
