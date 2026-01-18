# AlmaSpot Analytics 📊

> **Big Data Analysis & Historical Insights for University Classroom Management**

Technical documentation for the **AlmaSpot Big Data** project.

While the operational [AlmaSpot Web Application](https://github.com/fairlycodeparents/AlmaSpot) handles real-time
room booking and search, this project focuses on **long-term offline analytics**. It utilizes **Apache Spark** to
process massive historical datasets, simulating 10 years of usage across 50 universities.

---

## 🎯 Project Goals

The main objective is to calculate the **"Efficiency Gap"** of university campuses by comparing the theoretical
schedule (academic planning) with real-world IoT/Wi-Fi logs (actual attendance).

### Key Metrics
* **Efficiency Gap:** The discrepancy between enrolled students (expected) and physical presence (actual).
* **Overcrowding Index:** Identification of rooms where attendance exceeds safety capacity.
* **Spatial Waste:** Quantification of heating/lighting waste in underutilized large halls.

---

## 🛠 Technical Architecture

This project is designed to handle **Volume** and **Complexity** requirements (>5GB Data, Multiple Shuffles).

### 1. Data Ingestion (Synthetic)
Since real historical data is unavailable at this scale, we developed a custom **Data Generator** to produce:
* **`wifi_access_logs.csv` (>5GB):** Raw IoT logs from access points (timestamp, device_id, room_id).
* **`course_schedule.csv` (~200MB):** Official academic calendar and room capacity.

### 2. The Spark Job Strategy
The core analysis is performed via PySpark jobs involving **3 distinct Shuffles**:
1.  **Aggregation:** Grouping raw IoT logs by `Room` and `Hour` to count unique devices.
2.  **Join:** Merging the aggregated attendance data with the official schedule (Shuffle on `RoomID` + `Time`).
3.  **Final Aggregation:** Rolling up statistics by `Campus` and `Department`.

---

[View Source Code on GitHub](https://github.com/giacomofoschii/AlmaSpot-BigData)

## 🔗 Related Links

* [AlmaSpot web-app repository](https://github.com/fairlycodeparents/AlmaSpot)
* [Big Data course repository](https://github.com/unibo-bigdata/lab-cse-25-26)

## 👤 Authors

* **Giacomo Foschi** - *giacomo.foschi3@studio.unibo.it*
* **Dilaver Shtini** - *dilaver.shtini@studio.unibo.it*
