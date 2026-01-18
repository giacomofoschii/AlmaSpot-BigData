# AlmaSpot Big-Data 📊

> **Big Data Analysis & Historical Insights for University Classroom Management**

This repository contains the **Big Data** component of the **AlmaSpot** project.
While the operational Web Application handles real-time room booking, this project simulates and analyzes
**10 years of historical usage data** to calculate efficiency metrics, overcrowding indices, and spatial
waste across multiple campuses.

🔗 **Related Project:** For the operational Real-Time Web Application (Node.js/Go/MongoDB),
please refer to the [AlmaSpot Repository](https://github.com/fairlycodeparents/AlmaSpot).

---

## 🎯 Project Overview

* **Goal:** Analyze the "Efficiency Gap" between scheduled lessons (theoretical capacity) and real-world attendance (WiFi/IoT logs).
* **Tech Stack:** Python, Apache Spark (PySpark), Pandas.
* **Dataset:** Synthetic dataset generated to simulate **50 universities over 10 years** (>5GB volume), meeting the requirements for the Big Data course (University of Bologna).

## 🚀 Getting Started

* Python 3.8+
* Java 8 or 11 (required for Apache Spark)
* ~10GB of free disk space (if generating full datasets)

### 3. Data Generation (The "Fake" Big Data)

Since real historical data is confidential or unavailable in this volume, we used a generator to create a realistic **5GB+ dataset**.

## 📊 The Analytical Job

The main Spark job (**Classroom Efficiency Gap Analysis**) performs the following steps:

1. **Ingestion:** Loads `wifi_access_logs.csv` (Real attendance) and `course_schedule.csv` (Theoretical schedule).
2. **Aggregation (Shuffle #1):** Groups raw IoT logs by Room/Hour to count unique devices.
3. **Join (Shuffle #2):** Merges attendance data with the official schedule.
4. **KPI Calculation:** Computes the `Efficiency_Index` (Actual / Capacity).
5. **Final Aggregation (Shuffle #3):** Aggregates metrics by Campus and Department to identify inefficiencies.

*Optimizations included in V2: Broadcast Joins for schedule data and Pushdown Predicates.*

---

## 👤 Authors

* **Giacomo Foschi** - *giacomo.foschi3@studio.unibo.it*
* **Dilaver Shtini** - *dilaver.shtini@studio.unibo.it*
* Course: Big Data (81932) - A.Y. 2025/2026
