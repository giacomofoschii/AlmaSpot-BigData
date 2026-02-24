# AlmaSpot Big-Data 📊


> **Big Data Analysis & Historical Insights for University Space and Energy Management**

This repository contains the **Big Data** component of the **AlmaSpot** project. 
While the operational Web Application handles real-time room booking, this project simulates and analyzes **10 years of historical usage data** across multiple campuses to calculate efficiency metrics, identify overcrowding, and quantify spatial and energy waste.

🔗 **Related Project:** For the operational Real-Time Web Application (Node.js/Go/MongoDB), please refer to [AlmaSpot](https://github.com/fairlycodeparents/AlmaSpot).

---

## 🎯 Project Overview

* **Goal:** Analyze the "Efficiency Gap" between scheduled lessons (theoretical capacity) and real-world attendance (WiFi/IoT logs), while identifying "Ghost Bookings" that cause severe energy waste.
* **Tech Stack:** Python, Apache Spark (PySpark), Pandas.
* **Requirements Met:** The project satisfies the Big Data course requirements (University of Bologna) by processing a **>5GB dataset** and implementing at least two heavily shuffled Spark Jobs, each delivered in a Naïve (V1) and Optimized (V2) version.

---

## 💾 The Datasets (Synthetic Generation)

Since real historical data of this volume is confidential, we built a Python data generator to simulate 10 years of university life. The generated dataset consists of three main entities:

1. **`wifi_logs.csv` (Fact Table - ~5.5 GB)**
   * *Description:* Raw AP connection logs. Crucially, it tracks both `device_id` and `user_id` to simulate students connected with multiple devices simultaneously.
   * *Schema:* `timestamp, access_point_id, device_id, user_id, signal_strength`
2. **`course_schedule.csv` (Dimension Table - ~200 MB)**
   * *Description:* The official university lecture schedule.
   * *Schema:* `course_id, room_id, start_time, end_time, expected_students`
3. **`room_features.csv` (Dimension Table - <1 MB)**
   * *Description:* Technical data for energy consumption calculations.
   * *Schema:* `room_id, capacity, square_meters, energy_consumption_kwh`

---

## ⚙️ The Analytical Jobs

The analysis is split into two distinct Spark Jobs, each targeting different optimization challenges (Network/Shuffle vs. Memory/CPU Bottlenecks).

### Job A: Classroom Efficiency & Overcrowding (Student A)
**Goal:** Calculate the true room occupancy rate by deduplicating users and comparing actual presence with the official schedule.

* **Shuffle Steps:** 1. Deduplication (`distinct` users)
  2. Aggregation (counts per room/hour)
  3. Join (with schedule)

| Feature | V1 (Naïve Implementation) 🐢 | V2 (Optimized Implementation) 🚀 |
| :--- | :--- | :--- |
| **Aggregation** | Uses **`groupByKey()`**, loading all values into memory lists before counting. | Uses **`reduceByKey(_+_)`** for map-side combining, drastically reducing network shuffle. |
| **Join Strategy** | **Shuffle Join**, moving both the massive log table and the schedule table across the network. | **Broadcast Join**, sending the smaller schedule table to all nodes to avoid shuffling the 5GB fact table. |
| **Deduplication** | Global `distinct()` or `groupBy` on `user_id`. | Optimized approximate counting (`approx_count_distinct`) or optimized partition aggregation. |

### Job B: Ghost Bookings & Energy Waste (Student B)
**Goal:** Identify scheduled lectures with <10% attendance and calculate the resulting energy waste (kWh) based on room features.

* **Shuffle Steps:**
  1. Join (empty courses with room features)
  2. Global Sorting/Ranking (Top 10 biggest energy wasters)

| Feature | V1 (Naïve Implementation) 🐢 | V2 (Optimized Implementation) 🚀 |
| :--- | :--- | :--- |
| **Caching** | Re-computes the intermediate "Ghost Courses" RDD twice (once for total metrics, once for ranking). | Uses **`persist(MEMORY_AND_DISK)`** to store the intermediate dataset in RAM/Disk and reuse it instantly. |
| **Ranking** | Uses **`sortByKey()`** globally, moving all records to a single reducer to find the Top 10. | Uses **`takeOrdered(10)`** (Top-K pattern) to find local tops per partition, sending only 10 records to the driver. |
| **Metrics** | Uses an extra Map + Reduce job to calculate total wasted kWh. | Uses an **Accumulator** to sum the wasted kWh globally during existing transformations at zero extra cost. |

---

## 🚀 How to Run

*(Add instructions here on how to setup the environment, run the data generator, and submit the spark jobs using `spark-submit`)*

## 👤 Authors

* **Giacomo Foschi** - *giacomo.foschi3@studio.unibo.it*
* **Dilaver Shtini** - *dilaver.shtini@studio.unibo.it*
* Course: Big Data (81932) - A.Y. 2025/2026 - University of Bologna
