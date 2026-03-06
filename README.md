# AlmaSpot Big-Data

> **Big-Data analysis & historical insights for university space and energy management**

This repository contains the **Big Data** component of the **AlmaSpot** project.
While the operational web application handles real-time room booking, this project simulates and analyzes **10 years of historical usage data** across multiple campuses to calculate efficiency metrics, identify overcrowding, and quantify spatial and energy waste.

**Related project:** for the operational real-time web application (Node.js/Go/MongoDB), please refer to [AlmaSpot](https://github.com/fairlycodeparents/AlmaSpot).

---

## Project overview

* **Goal:** analyze the "efficiency gap" between scheduled lessons (theoretical capacity) and real-world attendance (WiFi/IoT logs), while identifying "ghost bookings" that cause severe energy waste.
* **Tech stack:** **Scala 2.12**, **Apache Spark 3.5**, **Gradle**, Spotless (Scalafmt), Python, Apache Spark (PySpark), Pandas.
* **Requirements met:** the project satisfies the Big-Data course requirements (university of Bologna) by processing a **>5GB dataset** and implementing at least two heavily shuffled Spark jobs, each delivered in a naïve (V1) and optimized (V2) version.

---

## The datasets (synthetic generation)

Since real historical data of this volume is confidential, we built a Python data generator to simulate 10 years of university life. The generated dataset consists of three main entities:

1. **`wifi_logs.csv` (fact table - ~5.5 GB)**
    * *Description:* raw AP connection logs. Crucially, it tracks both `device_id` and `user_id` to simulate students connected with multiple devices simultaneously.
    * *Schema:* `timestamp, access_point_id, device_id, user_id, signal_strength`
2. **`course_schedule.csv` (dimension table - ~200 MB)**
    * *Description:* The official university lecture schedule.
    * *Schema:* `course_id, room_id, start_time, end_time, expected_students`
3. **`room_features.csv` (dimension table - <1 MB)**
    * *Description:* technical data for energy consumption calculations.
    * *Schema:* `room_id, capacity, square_meters, energy_consumption_kwh`

---

## The Analytical Jobs

The analysis is split into two distinct Spark Jobs, each targeting different optimization challenges (Network/Shuffle vs. Memory/CPU Bottlenecks).

### Job 1: classroom efficiency & overcrowding (Dilaver Shtini)
**Goal:** calculate the true room occupancy rate by deduplicating users and comparing actual presence with the official schedule. Implemented using **DataFrame API**.

* **Shuffle steps:**
  1. Deduplication (`distinct` users)
  2. Aggregation (counts per room/hour)
  3. Join (with schedule)

| Feature           | V1 (naïve implementation)                                                                      | V2 (optimized implementation)                                                                              |
|:------------------|:-----------------------------------------------------------------------------------------------|:-----------------------------------------------------------------------------------------------------------|
| **Aggregation**   | Uses **`groupByKey()`**, loading all values into memory lists before counting.                 | Uses **`reduceByKey(_+_)`** for map-side combining, drastically reducing network shuffle.                  |
| **Join strategy** | **Shuffle join**, moving both the massive log table and the schedule table across the network. | **Broadcast join**, sending the smaller schedule table to all nodes to avoid shuffling the 5GB fact table. |
| **Deduplication** | Global `distinct()` or `groupBy` on `user_id`.                                                 | Optimized approximate counting (`approx_count_distinct`) or optimized partition aggregation.               |

### Job B: ghost bookings & energy waste (Giacomo Foschi)
**Goal:** identify scheduled lectures with <10% attendance and calculate the resulting energy waste (kWh) based on room features. Implemented using **RDD API**.

* **Shuffle steps:**
    1. Join (empty courses with room features)
    2. Global sorting/ranking (top 10 biggest energy wasters)

| Feature     | V1 (naïve implementation)                                                                          | V2 (optimized implementation)                                                                                       |
|:------------|:---------------------------------------------------------------------------------------------------|:--------------------------------------------------------------------------------------------------------------------|
| **Caching** | Re-computes the intermediate "ghost courses" RDD twice (once for total metrics, once for ranking). | Uses **`persist(MEMORY_AND_DISK)`** to store the intermediate dataset in RAM/disk and reuse it instantly.           |
| **Ranking** | Uses **`sortByKey()`** globally, moving all records to a single reducer to find the Top 10.        | Uses **`takeOrdered(10)`** (opt-K pattern) to find local tops per partition, sending only 10 records to the driver. |
| **Metrics** | Uses an extra Map + Reduce job to calculate total wasted kWh.                                      | Uses an **accumulator** to sum the wasted kWh globally during existing transformations at zero extra cost.          |

---

## How to run
The project is built using **Gradle** to ensure a reproducible environment. You need **Java 8** installed on your system.

### 1. Code formatting & linting
We enforce a strict code style using Spotless and Scalafmt. Before pushing your code, run:
```bash
# Auto-format all Scala files
./gradlew spotlessApply

# Verify that code compiles and passes style checks
./gradlew check
```

### 2. Local execution (development)
To test the pipeline locally on your machine (ensure datasets are in the correct path and .master("local[*]") is enabled in Main.scala):
```bash
./gradlew run
```

### 3. Cluster execution (production)
To generate the "fat JAR" to submit the application to a Spark/HDFS cluster:
```bash
./gradlew shadowJar
```

The compiled artifact will be located in build/libs/AlmaSpot-BigData-all.jar and can be submitted using spark-submit.

### Documentation
The source code is fully documented. Our CI/CD pipeline automatically generates the API documentation (Scaladoc) and publishes it via GitHub Pages.
View the [API Documentation (Scaladoc)](https://giacomofoschii.github.io/AlmaSpot-BigData/api/index.html)

## Authors
* **Giacomo Foschi** - *giacomo.foschi3@studio.unibo.it*
* **Dilaver Shtini** - *dilaver.shtini@studio.unibo.it*
* Course: Big Data (81932) - A.Y. 2025/2026 - University of Bologna
