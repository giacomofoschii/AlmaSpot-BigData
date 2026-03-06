# AlmaSpot Analytics 📊

> **Big-Data analysis & historical insights for university classroom management**

Technical documentation for the **AlmaSpot Big-Data** project.

While the operational [AlmaSpot web application](https://github.com/fairlycodeparents/AlmaSpot) handles real-time room booking and search, this project focuses on **long-term offline analytics**. It utilizes **Scala and Apache Spark** to process massive historical datasets, simulating 10 years of usage across 50 universities.

---

> 💻 **Technical API documentation** > The Scala source code is fully documented. Our CI/CD pipeline automatically generates the API documentation for all classes and methods.
> 👉 **[Click here to view the API Documentation (Scaladoc)](api/index.html)**

---

## 🎯 Project goals

The main objective is to calculate the **"efficiency gap"** of university campuses by comparing the theoretical schedule (academic planning) with real-world IoT/Wi-Fi logs (actual attendance).

### Key metrics
* **Efficiency gap:** the discrepancy between enrolled students (expected) and physical presence (actual).
* **Ghost bookings & energy waste:** identification of rooms heavily underutilized (<10% attendance) causing severe heating/lighting waste in large halls.
* **Overcrowding index:** identification of rooms where attendance exceeds safety capacity.

---

## 🛠 Technical architecture

This project is designed to handle **volume** and **complexity** requirements (>5GB Data) using a distributed **Scala Enterprise** architecture.

### 1. Data ingestion (synthetic)
Since real historical data is unavailable at this scale, we developed a custom **data generator** to produce:
* **`wifi_logs.csv` (>5.5GB):** raw IoT logs from access points (timestamp, device_id, room_id).
* **`course_schedule.csv` (~200MB):** official academic calendar and room capacity.
* **`room_features.csv` (<1MB):** technical data for energy consumption calculations.

### 2. The Spark job strategy
The core analysis is split into two distinct Spark jobs, designed to showcase different Spark APIs and optimization techniques:

* **Job 1: classroom efficiency (Dilaver Shtini)** implemented natively using the **DataFrame API** to leverage the *catalyst optimizer*. It handles the deduplication of multi-device students and calculates the real vs. expected occupancy rate.
    * *Optimizations:* uses `reduceByKey` equivalents for map-side combining and **broadcast joins** to send the schedule table to all worker nodes, completely avoiding the network shuffle of the 5.5GB fact table.

* **Job 2: energy waste analysis (Giacomo Foschi)** implemented using the **RDD API** for granular, low-level control. It isolates "ghost courses" and computes the wasted kWh based on room size and energy class.
    * *Optimizations:* applies **pushdown predicates** to filter irrelevant courses instantly. It uses **caching** (`StorageLevel.MEMORY_AND_DISK`) to reuse intermediate datasets across multiple actions, and a **top-K ranking** (`takeOrdered`) to sort the worst energy wasters without a massive global shuffle.

---

[View source code on GitHub](https://github.com/giacomofoschii/AlmaSpot-BigData)

## 🔗 Related links

* [AlmaSpot web-app repository](https://github.com/fairlycodeparents/AlmaSpot)
* [Big-Data course repository](https://github.com/unibo-bigdata/lab-cse-25-26)

## 👤 Authors

* **Giacomo Foschi** - *giacomo.foschi3@studio.unibo.it*
* **Dilaver Shtini** - *dilaver.shtini@studio.unibo.it*
