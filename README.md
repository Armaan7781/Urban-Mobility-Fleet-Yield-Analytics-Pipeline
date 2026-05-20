# Urban Mobility Fleet Yield Analytics Pipeline (NYC TLC Data)

## 📌 Business Case & Project Overview
This project simulates an operational business intelligence workflow for a ride-hailing/quick-commerce platform. Using real-world transactional data from the NYC Taxi & Limousine Commission (~3 Million raw rows pre-sampled to a 250,000 performance subset), this pipeline cleans, structures, and transforms raw transportation metrics into an analytical semantic layer.

The core objective is to evaluate fleet productivity, isolate high-revenue geographic corridors, and understand user tipping behavior to drive capacity management decisions.

---

## 🛠️ Tech Stack & Architecture
* **Ingestion & Data Preparation:** Python (Pandas, PyArrow, Requests) inside VS Code.
* **Storage & Relational Modeling:** Microsoft SQL Server Express (SSMS) utilizing high-throughput bulk loading configurations.
* **Semantic Modeling:** T-SQL Views implementing a denormalized Star Schema framework.

---

## 📂 Repository Structure
* `Portfolio.py`: Automated Python pipeline that handles secure cloud data ingestion, handles local database provisioning latency safely, filters data anomalies (e.g., negative fares, zero distances), and bulk-inserts records via PyODBC.
* `analytics_layer.sql`: T-SQL script establishing the database semantic layer, calculating core analyst indices (Revenue per Mile, Fare per Minute), and denormalizing geographic dimensions.

---

## 📊 Core Business Metrics Calculated
To drive operational decisions, the SQL analytical view engineers the following metrics:
1. **Revenue Per Mile (Yield):** `Total Revenue / Trip Distance` — Used to identify the most profitable geographic zones for driver positioning.
2. **Fare Per Minute (Utilization Efficiency):** `Base Fare / Trip Duration` — Evaluates how effectively delivery/ride time translates to platform revenue.
3. **Distance Segments:** Categorizes trips into Short, Medium, and Long Haul to evaluate operational efficiency by route types.

-----------------------------------------------------------------------------------------------------------------------------------------------------------
