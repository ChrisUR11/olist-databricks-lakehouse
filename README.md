# Olist E-Commerce Lakehouse & Delivery Delay Prediction (Databricks)

End-to-end Data Lakehouse and Machine Learning pipeline built on **Databricks Free Edition** using the **Medallion Architecture (Bronze → Silver → Gold)**, **Delta Lake**, **Unity Catalog**, **PySpark/Spark SQL**, and **scikit-learn**.

The project ingests ~100K real Brazilian e-commerce orders from the public Olist dataset, enforces automated data quality gates, models an analytical Star Schema, and predicts delivery delays *at order approval time* without data leakage.

---

## Architecture & Orchestration

```mermaid
flowchart LR
    A["Raw CSVs (9 files)<br/>Unity Catalog Volume"] --> B["01_bronze_ingestion<br/>Delta Tables (Raw + Audit)"]
    B --> C["02_silver_cleaning<br/>Typed, Deduplicated + Quality Gate"]
    C --> D["03_gold_star_schema<br/>Star Schema + Leak-Free ML Features"]
    D --> E["04_ml_delivery_delay<br/>Out-of-Time ML + Risk Tiers"]
    D --> F["Databricks AI/BI Dashboard"]
    E --> F
