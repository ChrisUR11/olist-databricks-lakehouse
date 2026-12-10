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
```

All four stages are orchestrated as a single **Databricks Job (`olist_medallion_ml_pipeline`)** running end-to-end on Serverless compute in **3m 14s**:

![Databricks Job Pipeline](assets/pipeline_dag.png)

---

## Tech Stack

- **Platform & Governance:** Databricks Free Edition (Serverless), Unity Catalog (Schemas & Volumes), Databricks Jobs, AI/BI Dashboards
- **Storage & Processing:** Delta Lake, PySpark, Spark SQL
- **Machine Learning:** Python, scikit-learn (`Pipeline`, `ColumnTransformer`, `LogisticRegression`, `HistGradientBoostingClassifier`, Permutation Importance), pandas
- **Version Control:** GitHub synced via Databricks Git Folders

---

## Medallion Layers & Engineering Decisions

| Layer | Schema | Key Transformations & Controls |
| :--- | :--- | :--- |
| **Raw** | `olist_raw` (Volume) | Stores the 9 source Olist CSV files untouched. |
| **Bronze** | `olist_bronze` | Loads all fields as strings (`inferSchema=false`) with `multiLine=true` and `escape='"'` to prevent corrupted rows from multiline review comments. Adds `_ingested_at` and `_source_file` audit columns. |
| **Silver** | `olist_silver` | Applies safe casting (`TRY_CAST`), fixes source column typos (`product_name_length`), translates categories to English, computes package volume (`cm³`), deduplicates ~1M geolocation rows to 1 coordinate per ZIP prefix (preventing fan-out joins), and enforces an **8-rule automated Data Quality Gate** that halts the pipeline on failure. |
| **Gold** | `olist_gold` | Builds a **Star Schema** (`fct_orders`, `fct_order_items`, `dim_date`, `dim_customers`, `dim_products`, `dim_sellers`) using pre-aggregated CTEs to guarantee exact 1-row-per-order granularity, plus `ml_delivery_features` with Haversine shipping distance (`distance_km`) and strict anti-leakage assertions. |

---

## Business Analytics Dashboard

Built directly on top of `workspace.olist_gold` Delta tables to track customer satisfaction impact, monthly logistics spikes, regional bottlenecks (AL, MA, PI), and ML risk segmentation:

![Olist Lakehouse Dashboard](assets/dashboard_overview.png)

---

## Machine Learning: Delivery Delay Risk Prediction

### Validation Strategy (Anti-Leakage)
- **Feature Cutoff:** Only features known at order approval time are included (estimated delivery window, seller/customer states, Haversine distance, package weight/volume, price, freight ratio, payment installments, approval delay). Post-dispatch timestamps and review scores are explicitly blocked by automated assertions.
- **Temporal Split (Out-of-Time):** Trained on orders before **2018-06-01** and evaluated on **18,603 future orders** (`>= 2018-06-01`, actual late rate: **5.48%**).

### Model Comparison (Out-of-Time Test Set)

| Model | ROC-AUC | PR-AUC | Precision | Recall | F1-Score | TP | FP | FN | TN |
| :--- | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: | :---: |
| **LogisticRegression (Baseline)** | **0.7138** | **0.1141** | 0.0908 | **0.8224** | **0.1635** | 838 | 8,395 | 181 | 9,189 |
| **HistGradientBoosting** | 0.6931 | 0.0984 | **0.1066** | 0.3288 | 0.1609 | 335 | 2,809 | 684 | 14,775 |

**Key Modeling Takeaway:** Due to temporal distribution shift (late rates spiked above 20% in Feb–Mar 2018 and dropped to ~5.5% in Jun–Aug 2018), the regularized linear baseline generalized better to unseen future months than the gradient-boosted tree model.

### Top Predictive Features (Permutation Importance on Test ROC-AUC)

| Rank | Feature | Mean Importance | Std |
| :---: | :--- | :---: | :---: |
| 1 | `estimated_delivery_days` | 0.27754 | ±0.00617 |
| 2 | `seller_state` | 0.02571 | ±0.00542 |
| 3 | `max_item_price` | 0.01184 | ±0.00135 |
| 4 | `payment_total` | 0.01144 | ±0.00132 |
| 5 | `distinct_sellers` | 0.00498 | ±0.00275 |

### Operational Risk Tiers (`workspace.olist_gold.ml_delivery_predictions`)

| Risk Tier | Test Orders | Actual Late Rate | Lift vs. Low Tier |
| :--- | :---: | :---: | :---: |
| **Low** | 4,760 | **1.07%** | 1.0x |
| **Medium** | 9,860 | **5.73%** | 5.4x |
| **High** | 3,983 | **10.12%** | **9.5x** |

---

## Known Limitations & Future Improvements

- **Probability Calibration:** Training with `class_weight="balanced"` preserves strong relative ranking (`Low` → `High`) but inflates raw predicted probabilities; adding Platt Scaling or Isotonic Regression on a dedicated validation window would calibrate probabilities to match true delay rates.
- **External Signals:** Incorporating carrier identifiers and historical rolling seller delay rates (computed strictly prior to each order date) could further improve precision under seasonal drift.

---

## Repository Structure

```text
├── assets/
│   ├── dashboard_overview.png
│   └── pipeline_dag.png
├── notebooks/
│   ├── 01_bronze_ingestion      # Raw CSV -> Bronze Delta tables
│   ├── 02_silver_cleaning       # Cleaning, deduplication & Data Quality Gate
│   ├── 03_gold_star_schema      # Star Schema & leak-free ML feature table
│   └── 04_ml_delivery_delay     # Temporal ML training, evaluation & Gold predictions
└── README.md
```

## How to Reproduce

1. Download the [Olist Brazilian E-Commerce Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) from Kaggle.
2. In Databricks, create schema `workspace.olist_raw` and Volume `raw_files`, then upload the 9 CSV files.
3. Clone this repository via Databricks Git Folders.
4. Run notebooks `01` through `04` sequentially on Serverless compute (or orchestrate them in a Databricks Job).
