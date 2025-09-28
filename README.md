# 🚀 End-to-End Data Engineering Pipeline (PySpark + Databricks + dbt)

## 📖 Overview
This project demonstrates an **end-to-end data engineering pipeline** built using:
- **Databricks (Community Edition)** for Bronze & Silver layer ingestion/transformations with PySpark  
- **dbt Cloud** for Gold layer analytics models, testing, and documentation  
- **Medallion Architecture** (Bronze → Silver → Gold) to progressively refine and serve data  

The pipeline ingests raw data, cleans and transforms it, applies data quality checks, and produces **analytics-ready fact & dimension tables** for BI and reporting.

---

**Layers:**
- **🥉 Bronze**: Raw data ingestion from source into Delta tables (PySpark in Databricks)  
- **🥈 Silver**: Cleaned & normalized data (casting, deduplication)  
- **🥇 Gold**: Business-ready fact & dimension tables (dbt models)  

---

## ⚙️ Tech Stack
- **Databricks Community Edition** (PySpark, Delta Lake)  
- **dbt Cloud** (SQL transformations, tests, lineage)  
- **Python**, **SQL**  
