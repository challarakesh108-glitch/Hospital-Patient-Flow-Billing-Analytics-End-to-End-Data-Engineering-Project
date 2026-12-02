# 🏥 Hospital Patient Flow & Billing Analytics
### End-to-End Data Engineering Project using Databricks and PySpark

## 📌 Project Overview

The **Hospital Patient Flow & Billing Analytics** project is an end-to-end Data Engineering solution developed using Databricks, PySpark, Delta Lake, and Lakeflow Spark Declarative Pipelines.

The project focuses on transforming raw hospital operational data into clean, structured, and reliable datasets for business analysis.

It uses the **Medallion Architecture (Bronze, Silver, and Gold)** to process four datasets related to patients, appointments, admissions, and billing.

The final analytical data supports hospital management in understanding patient flow, doctor workload, bed utilization, and billing performance.

## 🎯 Project Objectives

- Ingest hospital data from multiple CSV files.
- Build a data pipeline using Databricks and PySpark.
- Implement Bronze, Silver, and Gold layers.
- Clean and standardize raw data.
- Identify invalid and duplicate records.
- Separate valid and rejected records.
- Generate hospital operational analytics.
- Develop an interactive Databricks AI/BI Dashboard.
- Organize pipeline execution using Databricks Workflows.

## 🛠️ Technologies Used

| Technology | Purpose |
|---|---|
| Python | Programming language |
| PySpark | Data processing and transformation |
| Databricks | Cloud data engineering platform |
| Apache Spark | Distributed data processing |
| Delta Lake | Reliable data storage |
| Lakeflow Spark Declarative Pipelines | Data pipeline development |
| Auto Loader | Incremental data ingestion |
| Unity Catalog | Data governance and organization |
| Databricks Workflows | Pipeline orchestration |
| AI/BI Dashboard | Data visualization and reporting |

## 🏗️ Project Architecture

This project follows the Medallion Architecture.

**1. Bronze Layer – Raw Data Ingestion**

- Ingested four CSV datasets using Databricks Auto Loader.
- Preserved source records.
- Added ingestion metadata.
- Stored raw data in Bronze Delta tables.

**2. Silver Layer – Data Cleaning and Validation**

- Removed duplicate records.
- Handled missing and invalid values.
- Standardized column values.
- Converted columns into appropriate data types.
- Applied business validation rules.
- Separated valid and rejected records with rejection reasons.

**3. Gold Layer – Business Analytics**

Created analytical tables for hospital operations:

- `gold_appointment_performance`
- `gold_doctor_workload`
- `gold_bed_utilization`
- `gold_billing_summary`

These tables support reporting and business decision-making.

## 📂 Source Datasets

The project uses four synthetic CSV datasets covering hospital operations from January to June 2026 across Pune, Mumbai, and Bengaluru.

| Dataset | Description |
|---|---|
| `patients.csv` | Patient information |
| `appointments.csv` | Appointment and consultation details |
| `admissions.csv` | Patient admissions and bed information |
| `billing.csv` | Hospital billing and payment details |

**Note:** The datasets contain synthetic data and do not represent real patient records.

## 📊 Data Quality and Validation

Data quality checks were implemented to improve data reliability.

Examples include:

- Missing patient and appointment IDs.
- Duplicate patient, appointment, admission, and bill records.
- Invalid dates and timestamps.
- Invalid appointment statuses.
- Incorrect admission and discharge times.
- Invalid billing amounts.
- Payment status mismatches.

### Data Quality Results

The documented validation results are:

| Dataset | Bronze Records | Valid Records | Rejected Records |
|---|---:|---:|---:|
| Patients | 606 | 580 | 26 |
| Appointments | 3,008 | 2,958 | 50 |
| Admissions | 704 | 676 | 28 |
| Billing | 2,800 | 2,757 | 43 |

These figures are based on the supplied synthetic dataset and documented validation results.

## 📈 Gold Layer Analytics

### 1. Appointment Performance
- Total appointments.
- No-show rate.
- Average patient waiting time.
- Average appointment delay.
- Average consultation duration.
- Branch-wise appointment performance.

### 2. Doctor Workload
- Doctor-wise appointment counts.
- Completed appointments.
- Cancelled appointments.
- No-show appointments.
- Department-wise workload.

### 3. Bed Utilization
- Total admissions.
- Ward-wise admissions.
- Distinct beds used.
- Average length of stay.
- Branch-wise bed utilization.

### 4. Billing Summary
- Total billed amount.
- Insurance-covered amount.
- Patient-paid amount.
- Outstanding amount.
- Collection rate.
- Payment performance.

## 📊 Dashboard

The project includes a Databricks AI/BI Dashboard artifact for hospital operational analytics.

The dashboard is designed to help understand:

- Patient appointment performance.
- Doctor workload.
- Hospital bed utilization.
- Billing and collection performance.

Dashboard configuration and screenshots are included in the repository.

## 📁 Project Structure

```text
Hospital-Patient-Flow-Billing-Analytics/
│
├── datasets/
│   ├── admissions.csv
│   ├── appointments 2.csv
│   ├── patients (1).csv
│   └── billing.csv
│
├── healthcare/
│   ├── explorations/
│   │   └── Bronze validation.py
│   │
│   ├── images/
│   │   ├── Screenshot 1.png
│   │   ├── Screenshot 2.png
│   │   └── ...
│   │
│   └── transformations/
│       ├── Bronze_healthcare.py
│       ├── silver_healthcare.py
│       ├── gold_appointment_performance.py
│       ├── gold_doctor_workload.py
│       ├── gold_bed_utilization.py
│       ├── gold_billing_summary.py
│       ├── README.md
│       └── Healthcare Operations Analytics.lvdash.json
│
├── Hospital_Analytics_Project_Documentation.docx.pdf
├── manifest.mf
└── README.md
```

## ⚙️ Implementation Steps

1. Create a Databricks workspace.
2. Upload the four CSV datasets to the Databricks landing location.
3. Configure the required catalog, schema, and storage locations.
4. Create Bronze tables using Auto Loader.
5. Apply cleaning and validation transformations in the Silver layer.
6. Create valid and rejected records.
7. Develop Gold analytical tables using PySpark.
8. Configure Lakeflow Spark Declarative Pipelines.
9. Set up Databricks Workflows for orchestration.
10. Create and configure the AI/BI Dashboard.
11. Validate record counts and business metrics.

**Note:** The Python scripts are provided in the repository. Configure the Databricks paths, catalog, schema, and permissions according to your workspace before execution.

## 💡 Business Benefits

- Improves hospital operational visibility.
- Helps identify appointment delays.
- Provides insights into doctor workload.
- Supports better bed utilization analysis.
- Helps monitor unpaid bills and collection performance.
- Improves data quality and reporting reliability.
- Supports data-driven hospital management decisions.

## 📚 Key Learnings

Through this project, I gained practical experience in:

- Data Engineering fundamentals.
- ETL pipeline development.
- Databricks and PySpark.
- Apache Spark and Delta Lake.
- Medallion Architecture.
- Auto Loader and data ingestion.
- Data cleaning and validation.
- Lakeflow Spark Declarative Pipelines.
- Databricks Workflows.
- AI/BI Dashboard development.

## 👨‍💻 Author

**Rakesh Challa**



Special thanks to **Innomatics Research Labs** for providing the learning opportunity and practical exposure to Data Engineering concepts.

---

### 🔖 Tags

#DataEngineering #Databricks #PySpark #Python #ApacheSpark #DeltaLake #ETL #MedallionArchitecture #DataAnalytics #HealthcareAnalytics #InnomaticsResearchLabs
