# Mini-ETRM Data Engineering Pipeline

An end-to-end data engineering project that demonstrates a metadata-driven ETL pipeline for a fictional Energy Trading and Risk Management (ETRM) system using Azure Data Factory, Azure Data Lake Storage Gen2, and PySpark.

## Project Overview

This project processes energy trading data through a **Bronze → Silver → Gold** architecture.

It uses metadata-driven ingestion to load multiple source files, PySpark for data cleaning and transformation, and ADF pipelines to orchestrate the workflow.

## Data Flow

```text
                SOURCE DATA (CSV)
        ┌──────────┬────────────┬──────────────┐
        │ trades   │ commodities│ counterparties│
        └──────────┴────────────┴──────────────┘
                       │
                       ▼
              ┌─────────────────┐
              │  BRONZE LAYER   │
              │                 │
              │ Raw CSV ingestion│
              │ Metadata-driven │
              │ ADF pipeline    │
              └─────────────────┘
                       │
                       ▼
              ┌─────────────────┐
              │  SILVER LAYER   │
              │                 │
              │ PySpark cleaning│
              │ Data validation │
              │ Duplicate checks│
              │ Valid / Quarantine│
              └─────────────────┘
                       │
                       ▼
              ┌─────────────────┐
              │   GOLD LAYER    │
              │                 │
              │ Business-level  │
              │ aggregations    │
              │                 │
              │ Daily Trade     │
              │ Summary         │
              │                 │
              │ Commodity       │
              │ Summary         │
              └─────────────────┘
                       │
                       ▼
              ANALYTICAL DATA
                  (Parquet)
```

## Repository Structure

```text
Mini-ETRM-Data-Pipeline/
│
├── data/
│   ├── source/                 # Sample source CSV files
│   ├── config/                 # Ingestion configuration
│   └── expected_output/        # Expected output samples
│
├── adf/
│   ├── pipeline/               # Bronze, Silver and Gold pipelines
│   ├── dataset/                # ADF dataset definitions
│   ├── linkedService/          # Service connection definitions
│   ├── dataflow/               # Data flow resources (if applicable)
│   └── trigger/                # Trigger definitions
│
├── scripts/
│   ├── generate_sample_data.py # Generates sample trading data
│   ├── silver/
│   │   └── transform_silver.py
│   └── gold/
│       └── transform_gold.py
│
├── config/                     # Project configuration
│
├── deployment/                 # Deployment-related files
│
├── .github/
│   └── workflows/              # CI/CD workflow definitions
│
└── README.md
```

## Pipeline Components

| Layer | Technology | Responsibility |
|---|---|---|
| Bronze | Azure Data Factory | Metadata-driven ingestion of raw CSV files |
| Silver | PySpark | Data cleaning, validation and quarantine |
| Gold | PySpark | Business aggregations and analytical datasets |
| Storage | Azure Data Lake Storage Gen2 | Stores data across all three layers |
| Orchestration | Azure Data Factory | Coordinates pipeline execution |

## Gold Outputs

- **Daily Trade Summary:** Completed trade counts, buy/sell quantities and total trade value by date.
- **Commodity Summary:** Completed trade counts, quantities, trade value and weighted average trade price by commodity.

## Technologies Used

- Azure Data Factory (ADF)
- Azure Data Lake Storage Gen2 (ADLS Gen2)
- Azure Databricks
- PySpark
- Python
- Git & GitHub
- JSON

<img width="921" height="545" alt="image" src="https://github.com/user-attachments/assets/ed69abfe-9178-4b0c-ae3b-93f06816e90d" />


## Project Status

The project includes the ADF pipeline definitions and PySpark transformation scripts maintained in GitHub. It is designed to demonstrate the architecture, implementation and orchestration of an Azure-based data engineering workflow.

**Note:** The pipeline has been developed as a repository-based project. Execution against a live Azure environment has not yet been performed.
