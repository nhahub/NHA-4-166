# ⚡ Power Consumption Data Lake & Metadata Management

An end-to-end Big Data project developed as part of the **DEPI x Huawei Big Data Track**.

This project demonstrates how to build a complete data pipeline using **Azure Data Lake Storage Gen2**, **Apache Spark**, and **Apache Atlas** for data ingestion, transformation, metadata management, schema registration, classifications, and data lineage.

---

# 📌 Project Overview

The project processes household power consumption datasets stored in Azure Data Lake.

The pipeline performs:

- Data ingestion into Azure Data Lake Storage Gen2
- Data cleaning and transformation using Apache Spark
- Aggregation of household power consumption
- Metadata registration in Apache Atlas
- Automatic dataset classification
- Schema registration
- End-to-end data lineage generation

---

# 🏗 Architecture

```
                    Azure Data Lake
               +----------------------+
               |       RAW Zone       |
               +----------------------+
                          |
                          |
                          ▼
                 Apache Spark ETL
          (Cleaning & Aggregation)
                          |
                          ▼
               +----------------------+
               |    CURATED Zone      |
               +----------------------+
                          |
                          ▼
                  Apache Atlas
        Metadata • Schema • Lineage
```

---

# 🚀 Technologies Used

- Python
- Apache Spark
- Azure Data Lake Storage Gen2
- Apache Atlas
- REST API
- Azure SDK for Python
- Databricks / Synapse Spark
- Docker

---

# 📂 Project Structure

```
atlas-integration/

│
├── register_all_datasets.py
├── apply_classifications.py
├── create_process_type.py
├── create_lineage.py
├── create_aggregation.py
├── create_schema_type.py
├── create_schema_relationship.py
├── register_curated_schemas.py
├── cleanup_atlas.py
├── clear_classifications.py
├── adls_reader.py
├── config.example.py
│
├── utils/
│
└── README.md
```

---

# ⚙️ Features

## Data Registration

Automatically scans Azure Data Lake and registers every dataset into Apache Atlas.

---

## Metadata Management

Each dataset contains:

- Name
- Qualified Name
- Description
- Container
- GUID

---

## Data Classification

Supported classifications include:

- Raw
- Curated
- CSV
- JSON
- Spark
- Energy
- Aggregated

---

## Schema Management

Automatically registers dataset schemas including:

- Column Name
- Data Type
- Column Position

---

## Data Lineage

Creates complete lineage between datasets and Spark processes.

### Spark Cleaning

```
Raw Datasets
        │
        ▼
 Spark Cleaning
        │
        ▼
cleaned_power_data
cleaned_power_data_csv
json_cleaned_data
```

### Average Consumption

```
cleaned_power_data
json_cleaned_data
        │
        ▼
Average Consumption Aggregation
        │
        ▼
avg_consumption
avg_consumption_csv
json_avg_consumption
```

---

# 📊 Metadata Workflow

```
Azure Data Lake
        │
        ▼
Dataset Registration
        │
        ▼
Metadata
        │
        ▼
Classification
        │
        ▼
Schema Registration
        │
        ▼
Lineage Generation
```

---

# ▶️ Running the Project

## 1. Install Requirements

```bash
pip install -r requirements.txt
```

---

## 2. Configure Azure

Create

```
config.py
```

Example

```python
ACCOUNT_NAME = "your_storage_account"

ACCOUNT_KEY = "your_storage_key"

ATLAS_URL = "http://localhost:21000"

USERNAME = "admin"

PASSWORD = "admin"
```

---

## 3. Register Datasets

```bash
python register_all_datasets.py
```

---

## 4. Apply Classifications

```bash
python apply_classifications.py
```

---

## 5. Create Spark Process Type

```bash
python create_process_type.py
```

---

## 6. Generate Lineage

```bash
python create_lineage.py
```

---

## 7. Create Aggregation Lineage

```bash
python create_aggregation.py
```

---

## 8. Register Schemas

```bash
python register_curated_schemas.py
```

---

# 📈 Results

✔ Registered all datasets inside Apache Atlas

✔ Metadata management

✔ Automated dataset classifications

✔ Dataset schema registration

✔ End-to-end Spark lineage

✔ Azure Data Lake integration

✔ Metadata automation using Python

---

# 📷 Screenshots

Include screenshots of:

- Azure Data Lake
- Apache Atlas Dashboard
- Data Lineage
- Dataset Metadata
- Schema Columns
- Classifications

---

# 👥 Team

| Name | Role |
|------|------|
| Ahmed Mohammed Asran | Team Leader / Spark & Apache Atlas Integration |
| Ahmed Ibrahim Fouad | Team Member |
| Yousef Reda Hassan | Team Member |
| Ahmed Mohamed Zaky | Team Member |
| Rawan Ayman Saber | Team Member |
| Habiba Essam Abdelmonaem | Team Member |

---

# 🎯 Project Outcome

This project demonstrates how modern Big Data technologies can be integrated to build a complete metadata management solution that supports:

- Data Governance
- Metadata Management
- Data Catalog
- Data Lineage
- Schema Discovery
- Automated Dataset Registration

---

## DEPI x Huawei Big Data Track

Developed as part of the Digital Egypt Pioneers Initiative (DEPI) in collaboration with Huawei.