# 🚀 Job Market Intelligence
### End-to-End Data Engineering Pipeline

An end-to-end Data Engineering project that extracts real-world job postings from the Lever API, stores raw data in MongoDB, processes and validates records using Apache Spark, persists transformed data in Parquet, and loads it into a PostgreSQL Data Warehouse using a Star Schema architecture.

The pipeline is designed with **data quality, reliable ingestion, and idempotent loading** in mind.

---

## 🏗️ Architecture

```mermaid
flowchart LR
    A["Lever API"] --> B["Python Ingestion"]
    B --> C[("MongoDB")]
    C --> D["PySpark Processing"]
    D --> E["Data Cleaning & Validation"]
    E --> F[("Parquet Storage")]
    F --> G["PostgreSQL Loader"]
    G --> H[("PostgreSQL Data Warehouse")]
    H --> I["Star Schema Analytics"]

    style A fill:#2563eb,color:#fff
    style C fill:#16a34a,color:#fff
    style F fill:#7c3aed,color:#fff
    style H fill:#2563eb,color:#fff
```

---

## 🛠️ Technology Stack

| Technology | Purpose |
|---|---|
| Python | Pipeline development and API integration |
| Lever API | Job postings data source |
| MongoDB | Raw data storage and upsert operations |
| Apache PySpark | Distributed data processing and transformation |
| Parquet | Processed data storage |
| PostgreSQL | Analytical Data Warehouse |
| SQL | Star Schema and warehouse design |
| Docker Compose | PostgreSQL containerization |
| Git & GitHub | Version control |

---

## 🔄 Pipeline Workflow

### 1. Data Ingestion

- Extracts job postings from the Lever API.
- Retrieves up to 100 job postings per request.
- Validates API responses.
- Captures job metadata and timestamps.

### 2. MongoDB Storage

- Stores raw job posting documents.
- Creates a unique compound index on:
  - `source`
  - `company`
  - `job_id`
- Uses MongoDB bulk upsert operations.
- Prevents duplicate records.
- Preserves the original `first_seen_at` timestamp when existing jobs are updated.

### 3. Data Transformation with PySpark

- Extracts raw documents from MongoDB.
- Converts nested API responses into structured records.
- Removes duplicate jobs.
- Cleans string columns and handles empty values.
- Filters records missing essential identifiers.
- Performs data quality validation.

### 4. Parquet Storage

- Saves transformed data in Parquet format.
- Uses overwrite mode for the processed dataset.
- Stores output under:

```text
data/processed/jobs/
```

### 5. PostgreSQL Data Warehouse

- Reads transformed Parquet data.
- Loads records into a relational Data Warehouse.
- Uses dimension lookup and insertion logic.
- Implements PostgreSQL UPSERT operations.
- Supports idempotent warehouse loading.

---

## ⭐ Data Warehouse Design

The warehouse follows a **Star Schema** design consisting of one fact table and five dimension tables.

### Fact Table

| Table | Description |
|---|---|
| `fact_jobs` | Stores job posting records and foreign keys to dimensions |

### Dimension Tables

| Table | Description |
|---|---|
| `dim_source` | Job posting source |
| `dim_company` | Company information |
| `dim_location` | Job locations |
| `dim_job_type` | Team, employment type, and workplace type |
| `dim_date` | Date attributes for analytical queries |

### Data Integrity

The fact table uses a composite unique constraint:

```sql
UNIQUE (source_key, company_key, job_id)
```

This prevents duplicate job records within the same source and company.

---

## 🧪 Idempotency Testing

The warehouse loading process was tested by executing it multiple times using the same processed dataset.

### Test Results

| Validation | Result |
|---|---:|
| Jobs loaded | 100 |
| Rows before reload | 100 |
| Rows after reload | 100 |
| Duplicate groups | 0 |
| First seen timestamp preserved | True |
| Warehouse Idempotency | PASS |

**Result:** Re-running the warehouse loading process does not create duplicate job records.

MongoDB ingestion also uses upsert operations to avoid duplicate documents and preserve original first-seen timestamps.

---

## 📂 Project Structure

```text
Job-Market-Intelligence/
│
├── src/
│   ├── ingestion/
│   │   ├── lever_api.py
│   │   └── run_ingestion.py
│   │
│   ├── storage/
│   │   └── mongodb.py
│   │
│   ├── processing/
│   │   └── transform_jobs.py
│   │
│   └── warehouse/
│       └── load_warehouse.py
│
├── sql/
│   └── schema.sql
│
├── data/
│   └── processed/          # Generated output (Git ignored)
│
├── docker-compose.yml
├── requirements.txt
├── requirements-lock.txt
├── .env.example
├── .gitignore
├── project_structure.txt
└── README.md
```

---

## ⚙️ Installation & Setup

### Prerequisites

Make sure you have the following installed:

- Python
- Java (required by Apache Spark)
- Docker Desktop
- Git
- A MongoDB database (local or MongoDB Atlas)

### 1. Clone the Repository

```bash
git clone https://github.com/hamedessamhamed/Job-Market-Intelligence.git

cd Job-Market-Intelligence
```

### 2. Create a Virtual Environment

```bash
python -m venv venv
```

Activate it on Windows:

```powershell
.\venv\Scripts\Activate.ps1
```

### 3. Install Dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure Environment Variables

Create your local `.env` file:

```powershell
Copy-Item .env.example .env
```

Edit `.env` and configure your credentials:

```env
# MongoDB Configuration
MONGODB_URI=your_mongodb_connection_string
MONGODB_DATABASE=your_database_name
MONGODB_COLLECTION=your_collection_name

# PostgreSQL Configuration
POSTGRES_HOST=localhost
POSTGRES_PORT=5433
POSTGRES_DB=job_market_dw
POSTGRES_USER=admin
POSTGRES_PASSWORD=your_strong_password
```

**Important:** Never commit your `.env` file or expose database credentials.

### 5. Start PostgreSQL with Docker

```bash
docker compose up -d postgres
```

Verify the container:

```bash
docker compose ps
```

### 6. Create the Data Warehouse Schema

Using PowerShell:

```powershell
Get-Content sql/schema.sql | docker exec -i job_market_postgres psql -U admin -d job_market_dw
```

---

## ▶️ Running the Pipeline

Execute the following stages in order.

### Step 1 — Data Ingestion

```bash
python -m src.ingestion.run_ingestion
```

Extracts job postings from Lever API and stores them in MongoDB.

### Step 2 — Data Transformation

```bash
python -m src.processing.transform_jobs
```

Reads raw job documents, transforms them using PySpark, validates the data, and saves the output as Parquet.

### Step 3 — Data Warehouse Loading

```bash
python -m src.warehouse.load_warehouse
```

Loads the processed data into PostgreSQL using the Star Schema design and UPSERT operations.

---

## 🔮 Future Improvements

- Implement workflow orchestration using Apache Airflow.
- Add automated data quality testing.
- Integrate additional job posting APIs.
- Implement incremental data processing.
- Build interactive dashboards for job market analysis.
- Add CI/CD automation.

---

## 👨‍💻 Author

**Hamed Essam Hamed**

Computer Engineering Graduate | Aspiring Data Engineer

- GitHub: [@hamedessamhamed](https://github.com/hamedessamhamed)
- Project Repository: [Job Market Intelligence](https://github.com/hamedessamhamed/Job-Market-Intelligence)

---

⭐ If you find this project useful, feel free to star the repository!
