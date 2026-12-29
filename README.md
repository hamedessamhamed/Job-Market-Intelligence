\# Job Market Intelligence – Data Engineering Pipeline



An end-to-end Data Engineering project that extracts job postings from the Lever API, stores raw data in MongoDB, transforms and validates data using Apache Spark, stores processed data in Parquet format, and loads it into a PostgreSQL Data Warehouse using a Star Schema design.



\## Architecture



```mermaid

flowchart TD

&#x20;   A\[Lever API] --> B\[Python Ingestion]

&#x20;   B --> C\[(MongoDB)]

&#x20;   C --> D\[PySpark Transformation]

&#x20;   D --> E\[Data Cleaning \& Validation]

&#x20;   E --> F\[Parquet Storage]

&#x20;   F --> G\[PostgreSQL Warehouse]

&#x20;   G --> H\[Star Schema Analytics]

```



\## Technology Stack



\- \*\*Python\*\* – Pipeline development and API integration.

\- \*\*Lever API\*\* – Job postings data source.

\- \*\*MongoDB\*\* – Raw data storage and upsert operations.

\- \*\*Apache PySpark\*\* – Data transformation and cleaning.

\- \*\*Parquet\*\* – Processed data storage.

\- \*\*PostgreSQL\*\* – Analytical Data Warehouse.

\- \*\*Docker Compose\*\* – PostgreSQL environment.

\- \*\*Git \& GitHub\*\* – Version control.



\## Pipeline Workflow



\### 1. Data Ingestion

\- Extracts job postings from the Lever API.

\- Retrieves up to 100 job postings per request.

\- Validates the API response.



\### 2. MongoDB Storage

\- Stores raw job posting documents.

\- Uses a unique compound index on source, company, and job ID.

\- Implements upsert operations to prevent duplicate records.

\- Preserves `first\_seen\_at` when existing jobs are updated.



\### 3. Data Transformation

\- Extracts job information from MongoDB.

\- Uses PySpark to clean and transform the data.

\- Removes duplicate jobs.

\- Handles empty string values.

\- Filters records without essential identifiers.



\### 4. Parquet Storage

\- Saves transformed job data in Parquet format.

\- Stores processed data under `data/processed/jobs`.



\### 5. PostgreSQL Data Warehouse

\- Loads processed Parquet data into PostgreSQL.

\- Uses a Star Schema design.

\- Implements idempotent loading using PostgreSQL UPSERT operations.



\## Data Warehouse Design



The warehouse contains one fact table and five dimension tables.



\*\*Fact Table\*\*

\- `fact\_jobs`



\*\*Dimension Tables\*\*

\- `dim\_source`

\- `dim\_company`

\- `dim\_location`

\- `dim\_job\_type`

\- `dim\_date`



The fact table uses a unique constraint on:



`(source\_key, company\_key, job\_id)`



\## Idempotency Testing



The pipeline was tested by running the warehouse loading process multiple times.



| Validation | Result |

|---|---:|

| Jobs loaded | 100 |

| Rows before reload | 100 |

| Rows after reload | 100 |

| Duplicate groups | 0 |

| First seen timestamp preserved | True |

| Warehouse Idempotency | PASS |



MongoDB ingestion also uses upsert operations and preserves the original `first\_seen\_at` timestamp.



\## Project Structure



```text

Job\_Market\_Intelligence/

│

├── src/

│   ├── ingestion/

│   │   ├── lever\_api.py

│   │   └── run\_ingestion.py

│   │

│   ├── storage/

│   │   └── mongodb.py

│   │

│   ├── processing/

│   │   └── transform\_jobs.py

│   │

│   └── warehouse/

│       └── load\_warehouse.py

│

├── sql/

│   └── schema.sql

│

├── data/

│   └── processed/

│

├── docker-compose.yml

├── requirements.txt

├── requirements-lock.txt

├── .env

├── .gitignore

└── README.md

```



\## Setup and Execution



\### 1. Clone the repository



```bash

git clone <YOUR\_GITHUB\_REPOSITORY\_URL>

cd Job\_Market\_Intelligence

```



\### 2. Create a virtual environment



```bash

python -m venv venv

```



Activate it on Windows:



```powershell

.\\venv\\Scripts\\Activate.ps1

```



\### 3. Install dependencies



```bash

pip install -r requirements.txt

```



\### 4. Configure environment variables



Create a `.env` file containing:



```env

MONGODB\_URI=your\_mongodb\_connection\_string

MONGODB\_DATABASE=your\_database\_name

MONGODB\_COLLECTION=your\_collection\_name



POSTGRES\_HOST=localhost

POSTGRES\_PORT=5433

POSTGRES\_DB=job\_market\_dw

POSTGRES\_USER=admin

POSTGRES\_PASSWORD=your\_password

```



\### 5. Start PostgreSQL



```bash

docker compose up -d postgres

```



\### 6. Create the Data Warehouse schema



```powershell

Get-Content sql/schema.sql | docker exec -i job\_market\_postgres psql -U admin -d job\_market\_dw

```



\### 7. Run the ingestion pipeline



```bash

python -m src.ingestion.run\_ingestion

```



\### 8. Run Spark transformation



```bash

python -m src.processing.transform\_jobs

```



\### 9. Load the PostgreSQL warehouse



```bash

python -m src.warehouse.load\_warehouse

```



\## Future Improvements



\- Automate pipeline scheduling.

\- Add automated data quality tests.

\- Support additional job posting APIs.

\- Build analytical dashboards.



\## Author



\*\*Hamed Essam Hamed\*\*



GitHub: \[hamedessamhamed](https://github.com/hamedessamhamed)

