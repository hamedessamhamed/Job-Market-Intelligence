import os
import sys
from pathlib import Path
from datetime import date, datetime

from dotenv import load_dotenv
from pyspark.sql import SparkSession
import psycopg2

load_dotenv()

# --------------------------------------------------
# 1. Spark configuration
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]
PARQUET_PATH = PROJECT_ROOT / "data" / "processed" / "jobs"

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

def create_spark_session():
    return (
        SparkSession.builder
        .master("local[*]")
        .appName("JobMarketWarehouseLoader")
        .config(
            "spark.hadoop.fs.file.impl",
            "org.apache.hadoop.fs.RawLocalFileSystem"
        )
        .config(
            "spark.hadoop.hadoop.native.lib",
            "false"
        )
        .config(
            "spark.hadoop.io.native.lib.available",
            "false"
        )
        .getOrCreate()
    )


# --------------------------------------------------
# 2. PostgreSQL connection
# --------------------------------------------------

def create_db_connection():
    return psycopg2.connect(
        host=os.getenv("POSTGRES_HOST", "localhost"),
        port=os.getenv("POSTGRES_PORT", "5433"),
        database=os.getenv("POSTGRES_DB", "job_market_dw"),
        user=os.getenv("POSTGRES_USER", "admin"),
        password=os.getenv("POSTGRES_PASSWORD"),
    )


# --------------------------------------------------
# 3. Helper functions
# --------------------------------------------------

def clean_value(value, default="Unknown"):
    if value is None or str(value).strip() == "":
        return default
    return str(value).strip()


def parse_datetime(value):
    if value is None:
        return None

    if isinstance(value, datetime):
        return value

    if isinstance(value, date):
        return datetime.combine(value, datetime.min.time())

    if isinstance(value, str):
        value = value.strip().replace("Z", "+00:00")
        try:
            return datetime.fromisoformat(value)
        except ValueError:
            return None

    return None


def get_date_key(cursor, date_value):
    if date_value is None:
        return None

    full_date = date_value.date()
    date_key = int(full_date.strftime("%Y%m%d"))

    cursor.execute(
        """
        INSERT INTO dw.dim_date (
            date_key,
            full_date,
            day_number,
            month_number,
            month_name,
            quarter_number,
            year_number
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (full_date) DO NOTHING;
        """,
        (
            date_key,
            full_date,
            full_date.day,
            full_date.month,
            full_date.strftime("%B"),
            (full_date.month - 1) // 3 + 1,
            full_date.year,
        ),
    )

    cursor.execute(
        "SELECT date_key FROM dw.dim_date WHERE full_date = %s;",
        (full_date,),
    )

    return cursor.fetchone()[0]


def get_dimension_key(cursor, table, key_column, value_column, value):
    cursor.execute(
        f"""
        INSERT INTO dw.{table} ({value_column})
        VALUES (%s)
        ON CONFLICT ({value_column}) DO NOTHING;
        """,
        (value,),
    )

    cursor.execute(
        f"""
        SELECT {key_column}
        FROM dw.{table}
        WHERE {value_column} = %s;
        """,
        (value,),
    )

    return cursor.fetchone()[0]


# --------------------------------------------------
# 4. Load data into the warehouse
# --------------------------------------------------

def load_warehouse():

    if not PARQUET_PATH.exists():
        raise FileNotFoundError(
            f"Parquet dataset not found: {PARQUET_PATH}"
        )

    spark = create_spark_session()
    connection = None

    try:
        print("Reading Parquet data...")

        df = spark.read.parquet(str(PARQUET_PATH))
        rows = df.collect()

        print(f"Jobs extracted from Parquet: {len(rows)}")

        connection = create_db_connection()
        cursor = connection.cursor()

        loaded_count = 0

        for row in rows:
            job = row.asDict()

            source = clean_value(job.get("source"))
            company = clean_value(job.get("company"))
            location = clean_value(job.get("location"))

            team = clean_value(job.get("team"))
            employment_type = clean_value(job.get("employment_type"))
            workplace_type = clean_value(job.get("workplace_type"))

            job_id = clean_value(job.get("job_id"), default="")
            title = clean_value(job.get("title"), default="")

            if not job_id or not title:
                continue

            description = job.get("description")
            job_url = job.get("job_url")

            fetched_at = parse_datetime(job.get("fetched_at"))
            first_seen_at = parse_datetime(job.get("first_seen_at"))

            # Dimension: Source
            source_key = get_dimension_key(
                cursor,
                "dim_source",
                "source_key",
                "source_name",
                source,
            )

            # Dimension: Company
            company_key = get_dimension_key(
                cursor,
                "dim_company",
                "company_key",
                "company_name",
                company,
            )

            # Dimension: Location
            location_key = get_dimension_key(
                cursor,
                "dim_location",
                "location_key",
                "location_name",
                location,
            )

            # Dimension: Job Type
            cursor.execute(
                """
                INSERT INTO dw.dim_job_type (
                    team,
                    employment_type,
                    workplace_type
                )
                VALUES (%s, %s, %s)
                ON CONFLICT (
                    team,
                    employment_type,
                    workplace_type
                ) DO NOTHING;
                """,
                (team, employment_type, workplace_type),
            )

            cursor.execute(
                """
                SELECT job_type_key
                FROM dw.dim_job_type
                WHERE team = %s
                  AND employment_type = %s
                  AND workplace_type = %s;
                """,
                (team, employment_type, workplace_type),
            )

            job_type_key = cursor.fetchone()[0]

            # Dimension: Date
            fetched_date_key = get_date_key(cursor, fetched_at)
            first_seen_date_key = get_date_key(cursor, first_seen_at)

            # Fact: Jobs
            cursor.execute(
                """
                INSERT INTO dw.fact_jobs (
                    job_id,
                    source_key,
                    company_key,
                    location_key,
                    job_type_key,
                    fetched_date_key,
                    first_seen_date_key,
                    title,
                    description,
                    job_url,
                    fetched_at,
                    first_seen_at
                )
                VALUES (
                    %s, %s, %s, %s, %s, %s,
                    %s, %s, %s, %s, %s, %s
                )
                ON CONFLICT (source_key, company_key, job_id)
                DO UPDATE SET
                    location_key = EXCLUDED.location_key,
                    job_type_key = EXCLUDED.job_type_key,
                    fetched_date_key = EXCLUDED.fetched_date_key,
                    first_seen_date_key = EXCLUDED.first_seen_date_key,
                    title = EXCLUDED.title,
                    description = EXCLUDED.description,
                    job_url = EXCLUDED.job_url,
                    fetched_at = EXCLUDED.fetched_at,
                    first_seen_at = EXCLUDED.first_seen_at;
                """,
                (
                    job_id,
                    source_key,
                    company_key,
                    location_key,
                    job_type_key,
                    fetched_date_key,
                    first_seen_date_key,
                    title,
                    description,
                    job_url,
                    fetched_at,
                    first_seen_at,
                ),
            )

            loaded_count += 1

        connection.commit()

        print("----------------------------------")
        print("Warehouse loading completed!")
        print(f"Jobs processed: {loaded_count}")
        print("----------------------------------")

        cursor.close()

    except Exception:
        if connection:
            connection.rollback()
        raise

    finally:
        if connection:
            connection.close()

        spark.stop()


if __name__ == "__main__":
    load_warehouse()