
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType
)
from pyspark.sql.functions import col, trim, when

from src.storage.mongodb import collection, test_connection



import os
import sys

def create_spark_session():

    python_path = sys.executable

    os.environ["PYSPARK_PYTHON"] = python_path
    os.environ["PYSPARK_DRIVER_PYTHON"] = python_path

    spark = (
        SparkSession.builder
        .appName("JobMarketIntelligence")
        .master("local[*]")
        .config("spark.pyspark.python", python_path)
        .config("spark.pyspark.driver.python", python_path)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    print("Python Executable:", python_path)
    print("Python Version:", sys.version)

    return spark


def extract_jobs():

    print("\nConnecting to MongoDB...")

    test_connection()

    documents = list(collection.find(
        {"source": "lever"},
        {
            "_id": 0,
            "source": 1,
            "company": 1,
            "job_id": 1,
            "fetched_at": 1,
            "first_seen_at": 1,
            "raw_data": 1
        }
    ))

    print("Extracted Documents:", len(documents))

    return documents


def transform_jobs(spark, documents):

    schema = StructType([
        StructField("source", StringType(), True),
        StructField("company", StringType(), True),
        StructField("job_id", StringType(), True),
        StructField("title", StringType(), True),
        StructField("location", StringType(), True),
        StructField("team", StringType(), True),
        StructField("employment_type", StringType(), True),
        StructField("workplace_type", StringType(), True),
        StructField("description", StringType(), True),
        StructField("job_url", StringType(), True),
        StructField("fetched_at", StringType(), True),
        StructField("first_seen_at", StringType(), True)
    ])

    records = []

    for document in documents:

        job = document.get("raw_data") or {}
        categories = job.get("categories") or {}

        fetched_at = document.get("fetched_at")
        first_seen_at = document.get("first_seen_at")

        records.append({
            "source": document.get("source"),
            "company": document.get("company"),
            "job_id": document.get("job_id"),
            "title": job.get("text"),
            "location": categories.get("location"),
            "team": categories.get("team"),
            "employment_type": categories.get("commitment"),
            "workplace_type": job.get("workplaceType"),
            "description": job.get("descriptionPlain"),
            "job_url": job.get("hostedUrl"),
            "fetched_at": fetched_at.isoformat() if fetched_at else None,
            "first_seen_at": first_seen_at.isoformat() if first_seen_at else None
        })

    df = spark.createDataFrame(records, schema=schema)

    print("\nOriginal Data:")
    df.show(5, truncate=False)

    # Remove duplicate jobs
    df = df.dropDuplicates(["source", "company", "job_id"])

    # Clean string columns
    string_columns = [
        "title",
        "location",
        "team",
        "employment_type",
        "workplace_type",
        "description",
        "job_url"
    ]

    for column_name in string_columns:

        df = df.withColumn(
            column_name,
            when(
                trim(col(column_name)) == "",
                None
            ).otherwise(trim(col(column_name)))
        )

    # Remove records without essential identifiers
    df = df.filter(
        col("job_id").isNotNull() &
        col("title").isNotNull()
    )

    print("\nTransformed Data:")
    df.show(10, truncate=False)

    return df


def validate_data(df):

    print("\n========== DATA QUALITY CHECKS ==========")

    print("Total Clean Jobs:", df.count())

    print("\nNull Values:")

    for column_name in df.columns:

        null_count = df.filter(
            col(column_name).isNull()
        ).count()

        print(f"{column_name}: {null_count}")

    print("\n========== VALIDATION COMPLETED ==========")


def save_parquet(df):

    project_root = Path(__file__).resolve().parents[2]

    output_path = project_root / "data" / "processed" / "jobs"

    df.write.mode("overwrite").parquet(str(output_path))

    print("\nParquet saved successfully!")
    print("Output Path:", output_path)


def run_pipeline():

    print("=" * 50)
    print("JOB MARKET INTELLIGENCE - SPARK TRANSFORMATION")
    print("=" * 50)

    spark = create_spark_session()

    try:

        # Extract
        documents = extract_jobs()

        if not documents:
            print("No jobs found in MongoDB.")
            return

        # Transform
        clean_df = transform_jobs(spark, documents)

        # Validate
        validate_data(clean_df)

        # Load
        save_parquet(clean_df)

        print("\nPipeline Completed Successfully!")

    finally:
        spark.stop()


if __name__ == "__main__":
    run_pipeline()
