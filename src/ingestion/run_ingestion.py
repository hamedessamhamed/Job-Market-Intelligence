
from src.ingestion.lever_api import fetch_jobs
from src.storage.mongodb import save_jobs, test_connection, collection


def run_pipeline():

    company = "Yassir"

    print("=" * 50)
    print("JOB MARKET INTELLIGENCE PIPELINE")
    print("=" * 50)

    # Step 1: Connect to MongoDB
    test_connection()

    # Step 2: Extract Jobs
    print("\nExtracting jobs...")

    jobs = fetch_jobs(company)

    print("Extracted Jobs:", len(jobs))

    # Step 3: Load into MongoDB
    print("\nLoading jobs into MongoDB...")

    result = save_jobs(jobs, company)

    if result:
        print("Inserted:", result.upserted_count)
        print("Updated:", result.modified_count)
        print("Matched:", result.matched_count)

    # Step 4: Validate
    total = collection.count_documents({
        "source": "lever",
        "company": company
    })

    print("\nTotal Jobs in MongoDB:", total)

    print("\nPipeline Completed Successfully!")


if __name__ == "__main__":
    run_pipeline()
