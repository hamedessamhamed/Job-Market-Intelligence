
import os
from datetime import datetime, timezone

from pymongo import MongoClient, UpdateOne
from dotenv import load_dotenv

load_dotenv()

client = MongoClient(
    os.getenv("MONGODB_URI"),
    serverSelectionTimeoutMS=5000
)

db = client[os.getenv("MONGODB_DATABASE")]

collection = db[os.getenv("MONGODB_COLLECTION")]


def test_connection():
    client.admin.command("ping")
    print("MongoDB Connected Successfully!")


def save_jobs(jobs, company):

    collection.create_index(
        [("source", 1), ("company", 1), ("job_id", 1)],
        unique=True
    )

    now = datetime.now(timezone.utc)

    operations = []

    for job in jobs:

        job_id = job.get("id")

        if not job_id:
            continue

        document = {
            "source": "lever",
            "company": company,
            "job_id": job_id,
            "fetched_at": now,
            "raw_data": job
        }

        operation = UpdateOne(
            {
                "source": "lever",
                "company": company,
                "job_id": job_id
            },
            {
                "$set": document,
                "$setOnInsert": {
                    "first_seen_at": now
                }
            },
            upsert=True
        )

        operations.append(operation)

    if not operations:
        return None

    result = collection.bulk_write(
        operations,
        ordered=False
    )

    return result


if __name__ == "__main__":
    test_connection()
    print("Database:", db.name)
    print("Collection:", collection.name)
    client.close()
