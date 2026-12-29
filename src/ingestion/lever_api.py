
import requests


BASE_URL = "https://api.lever.co/v0/postings"


def fetch_jobs(company):

    url = f"{BASE_URL}/{company}"

    params = {
        "mode": "json",
        "limit": 100
    }

    headers = {
        "Accept": "application/json",
        "User-Agent": "JobMarketIntelligence/1.0"
    }

    response = requests.get(
        url,
        params=params,
        headers=headers,
        timeout=30
    )

    response.raise_for_status()

    jobs = response.json()

    if not isinstance(jobs, list):
        raise ValueError("Unexpected API response format")

    return jobs


if __name__ == "__main__":

    company = "Yassir"

    jobs = fetch_jobs(company)

    print("Company:", company)
    print("Total Jobs:", len(jobs))

    for job in jobs[:5]:

        categories = job.get("categories") or {}

        print("-" * 50)
        print("Job Title:", job.get("text"))
        print("Location:", categories.get("location"))
        print("Team:", categories.get("team"))
        print("Workplace:", job.get("workplaceType"))
        print("Job ID:", job.get("id"))
