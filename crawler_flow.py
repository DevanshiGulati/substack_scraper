from prefect import flow, task
from datetime import datetime
import subprocess
import uuid

from mongo_logger import MongoLogger

# Initialize Mongo logger
mongo_logger = MongoLogger()

def insert_status(crawler_name: str, status: str, run_id: str):
    """Helper to log status in MongoDB."""
    mongo_logger.log_status(crawler_name, status, run_id)

# ------------------------------
# Prefect Tasks
# ------------------------------

@task
def run_substack():
    run_id = str(uuid.uuid4())
    insert_status("substack", "started", run_id)

    try:
        result = subprocess.run(
            ["python", "substack_collector2.py", "--config", "config.yaml"],
            capture_output=True, text=True
        )
        if result.returncode == 0:
            insert_status("substack", "success", run_id)
        else:
            insert_status("substack", "failed", run_id)
            print("Substack error:", result.stderr)
    except Exception as e:
        insert_status("substack", "failed", run_id)
        print(f"Substack crashed: {e}")


@task
def run_telegram():
    run_id = str(uuid.uuid4())
    insert_status("telegram", "started", run_id)

    try:
        result = subprocess.run(
            ["python", "main.py"],  # your telegram crawler
            capture_output=True, text=True
        )
        if result.returncode == 0:
            insert_status("telegram", "success", run_id)
        else:
            insert_status("telegram", "failed", run_id)
            print("Telegram error:", result.stderr)
    except Exception as e:
        insert_status("telegram", "failed", run_id)
        print(f"Telegram crashed: {e}")


@task
def run_twitter():
    run_id = str(uuid.uuid4())
    insert_status("twitter", "started", run_id)

    try:
        result = subprocess.run(
            ["python", "twitter_crawler.py"],  # your twitter crawler
            capture_output=True, text=True
        )
        if result.returncode == 0:
            insert_status("twitter", "success", run_id)
        else:
            insert_status("twitter", "failed", run_id)
            print("Twitter error:", result.stderr)
    except Exception as e:
        insert_status("twitter", "failed", run_id)
        print(f"Twitter crashed: {e}")


# ------------------------------
# Prefect Flow
# ------------------------------

@flow(name="Crawler Orchestration Flow (Parallel)")
def crawler_flow():
    """
    Orchestrates Substack, Telegram, and Twitter crawlers.
    Runs them in parallel and logs each status in MongoDB.
    """
    print("🚀 Starting crawler flow at", datetime.now())

    # Run all crawlers in parallel
    futures = [
        run_substack.submit(),
        run_telegram.submit(),
        run_twitter.submit()
    ]

    # Wait for all to complete
    for future in futures:
        future.result()

    print("✅ Completed one set of scraping at", datetime.now())


if __name__ == "__main__":
    crawler_flow()
