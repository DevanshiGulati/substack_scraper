from pymongo import MongoClient
from datetime import datetime, timezone

class MongoLogger:
    def __init__(self, uri="mongodb://localhost:27017", db_name="crawler_logs", collection_name="status_logs"):
        self.client = MongoClient(uri)
        self.db = self.client[db_name]
        self.collection = self.db[collection_name]

    def log_status(self, crawler_name: str, status: str, run_id: str):
        """
        Log the status of a crawler run in MongoDB.
        """
        doc = {
            "crawler": crawler_name,
            "status": status,
            "run_id": run_id,
            "timestamp": datetime.now(timezone.utc)  # ✅ works on all versions
        }
        self.collection.insert_one(doc)
        print(f"[MongoLogger] Logged status for {crawler_name} ({run_id}): {status}")
