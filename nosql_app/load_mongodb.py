from pymongo import MongoClient
import csv
from collections import Counter

client = MongoClient("mongodb://admin:SecurePass123!@mongodb:27017/")
db = client["bigdata"]

db["analytics"].drop()
db["samples"].drop()
db["metadata"].drop()

with open("/data/processed/test_nslkdd.csv") as f:
    reader = csv.DictReader(f)
    test_rows = list(reader)

label_counts = Counter(r["label"] for r in test_rows)
attack_categories = {
    "normal": "normal", "neptune": "DoS", "back": "DoS", "smurf": "DoS",
    "pod": "DoS", "teardrop": "DoS", "satan": "Probe", "ipsweep": "Probe",
    "portsweep": "Probe", "nmap": "Probe", "guess_passwd": "R2L",
    "warezclient": "R2L", "warezmaster": "R2L", "imap": "R2L",
    "ftp_write": "R2L", "multihop": "R2L", "phf": "R2L", "spy": "R2L",
    "buffer_overflow": "U2R", "rootkit": "U2R", "loadmodule": "U2R", "perl": "U2R"
}

cat_stats = {}
for label, count in label_counts.items():
    cat = attack_categories.get(label, "unknown")
    if cat not in cat_stats:
        cat_stats[cat] = {"count": 0, "samples": []}
    cat_stats[cat]["count"] += count

for cat, stats in cat_stats.items():
    db["analytics"].insert_one({
        "category": cat,
        "count": stats["count"],
        "percentage": round(stats["count"] / len(test_rows) * 100, 2)
    })

sample_size = 100
sampled = test_rows[:sample_size]
for row in sampled:
    doc = {
        "duration": int(row["duration"]),
        "protocol_type": row["protocol_type"],
        "service": row["service"],
        "flag": row["flag"],
        "src_bytes": int(row["src_bytes"]),
        "dst_bytes": int(row["dst_bytes"]),
        "label": row["label"],
        "is_attack": int(row["is_attack"]),
        "difficulty": int(row["difficulty"])
    }
    db["samples"].insert_one(doc)

db["metadata"].insert_one({
    "dataset": "NSL-KDD",
    "test_samples": len(test_rows),
    "classes": len(label_counts),
    "categories": len(cat_stats),
    "description": "Network intrusion detection dataset with analytics results"
})

print("=== Categories ===")
for doc in db["analytics"].find().sort("count", -1):
    print(f"  {doc['category']:10s}: {doc['count']:>6} ({doc['percentage']}%)")

print(f"\n=== Samples loaded: {db['samples'].count_documents({})} ===")
print(f"=== MongoDB load complete ===")
client.close()
