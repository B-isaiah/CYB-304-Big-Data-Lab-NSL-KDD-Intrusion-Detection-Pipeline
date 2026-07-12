import csv
import os
from collections import Counter

DATA_DIR = "data/raw/nsl-kdd"
FILES = {
    "Train": "KDDTrain+.txt",
    "Test": "KDDTest+.txt",
    "Train 20%": "KDDTrain+_20Percent.txt",
}

COLUMN_NAMES = [
    "duration", "protocol_type", "service", "flag", "src_bytes", "dst_bytes",
    "land", "wrong_fragment", "urgent", "hot", "num_failed_logins",
    "logged_in", "num_compromised", "root_shell", "su_attempted", "num_root",
    "num_file_creations", "num_shells", "num_access_files", "num_outbound_cmds",
    "is_host_login", "is_guest_login", "count", "srv_count", "serror_rate",
    "srv_serror_rate", "rerror_rate", "srv_rerror_rate", "same_srv_rate",
    "diff_srv_rate", "srv_diff_host_rate", "dst_host_count", "dst_host_srv_count",
    "dst_host_same_srv_rate", "dst_host_diff_srv_rate", "dst_host_same_src_port_rate",
    "dst_host_srv_diff_host_rate", "dst_host_serror_rate", "dst_host_srv_serror_rate",
    "dst_host_rerror_rate", "dst_host_srv_rerror_rate", "label", "difficulty"
]

print("=" * 70)
print("NSL-KDD DATASET INSPECTION REPORT")
print("=" * 70)

for key, fname in FILES.items():
    path = os.path.join(DATA_DIR, fname)
    size = os.path.getsize(path)
    print(f"\n--- {key} Set: {fname} ({size / 1024 / 1024:.2f} MB) ---")

    with open(path) as f:
        reader = csv.reader(f)
        rows = list(reader)

    n_rows = len(rows)
    n_cols = len(rows[0]) if rows else 0

    print(f"  Rows: {n_rows:,}")
    print(f"  Columns: {n_cols}")

    if n_cols == len(COLUMN_NAMES):
        print(f"  Column names match NSL-KDD standard (42 features + label + difficulty)")

    labels = [row[-2] for row in rows]
    difficulties = [row[-1] for row in rows]

    unique_labels = sorted(set(labels))
    label_counts = Counter(labels)
    attack_types = [l for l in unique_labels if l.lower() != "normal"]

    print(f"  Unique labels: {len(unique_labels)} (Normal + {len(attack_types)} attack types)")
    print(f"  Label distribution (top 10):")
    for label, count in label_counts.most_common(10):
        pct = count / n_rows * 100
        print(f"    {label:20s}: {count:>7,} ({pct:5.2f}%)")

    normal_count = label_counts.get("normal", 0)
    attack_count = n_rows - normal_count
    ratio = normal_count / attack_count if attack_count else 0
    print(f"  Normal vs Attack: {normal_count:,} / {attack_count:,} (ratio 1:{ratio:.2f})")

    na_count = sum(1 for row in rows if any(v == "" for v in row))
    print(f"  Rows with missing values: {na_count}")

    dup_count = n_rows - len(set(tuple(row) for row in rows))
    print(f"  Duplicate rows: {dup_count}")

    print(f"  Categorical features: protocol_type, service, flag")
    proto_types = sorted(set(row[1] for row in rows))
    services = sorted(set(row[2] for row in rows))
    flags = sorted(set(row[3] for row in rows))
    print(f"    protocol_type values ({len(proto_types)}): {proto_types}")
    print(f"    service values ({len(services)}): {services[:10]}... ({len(services)} total)")
    print(f"    flag values ({len(flags)}): {flags}")

print("\n" + "=" * 70)
print("KEY CHALLENGES IDENTIFIED")
print("=" * 70)
print("1. No header row in the original CSV files - column names must be assigned manually")
print("2. Class imbalance: certain attack types are rare (e.g., only a few dozen samples)")
print("3. Categorical features (protocol_type, service, flag) require encoding for ML")
print("4. Large number of features (41) with some potentially near-zero variance")
print("5. Difficulty score column (last column) may need separate handling")
print("6. String labels vs binary classification (normal vs attack) tradeoff")
