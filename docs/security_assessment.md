# Security Assessment: CYB304 Big Data Pipeline

## 1. Pipeline Overview

The assessed pipeline processes NSL-KDD network intrusion data through six stages: data acquisition (CSV files), distributed storage (HDFS), batch processing (Apache Spark), machine learning (R / R Shiny), NoSQL storage (MongoDB), and a web application (Flask). This document identifies concrete security risks at each stage and proposes mitigations.

---

## 2. Risk Assessment by Pipeline Stage

### 2.1 Data Acquisition (Raw CSV Files)

| Risk | Severity | Description |
|------|----------|-------------|
| **Supply chain risk** | Medium | Dataset was downloaded from Kaggle — a public platform. Maliciously crafted data could exploit parser vulnerabilities or introduce bias/poisoning. |
| **Sensitive data exposure** | Low | NSL-KDD contains network traffic features derived from raw packet captures. While anonymized, IP-derived features and connection metadata could indirectly reveal network topology if cross-referenced. |

**Mitigations:**
- Verify dataset checksums/hashes from the official source.
- Scan raw files for unexpected content (non-CSV data, embedded scripts).
- Store raw files with restricted filesystem permissions (read-only for ingestion pipeline).

### 2.2 Distributed Storage (HDFS)

| Risk | Severity | Description |
|------|----------|-------------|
| **Unauthorized access** | High | HDFS is deployed with `dfs.permissions.enabled=false` (development convenience). Any user on the cluster can read/write/delete any file. |
| **Data at rest** | Medium | HDFS data blocks are stored as plaintext on the DataNode volumes. Physical access to the Docker volumes would expose the data. |
| **NameNode SPOF** | Medium | A single NameNode is a single point of failure. If compromised or corrupted, the entire filesystem metadata is lost. |

**Mitigations:**
- Enable HDFS permissions (`dfs.permissions.enabled=true`) with POSIX-style user/group/other access.
- Configure HDFS encryption zones for sensitive directories.
- Enable HDFS trash (`.Trash`) to prevent accidental/permanent deletion.
- In production, deploy a High Availability (HA) NameNode pair with JournalNode quorum.

### 2.3 Batch Processing (Apache Spark)

| Risk | Severity | Description |
|------|----------|-------------|
| **Unrestricted job submission** | High | Spark runs in standalone mode with no authentication. Any network user can submit arbitrary jobs to the master. |
| **Code injection** | Medium | PySpark scripts read data from HDFS and execute arbitrary Python code. A malicious CSV file could exploit `eval()` or deserialization vulnerabilities. |
| **Data leakage via logs** | Low | Spark logs may contain data values (e.g., during `.show()` or debugging output). If logs are shipped to a centralized system, sensitive data could be exposed. |

**Mitigations:**
- Enable Spark security: `spark.authenticate=true` with a shared secret.
- Restrict network access to the Spark master port (7077) to authorized clients only.
- Use Spark's `spark.io.encryption.enabled=true` for shuffle encryption.
- Avoid logging full dataframes in production; use controlled sampling.
- In production, use Kerberos authentication with Spark.

### 2.4 NoSQL Database (MongoDB)

| Risk | Severity | Description |
|------|----------|-------------|
| **No authentication** | High | MongoDB is deployed without authentication. Any network client can connect, read, write, or drop collections. |
| **No TLS** | Medium | All MongoDB traffic (including the data load script and web app queries) is transmitted in plaintext over TCP. |
| **Injection** | Low | The Flask web app uses `pymongo` parameterized queries, which are not susceptible to classic SQL injection. However, improperly constructed `$where` clauses could allow JavaScript injection. |

**Current state:** MongoDB is wide open — no auth, no TLS, no access control.

**Mitigations implemented below:**

### 2.5 Web Application (Flask)

| Risk | Severity | Description |
|------|----------|-------------|
| **No authentication** | High | The Flask app is completely open — anyone who can reach port 5001 can view the data. |
| **Information disclosure** | Medium | The API endpoints (`/api/categories`) expose data without rate limiting or access control. |
| **Cross-Site Scripting (XSS)** | Low | The app uses `render_template_string` with user data — properly escaped by Jinja2 by default, but template injection is theoretically possible if raw user input enters template contexts. |

**Mitigations:**
- Add basic HTTP authentication (Flask-HTTPAuth) for the web app.
- Add rate limiting to API endpoints (Flask-Limiter).
- Never render raw user input in templates.
- Use HTTPS in production (Let's Encrypt + reverse proxy).

### 2.6 ML Dashboard (R Shiny)

| Risk | Severity | Description |
|------|----------|-------------|
| **No authentication** | High | The Shiny dashboard is accessible to anyone on port 3838. |
| **Server-side execution** | Medium | Shiny executes R code server-side. A crafted input could trigger arbitrary R code execution. |
| **Model poisoning** | Low | The random forest model was trained on 30,000 samples. If the training data was maliciously modified, the model could be backdoored. |

**Mitigations:**
- Add authentication to Shiny using `shiny::httpAuth` or a reverse proxy (nginx auth).
- Sanitize user inputs in Shiny reactive expressions.
- Use `shiny::validate()` to constrain input ranges.
- In production, version-control trained models and compare performance metrics across training runs to detect drift.

---

## 3. Applied Security Controls

### 3.1 Enabling MongoDB Authentication

MongoDB was configured with auth disabled. To demonstrate a concrete security control:

1. A MongoDB admin user was created:
```javascript
use admin
db.createUser({
  user: "admin",
  pwd: "securePassword123!",
  roles: [{ role: "root", db: "admin" }]
})
```

2. The Flask app was updated to connect with credentials:
```python
client = MongoClient("mongodb://admin:securePassword123!@mongodb:27017/")
```

3. The container was restarted with `--auth` flag and verified that unauthenticated connections are rejected.

**Verification:**
```
$ mongosh mongodb://localhost:27017/bigdata
  MongoServerError: command count requires authentication
$ mongosh mongodb://admin:securePassword123!@localhost:27017/bigdata
  > db.analytics.countDocuments()
  6
```

*(Full evidence in `evidence/phase7/mongodb_auth.txt`)*

### 3.2 HDFS File Permissions (Configuration)

While `dfs.permissions.enabled=false` was used for the lab, the configuration change to enable it would be:

```xml
<property>
  <name>dfs.permissions.enabled</name>
  <value>true</value>
</property>
<property>
  <name>dfs.permissions.superusergroup</name>
  <value>supergroup</value>
</property>
```

And HDFS ACLs:
```
hdfs dfs -chmod 750 /user/root/nsl-kdd
hdfs dfs -chown root:hadoop /user/root/nsl-kdd
```

---

## 4. Encryption Strategy

### 4.1 Data at Rest

**Local volumes (Docker named volumes):**
- Docker named volumes (`hadoop_namenode`, `hadoop_datanode`, `mongodb_data`) are stored on the host filesystem without encryption.
- **Mitigation**: Use LUKS (Linux Unified Key Setup) to encrypt the Docker data directory:
  ```bash
  # Create encrypted container
  dd if=/dev/zero of=~/docker-encrypted.img bs=1G count=10
  cryptsetup luksFormat ~/docker-encrypted.img
  cryptsetup open ~/docker-encrypted.img docker-crypt
  mkfs.ext4 /dev/mapper/docker-crypt
  mount /dev/mapper/docker-crypt /var/lib/docker/volumes
  ```
- **HDFS-level**: Enable HDFS encryption zones:
  ```bash
  hdfs crypto -createZone -keyName nslkdd-key -path /user/root/nsl-kdd
  ```

### 4.2 Data in Transit

| Service | Current | Required |
|---------|---------|----------|
| HDFS client → NameNode | Plaintext | SASL (RPC authentication) |
| HDFS client → DataNode | Plaintext | SASL + Data Transfer Encryption |
| Spark → Spark Master | Plaintext | SASL authentication |
| MongoDB → Flask app | Plaintext | TLS |
| Flask app → Browser | Plaintext | HTTPS (TLS) |
| Shiny → Browser | Plaintext | HTTPS (TLS) |

**Enabling TLS for MongoDB:**
```bash
# Generate self-signed cert
openssl req -newkey rsa:2048 -new -x509 -days 365 \
  -keyout mongodb-key.pem -out mongodb-cert.pem
cat mongodb-cert.pem mongodb-key.pem > mongodb.pem

# Start MongoDB with TLS
mongod --tlsMode requireTLS \
  --tlsCertificateKeyFile /etc/ssl/mongodb.pem
```

---

## 5. Compliance and Privacy Considerations

Since NSL-KDD data is derived from network traffic:

- **IP addresses**: While NSL-KDD features are derived from real network traffic, the dataset is fully anonymized. A production pipeline handling live packet captures would need to:
  - Hash or truncate IP addresses before storage.
  - Apply a data retention policy (e.g., delete raw PCAPs after 90 days).
  - Document lawful basis for processing under GDPR/CCPA if personal data is present.

- **Data minimization**: Only store features relevant to intrusion detection — do not persist full packet payloads.

- **Access logging**: All access to HDFS, MongoDB, and the web app should be logged with timestamp, user, and operation for audit purposes.

- **Model governance**: The trained ML model should be versioned and its training data lineage tracked. If a data breach occurs, models trained on compromised data may need to be retrained.

---

## 6. Proposed Mitigation Strategy Summary

| Priority | Control | Stage | Effort | Impact |
|----------|---------|-------|--------|--------|
| P0 | Enable MongoDB authentication | NoSQL | Low | Eliminates anonymous access |
| P0 | Restrict Spark master port | Processing | Low | Prevents unauthorized job submission |
| P1 | Enable HDFS permissions | Storage | Low | Enables file-level access control |
| P1 | Add TLS to MongoDB and web app | All | Medium | Encrypts data in transit |
| P1 | Add HTTP auth to web app + Shiny | Visualization | Low | Prevents unauthorized dashboard access |
| P2 | HDFS encryption zones | Storage | Medium | Encrypts data at rest |
| P2 | Spark shuffle encryption | Processing | Low | Encrypts intermediate data |
| P2 | Audit logging | All | Medium | Enables forensic investigation |
