# kafka-healthcare-etl
Real-time streaming ETL pipeline using Apache Kafka (KRaft), Python, and MicrosoftSQL with automated data cleaning, schema validation, and Dead Letter Queue (DLQ) routing.

## Architecture

```text
messy_clinic_appointments.csv
            |
            v
   healthcare_producer.py
            |
            v
  Apache Kafka (KRaft Cluster)
     Topic: raw_patients
            |
            v
   gatekeeper_consumer.py
      (Clean & Validate)
       /              \
      /                \
 [Valid]            [Invalid / DLQ]
    |                      |
    v                      v
Microsoft SQL Server     MinIO (S3)
DB: HealthcareETL    Bucket: healthcare-dlq
Table: patient_info  Format: JSON objects
```

## Tech Stack

- **Message Broker:** Apache Kafka (KRaft mode, 3-broker cluster)
- **Stream Processing:** Python (`confluent-kafka`, `pandas`, `re`)
- **Relational Database:** Microsoft SQL Server (`pyodbc`, ODBC Driver 17)
- **Dead Letter Queue (DLQ):** MinIO (S3-compatible object storage, `minio` Python SDK)
- **Containerization:** Docker and Docker Compose

## Data Cleaning and Validation Logic

The `gatekeeper_consumer.py` service acts as a data quality gatekeeper before persistence:

- **Critical Fields (DLQ Routing):** Records missing `patient_name`, `appointment_date`, or `billing_amount`, or failing regex/type parsing, are flagged and routed as raw JSON files to the `healthcare-dlq` bucket in MinIO (`dlq_event_<event_id>_<timestamp>.json`).
- **Currency Normalization:** Extracts currency symbols/codes (`$`, `USD`, `€`, `EUR`, `£`, `GBP`, `Rs`, `₹`, `INR`) via regex and converts all billing amounts to EUR.
- **Gender Standardization:** Maps variations (`m`, `male`, `1`, `f`, `female`, `0`) to `M` or `F`.
- **Boolean Standardization:** Normalizes `follow_up_required` values (`1`, `y`, `yes`, `0`, `n`, `no`) to `True`/`False` (`BIT` in SQL Server).
- **Date Formatting:** Parses `appointment_date` and `booking_date` into `YYYY-MM-DD`.
- **Idempotency:** SQL inserts check for existing `event_id` values before inserting to prevent duplicate records.

## Project Structure

```text
kafka-healthcare-etl/
├── healthcare/
│   ├── healthcare_producer.py    # Reads raw CSV and streams events to Kafka
│   └── gatekeeper_consumer.py    # Consumes, cleans, validates, and routes data
├── docker-compose.yml            # Kafka (KRaft) and MinIO services
├── .gitignore
├── LICENSE
└── README.md
```

## Prerequisites

- Docker and Docker Compose
- Python 3.10+
- Microsoft SQL Server (e.g., SQL Server Express) and ODBC Driver 17 for SQL Server

## Setup and Usage

### 1. Start Infrastructure (Kafka and MinIO)

```bash
docker-compose up -d
docker start minio
docker compose exec kafka-broker-1 /opt/kafka/bin/kafka-topics.sh --create --topic raw_patients --partitions 4 --replication-factor 3 --bootstrap-server kafka-broker-1:29092
```

- **Kafka Brokers:** `localhost:9092`, `localhost:9093`, `localhost:9094`
- **MinIO S3 API:** `http://localhost:9000`
- **MinIO Web Console:** `http://localhost:9001` (default credentials: `minioadmin` / `minioadmin`)

### 2. Initialize SQL Server Database

Run the following T-SQL script in SQL Server Management Studio (SSMS):

```sql
CREATE DATABASE HealthcareETL;
GO

USE HealthcareETL;
GO

IF OBJECT_ID('patient_info', 'U') IS NOT NULL
    DROP TABLE patient_info;
GO

CREATE TABLE patient_info (
    event_id            INT PRIMARY KEY,
    patient_id          INT,
    patient_name        NVARCHAR(100),
    age                 INT,
    gender              NVARCHAR(10),
    appointment_date    DATE,
    booking_date        DATE,
    doctor_name         NVARCHAR(100),
    department          NVARCHAR(50),
    currency            NVARCHAR(10),
    billing_amount      DECIMAL(10, 2),
    follow_up_required  BIT
);
```

### 3. Install Python Dependencies

```bash
python -m venv venv
venv\Scripts\activate
pip install confluent-kafka pandas pyodbc minio
```

### 4. Configure Connections

Update the SQL Server instance name in `healthcare/gatekeeper_consumer.py` if needed:

```python
conn = pyodbc.connect(
    'DRIVER={ODBC Driver 17 for SQL Server};'
    r'SERVER=YOUR_SERVER\SQLEXPRESS;'
    'DATABASE=HealthcareETL;'
    'Trusted_Connection=yes;'
    'TrustServerCertificate=yes;'
)
```

### 5. Run the Pipeline

Start the consumer in one terminal:

```bash
python healthcare/gatekeeper_consumer.py
```

Start the producer in a second terminal:

```bash
python healthcare/healthcare_producer.py
```

### 6. Verify Results

- **Valid Records:** Query `SELECT * FROM HealthcareETL.dbo.patient_info;` in SSMS.
- **Invalid Records (DLQ):** Open `http://localhost:9001` and inspect the `healthcare-dlq` bucket.

## License

This project is licensed under the MIT License. See the `LICENSE` file for details.
