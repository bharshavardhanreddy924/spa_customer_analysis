# Real-Time Customer Analytics - ACTUAL IMPLEMENTATION
## From Click to Insight: Real-Time Customer Analysis

**Team:** Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur  
**Department:** AI & ML, RV College of Engineering

---

## 🎯 TECH STACK (As Per Presentation)

### 1. **Apache Kafka** - Event Streaming
- **Purpose:** Continuous data ingestion and event streaming
- **Implementation:** Real Kafka broker running locally or on Confluent Cloud

### 2. **Apache Spark Structured Streaming** - Real-Time Processing
- **Purpose:** Stream processing, transformation, and aggregation
- **Implementation:** PySpark with Kafka integration

### 3. **Google BigQuery** - Analytical Storage
- **Purpose:** Serverless data warehousing
- **Implementation:** GCP BigQuery with streaming inserts

### 4. **Looker Studio** - Interactive Dashboards
- **Purpose:** Real-time visualization
- **Implementation:** Connected to BigQuery for live updates

---

## 📋 PREREQUISITES

### Hardware Requirements (Minimum)
- **CPU:** Intel i5 or AMD equivalent
- **RAM:** 8 GB (16 GB recommended)
- **Storage:** 100 GB available space
- **Internet:** 10+ Mbps

### Software Requirements
- **OS:** Windows 10/11 or Ubuntu 20.04+
- **Python:** 3.8 or higher
- **Java:** JDK 11 (required for Kafka & Spark)
- **Google Cloud Account:** With BigQuery enabled

---

## 🚀 STEP-BY-STEP SETUP

### Step 1: Install Java (Required for Kafka & Spark)

#### Windows:
```powershell
# Download Java 11 JDK from:
# https://www.oracle.com/java/technologies/javase-jdk11-downloads.html

# Or use Chocolatey:
choco install openjdk11

# Verify installation:
java -version
```

#### Set JAVA_HOME:
```powershell
# Add to System Environment Variables:
setx JAVA_HOME "C:\Program Files\Java\jdk-11.0.x"
```

---

### Step 2: Install Apache Kafka

#### Option A: Local Installation (Windows)

1. **Download Kafka:**
   - Visit: https://kafka.apache.org/downloads
   - Download latest binary (e.g., `kafka_2.13-3.6.0.tgz`)

2. **Extract:**
   ```powershell
   # Extract to C:\kafka
   ```

3. **Start Zookeeper:**
   ```powershell
   cd C:\kafka
   .\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
   ```

4. **Start Kafka Server (New Terminal):**
   ```powershell
   cd C:\kafka
   .\bin\windows\kafka-server-start.bat .\config\server.properties
   ```

5. **Create Topic:**
   ```powershell
   .\bin\windows\kafka-topics.bat --create --topic shopping-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
   ```

#### Option B: Confluent Cloud (Easier - Recommended)

1. Sign up: https://confluent.cloud/
2. Create a cluster (Free tier available)
3. Get API Key & Secret
4. Note Bootstrap Server URL

---

### Step 3: Setup Google Cloud BigQuery

1. **Create GCP Project:**
   - Visit: https://console.cloud.google.com/
   - Create new project: `real-time-analytics`

2. **Enable BigQuery API:**
   - Go to APIs & Services → Enable APIs
   - Search "BigQuery API" → Enable

3. **Create Service Account:**
   - IAM & Admin → Service Accounts → Create
   - Grant roles: `BigQuery Admin`
   - Create JSON key → Download as `gcp-credentials.json`

4. **Create Dataset:**
   ```sql
   -- In BigQuery Console
   CREATE SCHEMA `real-time-analytics.customer_analytics`;
   ```

5. **Create Table:**
   ```sql
   CREATE TABLE `real-time-analytics.customer_analytics.streaming_data` (
     event_id INT64,
     timestamp TIMESTAMP,
     customer_id INT64,
     age INT64,
     gender STRING,
     item_purchased STRING,
     category STRING,
     purchase_amount FLOAT64,
     location STRING,
     size STRING,
     color STRING,
     season STRING,
     review_rating FLOAT64,
     subscription_status STRING,
     payment_method STRING,
     shipping_type STRING,
     discount_applied STRING,
     promo_code_used STRING,
     previous_purchases INT64,
     preferred_payment_method STRING,
     frequency_of_purchases STRING
   );
   ```

---

### Step 4: Install Python Dependencies

```powershell
# Create virtual environment
python -m venv venv
.\venv\Scripts\activate

# Install packages
pip install pyspark==3.5.0
pip install kafka-python==2.0.2
pip install google-cloud-bigquery==3.13.0
pip install pandas==2.1.4
pip install python-dotenv==1.0.0
```

---

### Step 5: Configuration File

Create `.env` file:

```bash
# Kafka Configuration
KAFKA_BOOTSTRAP_SERVERS=localhost:9092
# OR for Confluent Cloud:
# KAFKA_BOOTSTRAP_SERVERS=pkc-xxxxx.us-east-1.aws.confluent.cloud:9092
# KAFKA_API_KEY=your_api_key
# KAFKA_API_SECRET=your_api_secret

# BigQuery Configuration
GCP_PROJECT_ID=real-time-analytics
GCP_DATASET=customer_analytics
GCP_TABLE=streaming_data
GOOGLE_APPLICATION_CREDENTIALS=./gcp-credentials.json

# Processing Configuration
STREAM_DELAY=0.5
BATCH_INTERVAL=10
```

---

## 📊 PROJECT STRUCTURE

```
LAB/
├── kafka_producer.py          # Module 1: Data Ingestion
├── spark_streaming.py         # Module 2: Stream Processing
├── bigquery_writer.py         # Module 3: Storage
├── config.py                  # Configuration
├── shopping_trends.csv        # Dataset
├── .env                       # Environment variables
├── gcp-credentials.json       # GCP Service Account Key
└── requirements.txt           # Python dependencies
```

---

## 🎯 MODULE SPECIFICATIONS

### Module 1: Kafka Producer (Data Ingestion)
- **Input:** CSV file with customer transactions
- **Process:** Stream events to Kafka topic
- **Output:** Continuous event stream

### Module 2: Spark Structured Streaming (Processing)
- **Input:** Kafka topic
- **Process:** 
  - Parse JSON events
  - Compute aggregations (sales, ratings, trends)
  - Windowed operations (10-min intervals)
- **Output:** Processed dataframes

### Module 3: BigQuery Writer (Storage)
- **Input:** Spark DataFrames
- **Process:** Batch insert to BigQuery
- **Output:** Analytical dataset

### Module 4: Looker Studio (Visualization)
- **Input:** BigQuery tables
- **Process:** Auto-refresh dashboards
- **Output:** Live KPIs and charts

---

## 🎨 LOOKER STUDIO SETUP

### After Data Flows to BigQuery:

1. **Go to Looker Studio:**
   - Visit: https://lookerstudio.google.com/

2. **Create Data Source:**
   - Click "Create" → "Data Source"
   - Select "BigQuery"
   - Choose your project: `real-time-analytics`
   - Select table: `customer_analytics.streaming_data`

3. **Create Report:**
   - Click "Create" → "Report"
   - Add charts:
     - **Scorecard:** Total Revenue, Transaction Count
     - **Bar Chart:** Sales by Category
     - **Pie Chart:** Payment Methods
     - **Time Series:** Sales Over Time
     - **Table:** Top Products

4. **Enable Auto-Refresh:**
   - Set refresh interval to 1 minute for near real-time updates

---

## 🚀 RUNNING THE SYSTEM

### Terminal 1: Start Kafka (if local)
```powershell
cd C:\kafka
.\bin\windows\kafka-server-start.bat .\config\server.properties
```

### Terminal 2: Start Producer
```powershell
cd "C:\Users\borut\Desktop\stream processing\LAB"
python kafka_producer.py
```

### Terminal 3: Start Spark Streaming
```powershell
python spark_streaming.py
```

### Terminal 4: Monitor BigQuery
```powershell
# Check BigQuery Console for incoming data
# Data will appear in real-time
```

### Browser: Open Looker Studio
- Your dashboard will auto-update every minute

---

## 📈 EXPECTED OUTCOMES

✅ **Real-time data ingestion** via Kafka  
✅ **Sub-second processing** with Spark  
✅ **Scalable storage** in BigQuery  
✅ **Live dashboards** in Looker Studio  
✅ **Reduced latency** vs batch systems  
✅ **Production-ready architecture**

---

## 🎓 DASHBOARD METRICS

### Key Performance Indicators:
1. **Total Revenue** (Real-time)
2. **Transaction Count**
3. **Average Sale Value**
4. **Category-wise Breakdown**
5. **Payment Mode Distribution**
6. **Top 5 Products**
7. **Customer Ratings**
8. **Sales Trends** (Hourly/Daily)

---

## 🔧 TROUBLESHOOTING

### Kafka Issues:
- Ensure Java 11 is installed
- Check if port 9092 is available
- Verify Zookeeper is running first

### BigQuery Issues:
- Verify service account has BigQuery Admin role
- Check JSON credentials file path
- Ensure dataset and table exist

### Spark Issues:
- Increase memory: `export SPARK_DRIVER_MEMORY=4g`
- Check Kafka connectivity
- Verify PySpark version matches

---

## 🚀 FUTURE ENHANCEMENTS

- ✨ ML-based customer segmentation
- 🔔 Real-time anomaly detection
- 📧 Automated marketing triggers
- 🌐 Kubernetes deployment
- 📱 Mobile dashboard app

---

## 📚 REFERENCES

- Apache Kafka: https://kafka.apache.org/
- Apache Spark: https://spark.apache.org/
- Google BigQuery: https://cloud.google.com/bigquery
- Looker Studio: https://lookerstudio.google.com/
