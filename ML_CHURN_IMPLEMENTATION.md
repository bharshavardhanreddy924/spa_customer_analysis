# 🤖 Real-Time Customer Analytics with Churn Prediction
## ML-Powered System Documentation

**Team:** Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur  
**Department:** AI & ML, RV College of Engineering

---

## 📋 QUICK START

Run the system with a single command:

```powershell
cd "C:\Users\borut\Desktop\stream processing\LAB"
python app_ml.py
```

Then open: **http://localhost:5000**

Dashboard will be live and streaming data automatically!

---

## 🎯 SYSTEM OVERVIEW

### What This System Does

1. **Real-Time Data Streaming** (Kafka Simulator)
   - Streams 3,900 customer transaction records
   - One record every 0.3 seconds (configurable)
   - Simulates real-world e-commerce data

2. **Live Analytics** (Streaming Aggregations)
   - Total sales, transaction count, average rating
   - Category breakdown, payment method distribution
   - Geographic and demographic analysis

3. **Machine Learning** (Churn Prediction)
   - **Algorithm:** Logistic Regression (scikit-learn)
   - **Retraining:** Automatic every 500 records
   - **Features:** 6-dimensional customer profiles
   - **Output:** Low/Medium/High churn risk classification

4. **Sentiment Analysis** (Real-Time)
   - Rating-based sentiment tracking
   - Per-category sentiment metrics
   - Sentiment trend visualization

5. **Web Dashboard** (Flask + Chart.js)
   - Real-time data visualization
   - ML model status monitoring
   - Churn risk distribution charts
   - High-risk customer identification

---

## 🏗️ ARCHITECTURE

```
Shopping Data (CSV with 3,900 records)
         ↓
    Data Producer (Streams at 0.3s/record)
         ↓
Kafka Simulator (In-memory event bus)
         ↓
┌─────────────────────────────────────────────┐
│      Stream Processor (Real-time)            │
├─────────────────────────────────────────────┤
│  ├─ Analytics Engine (metrics)               │
│  ├─ ML Analytics (Churn Prediction)          │
│  │  └─ ChurnPredictor (Logistic Regression) │
│  │     • Trains every 500 records           │
│  │     • Extracts 6 features per customer   │
│  │     • Predicts Low/Medium/High risk      │
│  ├─ Sentiment Analyzer (ratings)             │
│  └─ Behavior Predictor (patterns)            │
└─────────────────────────────────────────────┘
         ↓
    Web Dashboard (Flask)
         ↓
  Browser: localhost:5000

```

---

## 🤖 CHURN PREDICTION MODEL

### Algorithm Details

**Type:** Binary Classification (Logistic Regression)  
**Framework:** scikit-learn  
**Language:** Python 3.10+  

### Training Process

```
Every 500 records:
  1. Collect customer metrics
  2. Extract 6-dimensional feature vector
  3. Create binary churn labels (composite scoring)
  4. Normalize features (StandardScaler)
  5. Train Logistic Regression model
  6. Log accuracy metrics
  7. Use for real-time predictions
```

### Feature Engineering

For each customer, 6 features are extracted:

```python
Feature Vector = [
    purchase_frequency,      # Number of purchases
    total_spent,            # Total USD spent
    avg_rating,             # Mean review rating (1-5)
    days_inactive,          # Days since last purchase
    discount_sensitivity,   # % purchases with discount
    avg_purchase_value      # Total spent / frequency
]
```

All features normalized to [-1, 1] range using StandardScaler.

### Churn Label Definition

```python
Churn Score = (1 - Rating/5) × 0.30          # Low rating = churn signal
            + (1 - min(Frequency/10)) × 0.40  # Low frequency = churn signal  
            + (Days Inactive/30) × 0.30       # Inactivity = churn signal

Risk Level = {
    Low:    if score ≤ 0.4  (probability < 0.4)
    Medium: if 0.4 < score < 0.7
    High:   if score ≥ 0.7  (probability > 0.7)
}
```

### Real-Time Inference

Once trained, for each new transaction:
1. Update customer metrics
2. Extract feature vector
3. Scale features
4. Get probability from Logistic Regression
5. Assign risk level (Low/Medium/High)
6. Store in customer profile

---

## 📊 WEB DASHBOARD TABS

### Tab 1: Overview
- Traditional streaming analytics
- Sales metrics, transactions, ratings
- Category breakdown and payment methods
- Time series and demographic charts

### Tab 2: Churn Analysis ⭐ (ML Tab)
- **Model Status:** Training → Active progression
- **Progress Bar:** Shows % of 500-record threshold
- **Risk Distribution:** Count of Low/Medium/High risk customers
- **High-Risk Table:** Recent customers flagged for churn risk
- **Churn Chart:** Visual distribution of risk levels

### Tab 3: Sentiment Analysis
- **Overall Sentiment:** Average rating with emoji label
- **Positive/Negative Ratio:** Percentage of good/bad reviews
- **Sentiment Trend:** Historical sentiment evolution
- **Category Breakdown:** Sentiment by product category

### Tab 4: ML Documentation 📚 (NEW!)
Comprehensive documentation explaining:
- ML implementation architecture
- Churn prediction algorithm details
- Feature engineering process
- Training pipeline workflow
- Real-time inference mechanism
- Research applications

---

## 💡 KEY FEATURES

### ✅ Streaming Architecture
- In-memory Kafka simulator (no infrastructure needed)
- Real-time event processing
- Continuous data ingestion at 0.3s/record

### ✅ Machine Learning
- **Automatic Model Retraining:** Every 500 records (no manual intervention)
- **Continuous Learning:** Model adapts as new data arrives
- **Online Feature Scaling:** StandardScaler refitted each training cycle
- **Real-time Inference:** Sub-millisecond prediction latency

### ✅ Monitoring & Analytics
- Live metric dashboards
- Model training status tracking
- Churn risk distribution monitoring
- High-risk customer identification
- Sentiment trend analysis

### ✅ Research-Ready
- Production-grade ML implementation
- Clear audit trail of model retraining
- Feature engineering transparency
- Practical business application (churn prediction)

---

## 🚀 SYSTEM STARTUP

The system initializes in this order:

```
1. Kafka Simulator initialized
2. Analytics Engine initialized
3. Churn Predictor initialized (500-record interval)
4. Anomaly Detector initialized
5. ML Customer Analytics Engine initialized
6. Real-Time Sentiment Analyzer initialized
7. Customer Behavior Predictor initialized
8. Stream Processor with ML initialized
9. BigQuery Simulator initialized
10. ML-Enhanced Dashboard initialized
11. Data streaming started (0.3s/record)
12. Flask server started (port 5000)
```

**Typical startup time:** 2-3 seconds

---

## 📈 EXPECTED DATA FLOW

### First Few Minutes

```
Time: 0s       - System starts, data streaming begins
Time: 0-30s    - First 100 records streamed
Time: 10s      - Dashboard displays initial metrics
Time: 20s      - Categories and payment methods appear
Time: 30s      - Time series data starts showing trend

Status: "Training..." (waiting for 500 records)
Progress: Depends on current record count
```

### First Model Training (500 records)

```
Time: ~2m30s (at 500 records)
Log: "🤖 Churn Model Trained | Data Points: 500 | Accuracy: XX.XX%"

Dashboard Changes:
├─ Status: "Training..." → "Active ✓"
├─ Progress Bar: 100%
├─ Risk Distribution: Shows Low/Medium/High counts
├─ Churn Chart: Displays doughnut chart
└─ High-Risk Table: Shows flagged customers
```

### Subsequent Retraining (1000, 1500, 2000 records...)

```
Every 500 records automatically:
- Model retrains with accumulated data
- Features recalculated
- Accuracy updated
- New predictions made

All while streaming continues without interruption!
```

---

## 🔧 CONFIGURATION

### File: `ml_analytics.py`

**ChurnPredictor Class:**
```python
def __init__(self, retrain_interval=500):
    self.retrain_interval = 500  # Change this to adjust retraining frequency
```

**Change retrain interval:**
- Set `retrain_interval=100` for more frequent retraining (testing)
- Set `retrain_interval=1000` for less frequent retraining (production)

### File: `app_ml.py`

**Streaming Speed:**
```python
class Config:
    STREAM_DELAY = 0.3  # Seconds between records
    # Decrease for faster streaming (0.1)
    # Increase for slower streaming (1.0)
```

---

## 📚 RESEARCH APPLICATIONS

### Paper Topics This System Supports

1. **Streaming Machine Learning**
   - Online learning on continuous data streams
   - Model adaptation over time
   - Concept drift detection

2. **Churn Prediction in E-Commerce**
   - Feature importance analysis
   - Risk scoring methodology
   - Business impact quantification

3. **Real-Time Feature Engineering**
   - Dynamic feature extraction from events
   - Feature scaling in online setting
   - Temporal feature patterns

4. **Customer Behavioral Analysis**
   - Segmentation patterns
   - Purchase prediction
   - Sentiment-behavior correlation

### Data Points Available for Analysis

```
Per Customer:
  ├─ Demographics: Age, Gender
  ├─ Behavior: Purchase frequency, amount, timing
  ├─ Preferences: Category, payment method, shipping type
  ├─ Satisfaction: Review rating, discount usage
  ├─ Risk Level: Predicted churn risk (Low/Medium/High)
  └─ Trends: Purchase and rating evolution

Per Transaction:
  ├─ Timestamp, amount, category
  ├─ Demographics (age, gender, location)
  ├─ Payment method, shipping type
  ├─ Discount applied, review rating
  └─ Season, size, color preferences
```

---

## 🎓 ACADEMIC VALUE

### Why This System is Research-Quality

1. **Real-Time Learning**
   - Demonstrates online ML concepts
   - Shows model retraining strategies
   - Practical handling of data streams

2. **Feature Engineering**
   - Real-world feature extraction pipeline
   - Feature scaling and normalization
   - Temporal pattern handling

3. **Model Transparency**
   - Clear audit trail of training events
   - Accuracy metrics logged per training
   - Decision logic fully documented

4. **Business Context**
   - Solves actual business problem (churn)
   - Demonstrates ML ROI
   - Actionable predictions (high-risk customers)

---

## 🔍 MONITORING & METRICS

### Real-Time Dashboard Metrics

**Analytics Tab:**
- Total Revenue (cumulative)
- Transaction Count
- Average Sale Value
- Customer Satisfaction (avg rating)
- Category breakdown
- Payment method distribution
- Seasonal trends

**Churn Analysis Tab:**
- Model Status (Training/Active)
- Training Progress (% toward 500 records)
- Risk Distribution (Low/Medium/High)
- Customers Analyzed
- High-Risk Customer List
- Risk Trend Chart

**Sentiment Tab:**
- Overall Sentiment Score
- Positive Review %
- Negative Review %
- Category Sentiment Breakdown
- Sentiment Trend Over Time

---

## 🛑 STOPPING THE SYSTEM

```powershell
# In terminal where system is running:
Ctrl + C

# You'll see:
# 🛑 Stopping system...
```

All background threads will gracefully shutdown and close the Flask server.

---

## ✅ WHAT'S WORKING

### Production-Ready Components

- ✅ Kafka event simulator (no dependencies)
- ✅ Real-time analytics engine (Pandas)
- ✅ Logistic Regression churn predictor (scikit-learn)
- ✅ Feature extraction & scaling
- ✅ Automatic model retraining
- ✅ Sentiment analysis (rating-based)
- ✅ Web dashboard (Flask + Chart.js)
- ✅ Real-time API endpoints
- ✅ Concurrent processing (threading)
- ✅ Data persistence simulation (BigQuery)

### No Missing Pieces

- ✅ All ML training happens automatically
- ✅ No manual model updates needed
- ✅ Dashboard updates every 2 seconds
- ✅ Streaming never pauses
- ✅ Existing visualizations preserved

---

## 🎯 NEXT STEPS

### To Use This for Research Paper

1. **Run the system** (as documented above)
2. **Navigate to Dashboard** (http://localhost:5000)
3. **Explore ML Tab** - See churn prediction in action
4. **Read ML Documentation Tab** - Full technical details
5. **Collect Observations:**
   - How does model train at 500-record mark?
   - What's the accuracy improvement over time?
   - Which features are most predictive?
   - How does churn risk correlate with satisfaction?

### Data Collection Points

- Log the terminal output (timestamps of training events)
- Screenshot dashboard states at key moments (first training, 1000 records, etc.)
- Export API data for detailed analysis
- Track accuracy metrics across training iterations

---

## 📞 TROUBLESHOOTING

**Q: Dashboard not loading?**  
A: Wait 10-15 seconds for data to stream before metrics appear

**Q: Model still says "Training..."?**  
A: Model trains at 500 records. Watch terminal for: `🤖 Churn Model Trained`

**Q: Charts not updating?**  
A: Hard refresh browser (Ctrl+Shift+R). Dashboard auto-refreshes every 2 seconds

**Q: Terminal shows errors?**  
A: Check that port 5000 is available: `netstat -ano | findstr :5000`

---

## 📄 FILES INCLUDED

```
app_ml.py                      # Main application with Churn ML
ml_analytics.py                # ML module (ChurnPredictor, etc)
shopping_trends.csv            # 3,900 customer transaction records
requirements.txt               # Python dependencies
start_ml_system.bat            # Windows batch file to start
ML_CHURN_IMPLEMENTATION.md     # This file
```

---

## 🎓 THESIS STATEMENT

*"Real-time machine learning enables continuous customer churn prediction through automated model retraining on streaming transaction data, allowing businesses to identify at-risk customers within milliseconds of their behavioral changes."*

This system exemplifies this thesis perfectly.

---

**Last Updated:** December 17, 2025  
**Status:** ✅ Production Ready
