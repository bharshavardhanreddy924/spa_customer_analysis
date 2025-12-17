"""
Real-Time Customer Analytics System with ML Integration
From Click to Insight: Real-Time Customer Analysis with Machine Learning

This enhanced system demonstrates end-to-end streaming analytics with ML:
- Kafka for event streaming
- Real-time data processing and aggregation
- Machine Learning customer analysis:
  * Churn Risk Prediction (Logistic Regression - retrains every 500 records)
  * Real-time Sentiment Analysis
  * Behavioral Pattern Recognition
- Live web dashboard for visualization

Authors: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur
RV College of Engineering - AI & ML Department
"""

import pandas as pd
import json
import time
import threading
from datetime import datetime
from collections import defaultdict, deque
from queue import Queue
import logging
import warnings
warnings.filterwarnings('ignore')

# Flask for web dashboard
from flask import Flask, render_template_string, jsonify
from flask_cors import CORS

# ML Analytics Module
from ml_analytics import MLCustomerAnalytics, RealTimeSentimentAnalyzer, CustomerBehaviorPredictor

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# ============================================================================
# CONFIGURATION
# ============================================================================

class Config:
    """System configuration"""
    CSV_FILE = 'shopping_trends.csv'
    STREAM_DELAY = 0.3  # Faster streaming for more data
    BATCH_SIZE = 10
    WINDOW_SIZE = 100
    PORT = 5000
    ML_MIN_SAMPLES = 50  # Minimum samples before ML training

# ============================================================================
# IN-MEMORY KAFKA SIMULATION
# ============================================================================

class KafkaSimulator:
    """Simulates Kafka topic with in-memory queue"""
    
    def __init__(self):
        self.topics = defaultdict(Queue)
        self.subscribers = defaultdict(list)
        logger.info("✅ Kafka Simulator initialized")
    
    def produce(self, topic, message):
        self.topics[topic].put(message)
        for callback in self.subscribers[topic]:
            callback(message)
    
    def subscribe(self, topic, callback):
        self.subscribers[topic].append(callback)

# ============================================================================
# DATA PRODUCER
# ============================================================================

class ShoppingDataProducer:
    """Streams shopping data as events to Kafka"""
    
    def __init__(self, csv_file, kafka_simulator):
        self.csv_file = csv_file
        self.kafka = kafka_simulator
        self.df = None
        self.is_running = False
        self.records_sent = 0
        
    def load_data(self):
        try:
            self.df = pd.read_csv(self.csv_file)
            logger.info(f"✅ Loaded {len(self.df)} records from {self.csv_file}")
            return True
        except Exception as e:
            logger.error(f"Error loading data: {e}")
            return False
    
    def start_streaming(self):
        if not self.load_data():
            return
        
        self.is_running = True
        logger.info("🚀 Starting data stream...")
        
        def stream_loop():
            while self.is_running and self.records_sent < len(self.df):
                record = self.df.iloc[self.records_sent].to_dict()
                record['timestamp'] = datetime.now().isoformat()
                record['event_id'] = self.records_sent + 1
                
                self.kafka.produce('shopping-events', json.dumps(record))
                self.records_sent += 1
                
                if self.records_sent % 50 == 0:
                    logger.info(f"📊 Streamed {self.records_sent}/{len(self.df)} records")
                
                time.sleep(Config.STREAM_DELAY)
            
            logger.info(f"✅ Streaming complete! Total: {self.records_sent} records")
        
        thread = threading.Thread(target=stream_loop, daemon=True)
        thread.start()
    
    def stop_streaming(self):
        self.is_running = False

# ============================================================================
# STREAM PROCESSOR WITH ML
# ============================================================================

class StreamProcessor:
    """Processes streaming data with real-time aggregations and ML"""
    
    def __init__(self, kafka_simulator):
        self.kafka = kafka_simulator
        self.analytics = Analytics()
        self.ml_analytics = MLCustomerAnalytics()
        self.sentiment_analyzer = RealTimeSentimentAnalyzer()
        self.behavior_predictor = CustomerBehaviorPredictor()
        self.is_running = False
        
        self.kafka.subscribe('shopping-events', self.process_event)
        logger.info("✅ Stream Processor with ML initialized")
    
    def process_event(self, message):
        try:
            event = json.loads(message)
            
            # Update traditional analytics
            self.analytics.update(event)
            
            # Update ML analytics (Churn Prediction, Anomaly Detection)
            self.ml_analytics.update(event)
            
            # Sentiment analysis
            rating = float(event.get('Review Rating', 3.0))
            category = event.get('Category', 'Unknown')
            self.sentiment_analyzer.analyze(rating, category)
            
            # Behavioral tracking
            self.behavior_predictor.update(
                customer_id=event.get('Customer ID', 0),
                category=category,
                purchase_amount=float(event.get('Purchase Amount (USD)', 0)),
                discount_applied=event.get('Discount Applied', 'No') == 'Yes'
            )
            
        except Exception as e:
            logger.error(f"Error processing event: {e}")
    
    def start(self):
        self.is_running = True
        logger.info("✅ Stream Processor started")
    
    def stop(self):
        self.is_running = False

# ============================================================================
# ANALYTICS ENGINE
# ============================================================================

class Analytics:
    """Real-time analytics computations"""
    
    def __init__(self):
        self.total_sales = 0
        self.total_transactions = 0
        self.category_sales = defaultdict(float)
        self.category_counts = defaultdict(int)
        self.payment_method_counts = defaultdict(int)
        self.location_sales = defaultdict(float)
        self.season_sales = defaultdict(float)
        self.gender_distribution = defaultdict(int)
        self.total_rating = 0
        self.rating_count = 0
        self.age_groups = defaultdict(int)
        self.recent_sales = deque(maxlen=Config.WINDOW_SIZE)
        self.recent_ratings = deque(maxlen=Config.WINDOW_SIZE)
        self.sales_over_time = []
        self.last_update_time = datetime.now()
        self.product_counts = defaultdict(int)
        self.discount_sales = 0
        self.non_discount_sales = 0
        
        logger.info("✅ Analytics Engine initialized")
    
    def update(self, event):
        try:
            purchase_amount = float(event.get('Purchase Amount (USD)', 0))
            self.total_sales += purchase_amount
            self.total_transactions += 1
            
            category = event.get('Category', 'Unknown')
            self.category_sales[category] += purchase_amount
            self.category_counts[category] += 1
            
            payment_method = event.get('Payment Method', 'Unknown')
            self.payment_method_counts[payment_method] += 1
            
            location = event.get('Location', 'Unknown')
            self.location_sales[location] += purchase_amount
            
            season = event.get('Season', 'Unknown')
            self.season_sales[season] += purchase_amount
            
            gender = event.get('Gender', 'Unknown')
            self.gender_distribution[gender] += 1
            
            rating = float(event.get('Review Rating', 0))
            self.total_rating += rating
            self.rating_count += 1
            self.recent_ratings.append(rating)
            
            age = int(event.get('Age', 0))
            age_group = self._get_age_group(age)
            self.age_groups[age_group] += 1
            
            item = event.get('Item Purchased', 'Unknown')
            self.product_counts[item] += 1
            
            if event.get('Discount Applied', 'No') == 'Yes':
                self.discount_sales += purchase_amount
            else:
                self.non_discount_sales += purchase_amount
            
            self.recent_sales.append(purchase_amount)
            
            current_time = datetime.now()
            if (current_time - self.last_update_time).seconds >= 3:
                self.sales_over_time.append({
                    'time': current_time.strftime('%H:%M:%S'),
                    'sales': self.total_sales,
                    'transactions': self.total_transactions
                })
                self.last_update_time = current_time
                if len(self.sales_over_time) > 50:
                    self.sales_over_time.pop(0)
            
        except Exception as e:
            logger.error(f"Error updating analytics: {e}")
    
    def _get_age_group(self, age):
        if age < 25: return '18-24'
        elif age < 35: return '25-34'
        elif age < 45: return '35-44'
        elif age < 55: return '45-54'
        elif age < 65: return '55-64'
        else: return '65+'
    
    def get_summary(self):
        avg_rating = self.total_rating / self.rating_count if self.rating_count > 0 else 0
        avg_sale = self.total_sales / self.total_transactions if self.total_transactions > 0 else 0
        recent_avg_sale = sum(self.recent_sales) / len(self.recent_sales) if self.recent_sales else 0
        recent_avg_rating = sum(self.recent_ratings) / len(self.recent_ratings) if self.recent_ratings else 0
        top_products = sorted(self.product_counts.items(), key=lambda x: x[1], reverse=True)[:5]
        top_locations = sorted(self.location_sales.items(), key=lambda x: x[1], reverse=True)[:5]
        
        return {
            'overall': {
                'total_sales': round(self.total_sales, 2),
                'total_transactions': self.total_transactions,
                'average_sale': round(avg_sale, 2),
                'average_rating': round(avg_rating, 2),
            },
            'recent_window': {
                'average_sale': round(recent_avg_sale, 2),
                'average_rating': round(recent_avg_rating, 2),
                'window_size': len(self.recent_sales)
            },
            'category_sales': dict(self.category_sales),
            'payment_methods': dict(self.payment_method_counts),
            'season_sales': dict(self.season_sales),
            'gender_distribution': dict(self.gender_distribution),
            'age_groups': dict(self.age_groups),
            'top_products': [{'product': p, 'count': c} for p, c in top_products],
            'top_locations': [{'location': l, 'sales': round(s, 2)} for l, s in top_locations],
            'discount_impact': {
                'with_discount': round(self.discount_sales, 2),
                'without_discount': round(self.non_discount_sales, 2)
            },
            'time_series': self.sales_over_time
        }

# ============================================================================
# ML-ENHANCED DASHBOARD HTML WITH DOCUMENTATION
# ============================================================================

DASHBOARD_HTML = """
<!DOCTYPE html>
<html>
<head>
    <title>Real-Time Customer Analytics | Streaming Analytics Dashboard</title>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <script src="https://cdn.jsdelivr.net/npm/chart.js@3.9.1/dist/chart.min.js"></script>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        
        body {
            font-family: 'Inter', 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            background: linear-gradient(135deg, #f5f7fa 0%, #c3cfe2 100%);
            color: #2d3748;
            min-height: 100vh;
            padding: 20px;
        }
        
        .header {
            text-align: center;
            margin-bottom: 35px;
            padding: 30px 25px;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            border-radius: 20px;
            box-shadow: 0 10px 40px rgba(102, 126, 234, 0.2);
            color: white;
        }
        
        .header h1 {
            font-size: 2.8em;
            font-weight: 700;
            margin-bottom: 8px;
            letter-spacing: -0.5px;
        }
        
        .header p {
            font-size: 1.1em;
            opacity: 0.95;
            font-weight: 300;
        }
        
        .header .badge {
            display: inline-block;
            background: rgba(255,255,255,0.2);
            padding: 8px 16px;
            border-radius: 25px;
            font-size: 0.9em;
            margin-top: 12px;
            backdrop-filter: blur(10px);
        }
        
        .container { max-width: 1700px; margin: 0 auto; }
        
        .status-bar {
            background: white;
            border-radius: 15px;
            padding: 18px 25px;
            margin-bottom: 25px;
            display: flex;
            justify-content: space-between;
            align-items: center;
            flex-wrap: wrap;
            gap: 20px;
            box-shadow: 0 2px 10px rgba(0,0,0,0.05);
            border: 1px solid rgba(0,0,0,0.05);
        }
        
        .status-item {
            display: flex;
            align-items: center;
            gap: 8px;
            font-weight: 500;
            color: #2d3748;
        }
        
        .pulse-dot {
            width: 10px;
            height: 10px;
            background: #10b981;
            border-radius: 50%;
            animation: pulse-animation 2s infinite;
        }
        
        @keyframes pulse-animation {
            0%, 100% { opacity: 1; box-shadow: 0 0 0 0 rgba(16,185,129,0.7); }
            50% { opacity: 0.7; box-shadow: 0 0 0 8px rgba(16,185,129,0); }
        }
        
        .tabs {
            display: flex;
            gap: 12px;
            margin-bottom: 25px;
            flex-wrap: wrap;
        }
        
        .tab {
            padding: 12px 24px;
            background: white;
            border: 2px solid #e2e8f0;
            border-radius: 12px;
            color: #4a5568;
            cursor: pointer;
            transition: all 0.3s ease;
            font-size: 1em;
            font-weight: 600;
        }
        
        .tab:hover {
            border-color: #667eea;
            color: #667eea;
            background: linear-gradient(135deg, rgba(102,126,234,0.05), rgba(118,75,162,0.05));
        }
        
        .tab.active {
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            color: white;
            border-color: #667eea;
            box-shadow: 0 5px 20px rgba(102,126,234,0.3);
        }
        
        .tab-content { display: none; }
        .tab-content.active { display: block; animation: fadeIn 0.3s; }
        
        @keyframes fadeIn { from { opacity: 0; } to { opacity: 1; } }
        
        .metrics-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
            gap: 20px;
            margin-bottom: 30px;
        }
        
        .metric-card {
            background: white;
            border-radius: 15px;
            padding: 24px;
            box-shadow: 0 2px 8px rgba(0,0,0,0.08);
            border: 1px solid rgba(0,0,0,0.05);
            transition: all 0.3s ease;
        }
        
        .metric-card:hover {
            transform: translateY(-5px);
            box-shadow: 0 12px 25px rgba(0,0,0,0.1);
        }
        
        .metric-card h3 {
            color: #667eea;
            font-size: 0.8em;
            text-transform: uppercase;
            margin-bottom: 12px;
            letter-spacing: 1px;
            font-weight: 700;
        }
        
        .metric-card .value {
            font-size: 2.2em;
            font-weight: 700;
            color: #2d3748;
            margin-bottom: 5px;
        }
        
        .metric-card .label {
            color: #718096;
            font-size: 0.9em;
        }
        
        .charts-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(500px, 1fr));
            gap: 20px;
            margin-bottom: 30px;
        }
        
        .chart-card {
            background: white;
            border-radius: 15px;
            padding: 25px;
            box-shadow: 0 2px 8px rgba(0,0,0,0.08);
            border: 1px solid rgba(0,0,0,0.05);
        }
        
        .chart-card h3 {
            color: #2d3748;
            margin-bottom: 18px;
            font-size: 1.15em;
            font-weight: 700;
            display: flex;
            align-items: center;
            gap: 10px;
        }
        
        .chart-container { position: relative; height: 320px; }
        
        .ml-section {
            background: linear-gradient(135deg, rgba(102,126,234,0.05), rgba(118,75,162,0.05));
            border-radius: 15px;
            padding: 28px;
            margin-bottom: 30px;
            border: 2px solid rgba(102,126,234,0.2);
        }
        
        .ml-section h2 {
            color: #667eea;
            margin-bottom: 20px;
            font-size: 1.4em;
            font-weight: 700;
            display: flex;
            align-items: center;
            gap: 10px;
        }
        
        .ml-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(280px, 1fr));
            gap: 18px;
        }
        
        .ml-card {
            background: white;
            border-radius: 12px;
            padding: 20px;
            border: 1px solid rgba(0,0,0,0.05);
            box-shadow: 0 2px 8px rgba(0,0,0,0.05);
        }
        
        .ml-card h4 {
            color: #764ba2;
            margin-bottom: 12px;
            font-size: 1em;
            font-weight: 700;
        }
        
        .progress-bar {
            background: #e2e8f0;
            border-radius: 10px;
            height: 8px;
            margin-top: 10px;
            overflow: hidden;
        }
        
        .progress-fill {
            height: 100%;
            border-radius: 10px;
            background: linear-gradient(90deg, #667eea 0%, #764ba2 100%);
            transition: width 0.5s;
        }
        
        .risk-badge {
            display: inline-block;
            padding: 6px 12px;
            border-radius: 15px;
            font-size: 0.85em;
            margin: 3px;
            font-weight: 600;
        }
        
        .risk-low { background: rgba(16,185,129,0.15); color: #10b981; }
        .risk-medium { background: rgba(245,158,11,0.15); color: #d97706; }
        .risk-high { background: rgba(239,68,68,0.15); color: #dc2626; }
        
        .table-container {
            overflow-x: auto;
            margin-top: 15px;
        }
        
        table {
            width: 100%;
            border-collapse: collapse;
        }
        
        th, td {
            padding: 14px 16px;
            text-align: left;
            border-bottom: 1px solid #e2e8f0;
            font-weight: 500;
        }
        
        th {
            background: linear-gradient(135deg, rgba(102,126,234,0.1), rgba(118,75,162,0.1));
            color: #667eea;
            font-weight: 700;
        }
        
        tr:hover { background: rgba(102,126,234,0.05); }
        
        @media (max-width: 768px) {
            .charts-grid { grid-template-columns: 1fr; }
            .header h1 { font-size: 1.8em; }
            .metric-card .value { font-size: 1.8em; }
        }
    </style>
</head>
<body>
    <div class="container">
        <div class="header">
            <h1>📊 Real-Time Customer Analytics</h1>
            <p>Live Streaming Analytics Dashboard with ML-Powered Insights</p>
            <div class="badge">🚀 Processing real-time customer transactions</div>
        </div>
        
        <div class="status-bar">
            <div class="status-item">
                <div class="pulse-dot"></div>
                <span><strong>System Active</strong></span>
            </div>
            <div class="status-item">
                📊 Transactions: <strong id="tx-count">0</strong>
            </div>
            <div class="status-item">
                💰 Total Revenue: <strong id="status-revenue">$0</strong>
            </div>
            <div class="status-item">
                ⏱️ <strong id="last-update">Just now</strong>
            </div>
        </div>
        
        <div class="tabs">
            <button class="tab active" onclick="showTab('overview')">📊 Overview</button>
            <button class="tab" onclick="showTab('churn')">⚠️ Churn Analysis</button>
            <button class="tab" onclick="showTab('sentiment')">💬 Sentiment</button>
        </div>
        
        <!-- OVERVIEW TAB -->
        <div id="overview" class="tab-content active">
            <div class="metrics-grid">
                <div class="metric-card">
                    <h3>💰 Total Sales</h3>
                    <div class="value" id="total-sales">$0</div>
                    <div class="label">Cumulative revenue</div>
                </div>
                <div class="metric-card">
                    <h3>🛒 Total Transactions</h3>
                    <div class="value" id="total-transactions">0</div>
                    <div class="label">Orders processed</div>
                </div>
                <div class="metric-card">
                    <h3>📊 Avg Sale Value</h3>
                    <div class="value" id="avg-sale">$0</div>
                    <div class="label">Per transaction</div>
                </div>
                <div class="metric-card">
                    <h3>⭐ Avg Rating</h3>
                    <div class="value" id="avg-rating">0.0</div>
                    <div class="label">Customer satisfaction</div>
                </div>
            </div>
            
            <div class="charts-grid">
                <div class="chart-card">
                    <h3>1️⃣ Sales by Category</h3>
                    <div class="chart-container"><canvas id="categoryChart"></canvas></div>
                </div>
                <div class="chart-card">
                    <h3>2️⃣ Payment Methods Distribution</h3>
                    <div class="chart-container"><canvas id="paymentChart"></canvas></div>
                </div>
            </div>
            
            <div class="charts-grid">
                <div class="chart-card">
                    <h3>3️⃣ Sales by Season</h3>
                    <div class="chart-container"><canvas id="seasonChart"></canvas></div>
                </div>
                <div class="chart-card">
                    <h3>4️⃣ Sales Over Time</h3>
                    <div class="chart-container"><canvas id="timeSeriesChart"></canvas></div>
                </div>
            </div>
            
            <div class="charts-grid">
                <div class="chart-card">
                    <h3>5️⃣ Gender Distribution</h3>
                    <div class="chart-container"><canvas id="genderChart"></canvas></div>
                </div>
                <div class="chart-card">
                    <h3>6️⃣ Age Demographics</h3>
                    <div class="chart-container"><canvas id="ageChart"></canvas></div>
                </div>
            </div>
            
            <div class="charts-grid">
                <div class="chart-card">
                    <h3>7️⃣ Top 5 Products by Sales Count</h3>
                    <div class="chart-container"><canvas id="productsChart"></canvas></div>
                </div>
                <div class="chart-card">
                    <h3>8️⃣ Top 5 Locations by Revenue</h3>
                    <div class="chart-container"><canvas id="locationsChart"></canvas></div>
                </div>
            </div>
        </div>
        
        <!-- CHURN ANALYSIS TAB -->
        <div id="churn" class="tab-content">
            <div class="ml-section">
                <h2>⚠️ Churn Risk Prediction (Logistic Regression)</h2>
                <div class="ml-grid">
                    <div class="ml-card">
                        <h4>📊 Model Status</h4>
                        <p style="color: #00d2ff; font-size: 1.3em;" id="churn-status">Training...</p>
                        <div class="progress-bar">
                            <div class="progress-fill" id="churn-progress" style="width: 0%; background: linear-gradient(90deg, #f093fb, #f5576c);"></div>
                        </div>
                        <p style="margin-top: 10px; font-size: 0.9em; color: rgba(255,255,255,0.6);">
                            Data Points: <strong id="churn-datapoints">0</strong> / <strong id="churn-retrain">500</strong>
                        </p>
                        <p style="margin-top: 5px; font-size: 0.85em; color: rgba(255,255,255,0.5);">
                            Retrains every 500 records for continuous learning
                        </p>
                    </div>
                    <div class="ml-card">
                        <h4>👥 Risk Distribution</h4>
                        <div id="risk-summary">
                            <p style="margin: 10px 0;"><span class="risk-badge risk-low">🟢 Low Risk</span><strong id="risk-low-count">0</strong></p>
                            <p style="margin: 10px 0;"><span class="risk-badge risk-medium">🟡 Medium Risk</span><strong id="risk-medium-count">0</strong></p>
                            <p style="margin: 10px 0;"><span class="risk-badge risk-high">🔴 High Risk</span><strong id="risk-high-count">0</strong></p>
                        </div>
                    </div>
                    <div class="ml-card">
                        <h4>📈 Customers Analyzed</h4>
                        <div class="value" id="customers-analyzed">0</div>
                        <p style="color: rgba(255,255,255,0.6); font-size: 0.85em;">With behavioral profiles</p>
                    </div>
                </div>
            </div>
            
            <div class="chart-card">
                <h3>⚠️ Churn Risk Distribution</h3>
                <div class="chart-container"><canvas id="churnChart"></canvas></div>
            </div>
            
            <div class="ml-section" style="margin-top: 20px;">
                <h2>🎯 High-Risk Customers (Recent)</h2>
                <div id="high-risk-table"></div>
            </div>

            <!-- ML DOCUMENTATION SECTION -->
            <div class="ml-section" style="margin-top: 30px; background: linear-gradient(135deg, rgba(102,126,234,0.1), rgba(118,75,162,0.1)); padding: 25px; border-radius: 15px; border-left: 5px solid #667eea;">
                <h2 style="margin-bottom: 20px;">📚 How Churn Prediction Works</h2>
                
                <div style="display: grid; grid-template-columns: 1fr 1fr; gap: 25px; margin-bottom: 25px;">
                    <!-- Algorithm Section -->
                    <div style="background: white; padding: 20px; border-radius: 12px; box-shadow: 0 2px 8px rgba(0,0,0,0.08);">
                        <h3 style="color: #667eea; margin-bottom: 15px; font-size: 1.1em;">🤖 Machine Learning Algorithm</h3>
                        <p style="color: #4a5568; line-height: 1.6; margin-bottom: 10px;"><strong>Algorithm:</strong> Logistic Regression</p>
                        <p style="color: #4a5568; line-height: 1.6; margin-bottom: 10px;"><strong>Library:</strong> scikit-learn</p>
                        <p style="color: #4a5568; line-height: 1.6; margin-bottom: 10px;"><strong>Training Interval:</strong> Every 500 data points</p>
                        <p style="color: #4a5568; line-height: 1.6;"><strong>Feature Scaling:</strong> StandardScaler (Normalization)</p>
                        <p style="color: #666; font-size: 0.9em; margin-top: 12px; font-style: italic;">Logistic Regression is ideal for binary classification (churn/no-churn) with excellent interpretability and real-time performance.</p>
                    </div>

                    <!-- Retraining Section -->
                    <div style="background: white; padding: 20px; border-radius: 12px; box-shadow: 0 2px 8px rgba(0,0,0,0.08);">
                        <h3 style="color: #667eea; margin-bottom: 15px; font-size: 1.1em;">🔄 Continuous Learning</h3>
                        <p style="color: #4a5568; line-height: 1.6; margin-bottom: 10px;"><strong>Retraining Trigger:</strong> 500 new data points</p>
                        <p style="color: #4a5568; line-height: 1.6; margin-bottom: 10px;"><strong>Feature Set:</strong> 6-dimensional feature vectors</p>
                        <p style="color: #4a5568; line-height: 1.6; margin-bottom: 10px;"><strong>Data Efficiency:</strong> Incremental updates</p>
                        <p style="color: #4a5568; line-height: 1.6;"><strong>Prediction Speed:</strong> < 1ms per customer</p>
                        <p style="color: #666; font-size: 0.9em; margin-top: 12px; font-style: italic;">Model retrains automatically as new data arrives, ensuring predictions adapt to changing customer behavior.</p>
                    </div>
                </div>

                <!-- Feature Engineering Section -->
                <div style="background: white; padding: 20px; border-radius: 12px; box-shadow: 0 2px 8px rgba(0,0,0,0.08); margin-bottom: 25px;">
                    <h3 style="color: #667eea; margin-bottom: 15px; font-size: 1.1em;">🔍 Feature Engineering Pipeline</h3>
                    <p style="color: #4a5568; margin-bottom: 15px; line-height: 1.6;">The model uses 6 normalized features extracted from each customer's transaction history:</p>
                    <div style="display: grid; grid-template-columns: 1fr 1fr; gap: 15px;">
                        <div style="background: #f5f7fa; padding: 12px; border-radius: 8px; border-left: 4px solid #667eea;">
                            <p style="color: #2d3748; margin: 0; font-weight: 600;">1. Purchase Frequency</p>
                            <p style="color: #718096; font-size: 0.9em; margin: 5px 0 0 0;">Number of transactions by customer</p>
                        </div>
                        <div style="background: #f5f7fa; padding: 12px; border-radius: 8px; border-left: 4px solid #667eea;">
                            <p style="color: #2d3748; margin: 0; font-weight: 600;">2. Total Spending</p>
                            <p style="color: #718096; font-size: 0.9em; margin: 5px 0 0 0;">Cumulative purchase amount (USD)</p>
                        </div>
                        <div style="background: #f5f7fa; padding: 12px; border-radius: 8px; border-left: 4px solid #667eea;">
                            <p style="color: #2d3748; margin: 0; font-weight: 600;">3. Average Rating</p>
                            <p style="color: #718096; font-size: 0.9em; margin: 5px 0 0 0;">Mean satisfaction score (1-5)</p>
                        </div>
                        <div style="background: #f5f7fa; padding: 12px; border-radius: 8px; border-left: 4px solid #667eea;">
                            <p style="color: #2d3748; margin: 0; font-weight: 600;">4. Inactivity Recency</p>
                            <p style="color: #718096; font-size: 0.9em; margin: 5px 0 0 0;">Days since last purchase</p>
                        </div>
                        <div style="background: #f5f7fa; padding: 12px; border-radius: 8px; border-left: 4px solid #667eea;">
                            <p style="color: #2d3748; margin: 0; font-weight: 600;">5. Discount Sensitivity</p>
                            <p style="color: #718096; font-size: 0.9em; margin: 5px 0 0 0;">Proportion of discounted purchases</p>
                        </div>
                        <div style="background: #f5f7fa; padding: 12px; border-radius: 8px; border-left: 4px solid #667eea;">
                            <p style="color: #2d3748; margin: 0; font-weight: 600;">6. Avg Purchase Value</p>
                            <p style="color: #718096; font-size: 0.9em; margin: 5px 0 0 0;">Total spent divided by frequency</p>
                        </div>
                    </div>
                    <p style="color: #666; font-size: 0.9em; margin-top: 15px; font-style: italic;">All features are normalized (mean=0, std=1) using StandardScaler before model training for better performance.</p>
                </div>

                <!-- Risk Classification Section -->
                <div style="background: white; padding: 20px; border-radius: 12px; box-shadow: 0 2px 8px rgba(0,0,0,0.08);">
                    <h3 style="color: #667eea; margin-bottom: 15px; font-size: 1.1em;">⚠️ Risk Classification</h3>
                    <p style="color: #4a5568; margin-bottom: 15px; line-height: 1.6;">The model produces a churn probability (0-1) which is classified into risk levels:</p>
                    <div style="display: grid; grid-template-columns: repeat(3, 1fr); gap: 15px;">
                        <div style="background: #dcfce7; border-left: 4px solid #16a34a; padding: 15px; border-radius: 8px;">
                            <p style="color: #166534; margin: 0 0 8px 0; font-weight: 600;">🟢 Low Risk</p>
                            <p style="color: #16a34a; margin: 0; font-size: 0.9em;"><strong>Probability:</strong> 0.0 - 0.33</p>
                            <p style="color: #4b5563; font-size: 0.85em; margin-top: 5px;">Healthy, engaged customers</p>
                        </div>
                        <div style="background: #fef3c7; border-left: 4px solid #f59e0b; padding: 15px; border-radius: 8px;">
                            <p style="color: #92400e; margin: 0 0 8px 0; font-weight: 600;">🟡 Medium Risk</p>
                            <p style="color: #f59e0b; margin: 0; font-size: 0.9em;"><strong>Probability:</strong> 0.33 - 0.67</p>
                            <p style="color: #4b5563; font-size: 0.85em; margin-top: 5px;">Declining engagement detected</p>
                        </div>
                        <div style="background: #fee2e2; border-left: 4px solid #dc2626; padding: 15px; border-radius: 8px;">
                            <p style="color: #7f1d1d; margin: 0 0 8px 0; font-weight: 600;">🔴 High Risk</p>
                            <p style="color: #dc2626; margin: 0; font-size: 0.9em;"><strong>Probability:</strong> 0.67 - 1.0</p>
                            <p style="color: #4b5563; font-size: 0.85em; margin-top: 5px;">Likely to churn soon</p>
                        </div>
                    </div>
                    <p style="color: #666; font-size: 0.9em; margin-top: 15px; font-style: italic;">Recommendations: Focus retention efforts on Medium/High risk customers through personalized offers and engagement campaigns.</p>
                </div>
            </div>
        </div>
        
        <!-- SENTIMENT TAB -->
        <div id="sentiment" class="tab-content">
            <div class="ml-section">
                <h2>💬 Real-Time Sentiment Analysis</h2>
                <div class="metrics-grid">
                    <div class="metric-card">
                        <h3>😊 Overall Sentiment</h3>
                        <div class="value" id="overall-sentiment">--</div>
                        <div class="label" id="sentiment-label">Analyzing...</div>
                    </div>
                    <div class="metric-card">
                        <h3>👍 Positive Reviews</h3>
                        <div class="value" id="positive-ratio">0%</div>
                        <div class="label">Of all ratings (≥4)</div>
                    </div>
                    <div class="metric-card">
                        <h3>👎 Negative Reviews</h3>
                        <div class="value" id="negative-ratio">0%</div>
                        <div class="label">Of all ratings (≤2)</div>
                    </div>
                    <div class="metric-card">
                        <h3>📊 Total Analyzed</h3>
                        <div class="value" id="sentiment-count">0</div>
                        <div class="label">Reviews processed</div>
                    </div>
                </div>
            </div>
            
            <div class="chart-card">
                <h3>📈 Sentiment Trend Over Time</h3>
                <div class="chart-container"><canvas id="sentimentTrendChart"></canvas></div>
            </div>
            
            <div class="ml-section" style="margin-top: 20px;">
                <h2>📦 Sentiment by Category</h2>
                <div id="category-sentiment"></div>
            </div>
        </div>
    </div>
    
    <script>
        // Tab switching
        function showTab(tabId) {
            document.querySelectorAll('.tab-content').forEach(t => t.classList.remove('active'));
            document.querySelectorAll('.tab').forEach(t => t.classList.remove('active'));
            document.getElementById(tabId).classList.add('active');
            event.target.classList.add('active');
        }
        
        // Chart instances
        let categoryChart, paymentChart, timeSeriesChart, seasonChart;
        let genderChart, ageChart, productsChart, locationsChart;
        let churnChart, sentimentTrendChart;
        
        const chartColors = [
            'rgba(102, 126, 234, 0.8)',
            'rgba(118, 75, 162, 0.8)',
            'rgba(16, 185, 129, 0.8)',
            'rgba(245, 158, 11, 0.8)',
            'rgba(239, 68, 68, 0.8)',
            'rgba(59, 130, 246, 0.8)',
            'rgba(139, 92, 246, 0.8)',
            'rgba(236, 72, 153, 0.8)'
        ];
        
        function initCharts() {
            const textColor = '#4a5568';
            const borderColor = '#e2e8f0';
            const gridColor = 'rgba(0,0,0,0.05)';
            
            const defaultOptions = {
                responsive: true,
                maintainAspectRatio: false,
                plugins: {
                    legend: { labels: { color: textColor, font: { size: 12, weight: 500 } } }
                },
                scales: {
                    x: { ticks: { color: textColor }, grid: { color: gridColor }, border: { color: borderColor } },
                    y: { ticks: { color: textColor }, grid: { color: gridColor }, border: { color: borderColor } }
                }
            };
            
            // 1. Sales by Category
            categoryChart = new Chart(document.getElementById('categoryChart'), {
                type: 'bar',
                data: { labels: [], datasets: [{ label: 'Sales ($)', data: [], backgroundColor: chartColors[0] }] },
                options: { ...defaultOptions, plugins: { legend: { display: true } } }
            });
            
            // 2. Payment Methods
            paymentChart = new Chart(document.getElementById('paymentChart'), {
                type: 'pie',
                data: { labels: [], datasets: [{ data: [], backgroundColor: chartColors }] },
                options: { responsive: true, maintainAspectRatio: false, plugins: { legend: { labels: { color: textColor, font: { size: 12 } } } } }
            });
            
            // 3. Sales by Season
            seasonChart = new Chart(document.getElementById('seasonChart'), {
                type: 'bar',
                data: { labels: [], datasets: [{ label: 'Sales ($)', data: [], backgroundColor: chartColors[1] }] },
                options: { ...defaultOptions, plugins: { legend: { display: true } } }
            });
            
            // 4. Sales Over Time
            timeSeriesChart = new Chart(document.getElementById('timeSeriesChart'), {
                type: 'line',
                data: { 
                    labels: [], 
                    datasets: [{ 
                        label: 'Cumulative Sales ($)', 
                        data: [], 
                        borderColor: chartColors[0], 
                        backgroundColor: 'rgba(102, 126, 234, 0.1)', 
                        fill: true, 
                        tension: 0.4,
                        borderWidth: 2
                    }] 
                },
                options: defaultOptions
            });
            
            // 5. Gender Distribution
            genderChart = new Chart(document.getElementById('genderChart'), {
                type: 'pie',
                data: { labels: [], datasets: [{ data: [], backgroundColor: [chartColors[2], chartColors[3]] }] },
                options: { responsive: true, maintainAspectRatio: false, plugins: { legend: { labels: { color: textColor, font: { size: 12 } } } } }
            });
            
            // 6. Age Demographics
            ageChart = new Chart(document.getElementById('ageChart'), {
                type: 'bar',
                data: { labels: [], datasets: [{ label: 'Count', data: [], backgroundColor: chartColors[4] }] },
                options: { ...defaultOptions, plugins: { legend: { display: false } } }
            });
            
            // 7. Top 5 Products
            productsChart = new Chart(document.getElementById('productsChart'), {
                type: 'horizontalBar',
                data: { labels: [], datasets: [{ label: 'Count', data: [], backgroundColor: chartColors[5] }] },
                options: { ...defaultOptions, indexAxis: 'y', plugins: { legend: { display: false } } }
            });
            
            // 8. Top 5 Locations
            locationsChart = new Chart(document.getElementById('locationsChart'), {
                type: 'horizontalBar',
                data: { labels: [], datasets: [{ label: 'Revenue ($)', data: [], backgroundColor: chartColors[6] }] },
                options: { ...defaultOptions, indexAxis: 'y', plugins: { legend: { display: false } } }
            });
            
            // Churn Chart
            churnChart = new Chart(document.getElementById('churnChart'), {
                type: 'doughnut',
                data: { labels: ['Low Risk', 'Medium Risk', 'High Risk'], datasets: [{ data: [0, 0, 0], backgroundColor: ['rgba(16,185,129,0.8)', 'rgba(245,158,11,0.8)', 'rgba(239,68,68,0.8)'] }] },
                options: { responsive: true, maintainAspectRatio: false, plugins: { legend: { labels: { color: textColor, font: { size: 12 } } } } }
            });
            
            // Sentiment Trend Chart
            sentimentTrendChart = new Chart(document.getElementById('sentimentTrendChart'), {
                type: 'line',
                data: { labels: [], datasets: [{ label: 'Sentiment Score', data: [], borderColor: chartColors[7], backgroundColor: 'rgba(236, 72, 153, 0.1)', fill: true, tension: 0.4, borderWidth: 2 }] },
                options: defaultOptions
            });
        }
        
        function updateDashboard() {
            // Fetch main analytics
            fetch('/api/analytics')
                .then(r => r.json())
                .then(data => {
                    document.getElementById('total-sales').textContent = '$' + data.overall.total_sales.toLocaleString();
                    document.getElementById('total-transactions').textContent = data.overall.total_transactions.toLocaleString();
                    document.getElementById('tx-count').textContent = data.overall.total_transactions.toLocaleString();
                    document.getElementById('status-revenue').textContent = '$' + data.overall.total_sales.toLocaleString();
                    document.getElementById('avg-sale').textContent = '$' + data.overall.average_sale.toFixed(2);
                    document.getElementById('avg-rating').textContent = data.overall.average_rating.toFixed(2);
                    document.getElementById('last-update').textContent = new Date().toLocaleTimeString();
                    
                    // 1. Category Chart
                    if (data.category_sales) {
                        categoryChart.data.labels = Object.keys(data.category_sales);
                        categoryChart.data.datasets[0].data = Object.values(data.category_sales);
                        categoryChart.update();
                    }
                    
                    // 2. Payment Methods Chart
                    if (data.payment_methods) {
                        paymentChart.data.labels = Object.keys(data.payment_methods);
                        paymentChart.data.datasets[0].data = Object.values(data.payment_methods);
                        paymentChart.update();
                    }
                    
                    // 3. Season Chart
                    if (data.season_sales) {
                        seasonChart.data.labels = Object.keys(data.season_sales);
                        seasonChart.data.datasets[0].data = Object.values(data.season_sales);
                        seasonChart.update();
                    }
                    
                    // 4. Time Series Chart
                    if (data.time_series && data.time_series.length > 0) {
                        timeSeriesChart.data.labels = data.time_series.map(d => d.time);
                        timeSeriesChart.data.datasets[0].data = data.time_series.map(d => d.sales);
                        timeSeriesChart.update();
                    }
                    
                    // 5. Gender Chart
                    if (data.gender_dist) {
                        genderChart.data.labels = Object.keys(data.gender_dist);
                        genderChart.data.datasets[0].data = Object.values(data.gender_dist);
                        genderChart.update();
                    }
                    
                    // 6. Age Chart
                    if (data.age_dist) {
                        ageChart.data.labels = Object.keys(data.age_dist);
                        ageChart.data.datasets[0].data = Object.values(data.age_dist);
                        ageChart.update();
                    }
                    
                    // 7. Top Products Chart
                    if (data.top_products) {
                        productsChart.data.labels = data.top_products.map(p => p.name);
                        productsChart.data.datasets[0].data = data.top_products.map(p => p.count);
                        productsChart.update();
                    }
                    
                    // 8. Top Locations Chart
                    if (data.top_locations) {
                        locationsChart.data.labels = data.top_locations.map(l => l.name);
                        locationsChart.data.datasets[0].data = data.top_locations.map(l => l.revenue);
                        locationsChart.update();
                    }
                });
            
            // Fetch ML churn analysis
            fetch('/api/churn')
                .then(r => r.json())
                .then(data => {
                    if (data.status === 'Training') {
                        document.getElementById('churn-status').textContent = 'Training...';
                        const progress = (data.data_points_processed / 500) * 100;
                        document.getElementById('churn-progress').style.width = Math.min(progress, 100) + '%';
                        document.getElementById('churn-datapoints').textContent = data.data_points_processed;
                    } else {
                        document.getElementById('churn-status').textContent = 'Active ✓';
                        document.getElementById('churn-progress').style.width = '100%';
                        
                        const dist = data.churn_analysis.churn_distribution;
                        document.getElementById('risk-low-count').textContent = dist.Low || 0;
                        document.getElementById('risk-medium-count').textContent = dist.Medium || 0;
                        document.getElementById('risk-high-count').textContent = dist.High || 0;
                        document.getElementById('customers-analyzed').textContent = data.churn_analysis.total_customers_analyzed || 0;
                        
                        churnChart.data.datasets[0].data = [dist.Low || 0, dist.Medium || 0, dist.High || 0];
                        churnChart.update();
                        
                        // High risk table
                        const highRisk = data.churn_analysis.high_risk_customers || [];
                        if (highRisk.length > 0) {
                            let tableHtml = '<div class="table-container"><table><tr><th>Customer ID</th><th>Risk Level</th><th>Purchases</th><th>Avg Rating</th><th>Total Spent</th></tr>';
                            highRisk.slice(0, 10).forEach(c => {
                                const riskClass = c.risk === 'High' ? 'risk-high' : c.risk === 'Medium' ? 'risk-medium' : 'risk-low';
                                tableHtml += `<tr><td>#${c.customer_id}</td><td><span class="risk-badge ${riskClass}">${c.risk}</span></td><td>${c.purchases}</td><td>${c.avg_rating}⭐</td><td>$${c.total_spent}</td></tr>`;
                            });
                            tableHtml += '</table></div>';
                            document.getElementById('high-risk-table').innerHTML = tableHtml;
                        }
                    }
                });
            
            // Fetch sentiment
            fetch('/api/sentiment')
                .then(r => r.json())
                .then(sentiment => {
                    if (sentiment.status !== 'No data') {
                        document.getElementById('overall-sentiment').textContent = sentiment.overall_sentiment.toFixed(2);
                        document.getElementById('sentiment-label').textContent = sentiment.sentiment_label;
                        document.getElementById('positive-ratio').textContent = sentiment.positive_ratio + '%';
                        document.getElementById('negative-ratio').textContent = sentiment.negative_ratio + '%';
                        document.getElementById('sentiment-count').textContent = sentiment.total_analyzed;
                        
                        if (sentiment.trend && sentiment.trend.length > 0) {
                            sentimentTrendChart.data.labels = sentiment.trend.map(t => t.timestamp.split('T')[1].split('.')[0]);
                            sentimentTrendChart.data.datasets[0].data = sentiment.trend.map(t => t.avg_sentiment);
                            sentimentTrendChart.update();
                        }
                        
                        if (sentiment.category_sentiment) {
                            let catHtml = '<div class="ml-grid">';
                            Object.entries(sentiment.category_sentiment).forEach(([cat, data]) => {
                                catHtml += `<div class="ml-card"><h4>${cat}</h4><p>${data.label} (${data.avg_score.toFixed(2)})</p><p>Reviews: ${data.count}</p></div>`;
                            });
                            catHtml += '</div>';
                            document.getElementById('category-sentiment').innerHTML = catHtml;
                        }
                    }
                });
        }
        
        initCharts();
        updateDashboard();
        setInterval(updateDashboard, 2000);
    </script>
</body>
</html>
"""

# ============================================================================
# DASHBOARD CLASS
# ============================================================================

class Dashboard:
    """Web dashboard with ML endpoints"""
    
    def __init__(self, analytics, ml_analytics, sentiment_analyzer, behavior_predictor):
        self.app = Flask(__name__)
        CORS(self.app)
        self.analytics = analytics
        self.ml_analytics = ml_analytics
        self.sentiment_analyzer = sentiment_analyzer
        self.behavior_predictor = behavior_predictor
        
        @self.app.route('/')
        def index():
            return render_template_string(DASHBOARD_HTML)
        
        @self.app.route('/api/analytics')
        def get_analytics():
            summary = self.analytics.get_summary()
            return jsonify({
                'overall': summary['overall'],
                'category_sales': summary['category_sales'],
                'payment_methods': summary['payment_methods'],
                'season_sales': summary['season_sales'],
                'gender_dist': summary.get('gender_distribution', {}),
                'age_dist': summary.get('age_groups', {}),
                'top_products': [{'name': p, 'count': c} for p, c in sorted(self.analytics.product_counts.items(), key=lambda x: x[1], reverse=True)[:5]],
                'top_locations': [{'name': l, 'revenue': s} for l, s in sorted(self.analytics.location_sales.items(), key=lambda x: x[1], reverse=True)[:5]],
                'time_series': summary['time_series']
            })
        
        @self.app.route('/api/churn')
        def get_churn():
            return jsonify(self.ml_analytics.get_ml_summary())
        
        @self.app.route('/api/sentiment')
        def get_sentiment():
            return jsonify(self.sentiment_analyzer.get_summary())
        
        logger.info("✅ ML-Enhanced Dashboard initialized with Churn Prediction")
    
    def run(self):
        logger.info(f"🌐 Starting dashboard on http://localhost:{Config.PORT}")
        self.app.run(host='0.0.0.0', port=Config.PORT, debug=False, threaded=True)

# ============================================================================
# BIGQUERY SIMULATOR
# ============================================================================

class BigQuerySimulator:
    def __init__(self):
        self.stored_data = []
        logger.info("✅ BigQuery Simulator initialized")
    
    def store_batch(self, analytics_summary, ml_summary):
        record = {
            'timestamp': datetime.now().isoformat(),
            'analytics': analytics_summary,
            'ml_insights': ml_summary
        }
        self.stored_data.append(record)
        if len(self.stored_data) > 100:
            self.stored_data.pop(0)
        logger.info(f"💾 Stored batch. Total: {len(self.stored_data)}")

# ============================================================================
# MAIN APPLICATION
# ============================================================================

class StreamingAnalyticsApp:
    def __init__(self):
        logger.info("=" * 70)
        logger.info("🚀 Real-Time Customer Analytics with Churn Prediction")
        logger.info("   ML Engine: Logistic Regression (retrains every 500 records)")
        logger.info("=" * 70)
        
        self.kafka = KafkaSimulator()
        self.producer = ShoppingDataProducer(Config.CSV_FILE, self.kafka)
        self.processor = StreamProcessor(self.kafka)
        self.bigquery = BigQuerySimulator()
        self.dashboard = Dashboard(
            self.processor.analytics,
            self.processor.ml_analytics,
            self.processor.sentiment_analyzer,
            self.processor.behavior_predictor
        )
        
        logger.info("✅ All components initialized")
    
    def start(self):
        logger.info("\n🚀 Starting Real-Time ML Analytics System...\n")
        
        self.processor.start()
        self.producer.start_streaming()
        
        def storage_loop():
            while True:
                time.sleep(10)
                summary = self.processor.analytics.get_summary()
                ml_summary = self.processor.ml_analytics.get_ml_summary()
                self.bigquery.store_batch(summary, ml_summary)
        
        threading.Thread(target=storage_loop, daemon=True).start()
        
        logger.info("\n" + "=" * 70)
        logger.info("🌐 Dashboard: http://localhost:5000")
        logger.info("🤖 ML Features: Churn Prediction (Logistic Regression)")
        logger.info("📊 Retraining: Every 500 records automatically")
        logger.info("=" * 70 + "\n")
        
        try:
            self.dashboard.run()
        except KeyboardInterrupt:
            self.stop()
    
    def stop(self):
        logger.info("\n🛑 Stopping system...")
        self.producer.stop_streaming()
        self.processor.stop()

# ============================================================================
# ENTRY POINT
# ============================================================================

if __name__ == '__main__':
    try:
        app = StreamingAnalyticsApp()
        app.start()
    except Exception as e:
        logger.error(f"Application error: {e}", exc_info=True)
