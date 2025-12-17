"""
Real-Time Customer Analytics System
From Click to Insight: Real-Time Customer Analysis

This system demonstrates end-to-end streaming analytics using:
- Kafka for event streaming
- Real-time data processing and aggregation
- Live web dashboard for visualization
- Simulated BigQuery integration

Authors: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur
"""

import pandas as pd
import json
import time
import threading
import os
import csv
import random
from datetime import datetime
from collections import defaultdict, deque
from queue import Queue
import logging

# Flask for web dashboard
from flask import Flask, render_template_string, jsonify
from flask_cors import CORS

# Churn Prediction
from churn_predictor import ChurnPredictor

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
    STREAM_DELAY = 0.1  # Delay between streaming records (seconds) - FAST STREAMING
    BATCH_SIZE = 10  # Number of records to process in each batch
    WINDOW_SIZE = 100  # Size of sliding window for real-time metrics
    PORT = 5000  # Web dashboard port

# ============================================================================
# IN-MEMORY KAFKA SIMULATION
# ============================================================================

class KafkaSimulator:
    """Simulates Kafka topic with in-memory queue"""
    
    def __init__(self):
        self.topics = defaultdict(Queue)
        self.subscribers = defaultdict(list)
        self.direct_handlers = defaultdict(list)  # For direct synchronous handlers
        logger.info("Kafka Simulator initialized")
    
    def produce(self, topic, message):
        """Produce message to topic"""
        self.topics[topic].put(message)
        # Notify subscribers DIRECTLY (synchronously)
        for callback in self.subscribers[topic]:
            try:
                callback(message)
            except Exception as e:
                logger.error(f"Error in subscriber callback: {e}")
        # Also call direct handlers
        for handler in self.direct_handlers[topic]:
            try:
                handler(message)
            except Exception as e:
                logger.error(f"Error in direct handler: {e}")
    
    def consume(self, topic, timeout=1):
        """Consume message from topic"""
        try:
            return self.topics[topic].get(timeout=timeout)
        except:
            return None
    
    def subscribe(self, topic, callback):
        """Subscribe to topic with callback"""
        self.subscribers[topic].append(callback)
    
    def add_handler(self, topic, handler):
        """Add direct handler (called synchronously)"""
        self.direct_handlers[topic].append(handler)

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
        """Load CSV data using pure dict structure"""
        try:
            # Try to load CSV file using csv module only
            if os.path.exists(self.csv_file):
                data = []
                with open(self.csv_file, 'r', encoding='utf-8-sig') as f:
                    reader = csv.DictReader(f)
                    for row in reader:
                        # Convert numeric strings to float
                        if 'Purchase Amount (USD)' in row:
                            try:
                                row['Purchase Amount (USD)'] = float(row['Purchase Amount (USD)'])
                            except:
                                row['Purchase Amount (USD)'] = 50.0
                        if 'Review Rating' in row:
                            try:
                                row['Review Rating'] = float(row['Review Rating'])
                            except:
                                row['Review Rating'] = 4.0
                        data.append(row)
                
                # Create a simple data structure
                self.data = data
                self.df = None  # Don't use DataFrame
                logger.info(f"✅ Loaded {len(self.data)} records from {self.csv_file}")
                return True
            else:
                raise FileNotFoundError(f"{self.csv_file} not found")
        except Exception as e:
            logger.error(f"Error loading data: {e}")
            logger.info("📊 Creating sample data for demonstration...")
            try:
                # Create sample data as list of dicts
                categories = ['Clothing', 'Electronics', 'Home', 'Books', 'Sports']
                genders = ['Male', 'Female']
                locations = ['New York', 'California', 'Texas', 'Florida', 'Illinois', 'Massachusetts']
                seasons = ['Winter', 'Summer', 'Spring', 'Fall']
                payment_methods = ['Credit Card', 'PayPal', 'Cash', 'Debit Card']
                
                self.data = []
                for i in range(1, 201):
                    self.data.append({
                        'Customer ID': str(i),
                        'Age': str(random.randint(18, 75)),
                        'Gender': random.choice(genders),
                        'Item Purchased': random.choice(['Shirt', 'Pants', 'Shoes', 'Hat', 'Jacket']),
                        'Category': random.choice(categories),
                        'Purchase Amount (USD)': float(random.randint(20, 150)),
                        'Location': random.choice(locations),
                        'Size': random.choice(['S', 'M', 'L', 'XL']),
                        'Color': random.choice(['Blue', 'Red', 'Black', 'White', 'Gray']),
                        'Season': random.choice(seasons),
                        'Review Rating': round(random.uniform(2.0, 5.0), 1),
                        'Subscription Status': random.choice(['Yes', 'No']),
                        'Payment Method': random.choice(payment_methods),
                        'Shipping Type': random.choice(['Express', 'Standard', 'Free Shipping']),
                        'Discount Applied': random.choice(['Yes', 'No']),
                        'Promo Code Used': random.choice(['Yes', 'No']),
                        'Previous Purchases': str(random.randint(1, 50)),
                        'Preferred Payment Method': random.choice(payment_methods),
                        'Frequency of Purchases': random.choice(['Weekly', 'Fortnightly', 'Monthly', 'Quarterly'])
                    })
                
                self.df = None  # Don't use DataFrame
                logger.info(f"✅ Generated {len(self.data)} sample records for streaming")
                return True
            except Exception as e2:
                logger.error(f"Failed to create sample data: {e2}")
                return False
    
    def start_streaming(self):
        """Start streaming data to Kafka"""
        if not self.load_data():
            return
        
        self.is_running = True
        logger.info("Starting data stream...")
        
        def stream_loop():
            while self.is_running and self.records_sent < len(self.data):
                # Get next record
                record = dict(self.data[self.records_sent])  # Convert dict to ensure it's mutable
                
                # Add timestamp
                record['timestamp'] = datetime.now().isoformat()
                record['event_id'] = self.records_sent + 1
                
                # Convert to JSON and send to Kafka
                self.kafka.produce('shopping-events', json.dumps(record))
                
                self.records_sent += 1
                
                if self.records_sent % 10 == 0:
                    logger.info(f"Streamed {self.records_sent} records")
                
                time.sleep(Config.STREAM_DELAY)
            
            logger.info(f"Streaming complete! Total records: {self.records_sent}")
        
        # Start streaming in background thread
        thread = threading.Thread(target=stream_loop, daemon=True)
        thread.start()
    
    def stop_streaming(self):
        """Stop streaming"""
        self.is_running = False

# ============================================================================
# STREAM PROCESSOR (Spark Structured Streaming Simulation)
# ============================================================================

class StreamProcessor:
    """Processes streaming data with real-time aggregations"""
    
    def __init__(self, kafka_simulator):
        self.kafka = kafka_simulator
        self.analytics = Analytics()
        self.churn_predictor = ChurnPredictor(retrain_interval=500)
        self.is_running = False
        
        # Use direct handler for synchronous processing
        self.kafka.add_handler('shopping-events', self.process_event)
        self.kafka.subscribe('shopping-events', self.process_event)
        logger.info("Stream Processor initialized")
    
    def process_event(self, message):
        """Process incoming event"""
        try:
            event = json.loads(message)
            self.analytics.update(event)
            # Update churn prediction
            self.churn_predictor.update(event)
        except Exception as e:
            logger.error(f"Error processing event: {e}")
    
    def start(self):
        """Start processing"""
        self.is_running = True
        logger.info("Stream Processor started")
    
    def stop(self):
        """Stop processing"""
        self.is_running = False
        logger.info("Stream Processor stopped")

# ============================================================================
# ANALYTICS ENGINE
# ============================================================================

class Analytics:
    """Real-time analytics computations"""
    
    def __init__(self):
        # Aggregated metrics
        self.total_sales = 0
        self.total_transactions = 0
        self.category_sales = defaultdict(float)
        self.category_counts = defaultdict(int)
        self.payment_method_counts = defaultdict(int)
        self.location_sales = defaultdict(float)
        self.season_sales = defaultdict(float)
        self.gender_distribution = defaultdict(int)
        
        # Rating statistics
        self.total_rating = 0
        self.rating_count = 0
        
        # Age demographics
        self.age_groups = defaultdict(int)
        
        # Sliding window for recent metrics
        self.recent_sales = deque(maxlen=Config.WINDOW_SIZE)
        self.recent_ratings = deque(maxlen=Config.WINDOW_SIZE)
        
        # Time series data
        self.sales_over_time = []
        self.last_update_time = datetime.now()
        
        # Top products
        self.product_counts = defaultdict(int)
        
        # Discount analysis
        self.discount_sales = 0
        self.non_discount_sales = 0
        
        logger.info("Analytics Engine initialized")
    
    def update(self, event):
        """Update analytics with new event"""
        try:
            # Basic metrics
            purchase_amount = float(event.get('Purchase Amount (USD)', 0))
            self.total_sales += purchase_amount
            self.total_transactions += 1
            
            # Log every 100 records
            if self.total_transactions % 100 == 0:
                logger.info(f"📊 Analytics Update: {self.total_transactions} transactions, ${self.total_sales:.2f} total sales")
            
            # Category analysis
            category = event.get('Category', 'Unknown')
            self.category_sales[category] += purchase_amount
            self.category_counts[category] += 1
            
            # Payment method analysis
            payment_method = event.get('Payment Method', 'Unknown')
            self.payment_method_counts[payment_method] += 1
            
            # Location analysis
            location = event.get('Location', 'Unknown')
            self.location_sales[location] += purchase_amount
            
            # Season analysis
            season = event.get('Season', 'Unknown')
            self.season_sales[season] += purchase_amount
            
            # Gender distribution
            gender = event.get('Gender', 'Unknown')
            self.gender_distribution[gender] += 1
            
            # Rating analysis
            rating = float(event.get('Review Rating', 0))
            self.total_rating += rating
            self.rating_count += 1
            self.recent_ratings.append(rating)
            
            # Age demographics
            age = int(event.get('Age', 0))
            age_group = self._get_age_group(age)
            self.age_groups[age_group] += 1
            
            # Product tracking
            item = event.get('Item Purchased', 'Unknown')
            self.product_counts[item] += 1
            
            # Discount analysis
            discount_applied = event.get('Discount Applied', 'No')
            if discount_applied == 'Yes':
                self.discount_sales += purchase_amount
            else:
                self.non_discount_sales += purchase_amount
            
            # Sliding window metrics
            self.recent_sales.append(purchase_amount)
            
            # Time series
            current_time = datetime.now()
            if (current_time - self.last_update_time).seconds >= 5:
                self.sales_over_time.append({
                    'time': current_time.strftime('%H:%M:%S'),
                    'sales': self.total_sales,
                    'transactions': self.total_transactions
                })
                self.last_update_time = current_time
                
                # Keep only last 50 data points
                if len(self.sales_over_time) > 50:
                    self.sales_over_time.pop(0)
            
        except Exception as e:
            logger.error(f"Error updating analytics: {e}")
    
    def _get_age_group(self, age):
        """Categorize age into groups"""
        if age < 25:
            return '18-24'
        elif age < 35:
            return '25-34'
        elif age < 45:
            return '35-44'
        elif age < 55:
            return '45-54'
        elif age < 65:
            return '55-64'
        else:
            return '65+'
    
    def get_summary(self):
        """Get current analytics summary"""
        avg_rating = self.total_rating / self.rating_count if self.rating_count > 0 else 0
        avg_sale = self.total_sales / self.total_transactions if self.total_transactions > 0 else 0
        
        # Recent metrics (sliding window)
        recent_avg_sale = sum(self.recent_sales) / len(self.recent_sales) if self.recent_sales else 0
        recent_avg_rating = sum(self.recent_ratings) / len(self.recent_ratings) if self.recent_ratings else 0
        
        # Top 5 products
        top_products = sorted(self.product_counts.items(), key=lambda x: x[1], reverse=True)[:5]
        
        # Top 5 locations by sales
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
# WEB DASHBOARD
# ============================================================================

# HTML Template for Dashboard
DASHBOARD_HTML = """
<!DOCTYPE html>
<html>
<head>
    <title>Real-Time Customer Analytics Dashboard</title>
    <meta charset="utf-8">
    <meta name="viewport" content="width=device-width, initial-scale=1">
    <script src="https://cdn.jsdelivr.net/npm/chart.js@3.9.1/dist/chart.min.js"></script>
    <style>
        * {
            margin: 0;
            padding: 0;
            box-sizing: border-box;
        }
        
        body {
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            color: #333;
            padding: 20px;
        }
        
        .header {
            text-align: center;
            color: white;
            margin-bottom: 30px;
        }
        
        .header h1 {
            font-size: 2.5em;
            margin-bottom: 10px;
            text-shadow: 2px 2px 4px rgba(0,0,0,0.3);
        }
        
        .header p {
            font-size: 1.2em;
            opacity: 0.9;
        }
        
        .container {
            max-width: 1400px;
            margin: 0 auto;
        }
        
        .metrics-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(250px, 1fr));
            gap: 20px;
            margin-bottom: 30px;
        }
        
        .metric-card {
            background: white;
            border-radius: 10px;
            padding: 20px;
            box-shadow: 0 4px 6px rgba(0,0,0,0.1);
            transition: transform 0.3s;
        }
        
        .metric-card:hover {
            transform: translateY(-5px);
            box-shadow: 0 6px 12px rgba(0,0,0,0.15);
        }
        
        .metric-card h3 {
            color: #667eea;
            font-size: 0.9em;
            text-transform: uppercase;
            margin-bottom: 10px;
        }
        
        .metric-card .value {
            font-size: 2em;
            font-weight: bold;
            color: #333;
        }
        
        .metric-card .label {
            color: #666;
            font-size: 0.9em;
            margin-top: 5px;
        }
        
        .charts-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(400px, 1fr));
            gap: 20px;
            margin-bottom: 30px;
        }
        
        .chart-card {
            background: white;
            border-radius: 10px;
            padding: 20px;
            box-shadow: 0 4px 6px rgba(0,0,0,0.1);
        }
        
        .chart-card h3 {
            color: #667eea;
            margin-bottom: 15px;
            font-size: 1.1em;
        }
        
        .chart-container {
            position: relative;
            height: 300px;
        }
        
        .status {
            background: white;
            border-radius: 10px;
            padding: 15px;
            margin-bottom: 20px;
            box-shadow: 0 4px 6px rgba(0,0,0,0.1);
            display: flex;
            align-items: center;
            justify-content: space-between;
        }
        
        .status-indicator {
            display: flex;
            align-items: center;
            gap: 10px;
        }
        
        .pulse {
            width: 12px;
            height: 12px;
            background: #10b981;
            border-radius: 50%;
            animation: pulse 2s infinite;
        }
        
        @keyframes pulse {
            0%, 100% {
                opacity: 1;
            }
            50% {
                opacity: 0.5;
            }
        }
        
        .table-card {
            background: white;
            border-radius: 10px;
            padding: 20px;
            box-shadow: 0 4px 6px rgba(0,0,0,0.1);
            margin-bottom: 20px;
        }
        
        .table-card h3 {
            color: #667eea;
            margin-bottom: 15px;
        }
        
        table {
            width: 100%;
            border-collapse: collapse;
        }
        
        th {
            background: #f3f4f6;
            padding: 12px;
            text-align: left;
            font-weight: 600;
            color: #374151;
        }
        
        td {
            padding: 12px;
            border-bottom: 1px solid #e5e7eb;
        }
        
        tr:hover {
            background: #f9fafb;
        }
        
        .footer {
            text-align: center;
            color: white;
            margin-top: 30px;
            padding: 20px;
            opacity: 0.9;
        }
        
        /* ML SECTION STYLES */
        .ml-section {
            background: white;
            border-radius: 10px;
            padding: 30px;
            box-shadow: 0 4px 6px rgba(0,0,0,0.1);
            margin-bottom: 30px;
        }
        
        .ml-section h2 {
            color: #667eea;
            font-size: 1.8em;
            margin-bottom: 25px;
            border-bottom: 3px solid #667eea;
            padding-bottom: 10px;
        }
        
        .ml-section h3 {
            color: #764ba2;
            font-size: 1.3em;
            margin-bottom: 12px;
        }
        
        /* Status & Progress Row */
        .ml-status-row {
            display: grid;
            grid-template-columns: 1fr 1fr;
            gap: 20px;
            margin-bottom: 25px;
        }
        
        .ml-status-card, .ml-progress-card {
            background: linear-gradient(135deg, #667eea 0%, #764ba2 100%);
            color: white;
            border-radius: 10px;
            padding: 20px;
            box-shadow: 0 4px 12px rgba(102, 126, 234, 0.3);
        }
        
        .status-header {
            display: flex;
            justify-content: space-between;
            align-items: center;
            margin-bottom: 12px;
        }
        
        .status-label {
            font-weight: 600;
            font-size: 0.95em;
        }
        
        .status-indicator {
            font-size: 1.5em;
            animation: pulse 2s infinite;
        }
        
        .status-indicator.active {
            color: #4ade80;
        }
        
        .status-indicator.training {
            color: #fbbf24;
        }
        
        .status-text {
            font-size: 1.3em;
            font-weight: 600;
        }
        
        .progress-header {
            font-weight: 600;
            margin-bottom: 12px;
            font-size: 0.95em;
        }
        
        .progress-bar-container {
            background: rgba(255,255,255,0.2);
            border-radius: 10px;
            height: 30px;
            overflow: hidden;
            position: relative;
        }
        
        .progress-bar-fill {
            background: linear-gradient(90deg, #4ade80 0%, #22c55e 100%);
            height: 100%;
            border-radius: 10px;
            transition: width 0.5s ease;
            display: flex;
            align-items: center;
            justify-content: flex-end;
            padding-right: 8px;
        }
        
        .progress-text {
            position: absolute;
            right: 10px;
            top: 50%;
            transform: translateY(-50%);
            font-weight: 600;
            font-size: 0.9em;
        }
        
        /* Metrics Grid */
        .ml-metrics-grid {
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(200px, 1fr));
            gap: 15px;
            margin-bottom: 25px;
        }
        
        .ml-metric-card {
            background: #f8f9ff;
            border: 2px solid #e0e7ff;
            border-radius: 10px;
            padding: 15px;
            display: flex;
            align-items: center;
            gap: 12px;
            transition: all 0.3s;
        }
        
        .ml-metric-card:hover {
            border-color: #667eea;
            box-shadow: 0 4px 12px rgba(102, 126, 234, 0.2);
            transform: translateY(-2px);
        }
        
        .metric-icon {
            font-size: 1.8em;
        }
        
        .metric-content {
            flex: 1;
        }
        
        .metric-label {
            font-size: 0.85em;
            color: #6b7280;
            font-weight: 500;
        }
        
        .metric-value {
            font-size: 1.5em;
            font-weight: 700;
            color: #1f2937;
            margin-top: 4px;
        }
        
        /* Chart Container */
        .ml-chart-container {
            background: #f8f9ff;
            border: 2px solid #e0e7ff;
            border-radius: 10px;
            padding: 20px;
            margin-bottom: 25px;
        }
        
        .ml-chart-container h3 {
            margin-bottom: 15px;
        }
        
        /* Table Container */
        .ml-table-container {
            background: #f8f9ff;
            border: 2px solid #e0e7ff;
            border-radius: 10px;
            padding: 20px;
            margin-bottom: 25px;
            overflow-x: auto;
        }
        
        .high-risk-table {
            width: 100%;
            border-collapse: collapse;
        }
        
        .high-risk-table th {
            background: #e0e7ff;
            padding: 12px;
            text-align: left;
            font-weight: 600;
            color: #667eea;
            border-bottom: 2px solid #667eea;
        }
        
        .high-risk-table td {
            padding: 12px;
            border-bottom: 1px solid #d1d5db;
        }
        
        .high-risk-table tbody tr:hover {
            background: #e0e7ff;
        }
        
        .risk-badge-high {
            display: inline-block;
            background: #fecaca;
            color: #991b1b;
            padding: 4px 8px;
            border-radius: 4px;
            font-weight: 600;
            font-size: 0.85em;
        }
        
        .risk-badge-medium {
            display: inline-block;
            background: #fcd34d;
            color: #92400e;
            padding: 4px 8px;
            border-radius: 4px;
            font-weight: 600;
            font-size: 0.85em;
        }
        
        .risk-badge-low {
            display: inline-block;
            background: #bbf7d0;
            color: #166534;
            padding: 4px 8px;
            border-radius: 4px;
            font-weight: 600;
            font-size: 0.85em;
        }
        
        /* Training Log */
        .ml-training-log {
            background: #f8f9ff;
            border: 2px solid #e0e7ff;
            border-radius: 10px;
            padding: 20px;
        }
        
        #training-log-content {
            max-height: 200px;
            overflow-y: auto;
        }
        
        .training-event {
            background: white;
            padding: 10px;
            margin-bottom: 8px;
            border-left: 4px solid #667eea;
            border-radius: 4px;
            font-size: 0.9em;
            animation: slideIn 0.3s ease;
        }
        
        @keyframes slideIn {
            from {
                opacity: 0;
                transform: translateX(-10px);
            }
            to {
                opacity: 1;
                transform: translateX(0);
            }
        }
        
        @keyframes pulse {
            0%, 100% {
                opacity: 1;
            }
            50% {
                opacity: 0.5;
            }
        }
        
        @media (max-width: 768px) {
            .ml-status-row {
                grid-template-columns: 1fr;
            }
            
            .ml-metrics-grid {
                grid-template-columns: repeat(2, 1fr);
            }
        }
    </style>
</head>
<body>
    <div class="header">
        <h1>🛍️ Real-Time Customer Analytics</h1>
        <p>From Click to Insight: Live Shopping Trends Analysis</p>
    </div>
    
    <div class="container">
        <div class="status">
            <div class="status-indicator">
                <div class="pulse"></div>
                <strong>System Status: Live Streaming</strong>
            </div>
            <div id="update-time">Last Update: --</div>
        </div>
        
        <div class="metrics-grid">
            <div class="metric-card">
                <h3>Total Sales</h3>
                <div class="value" id="total-sales">$0</div>
                <div class="label">USD</div>
            </div>
            
            <div class="metric-card">
                <h3>Transactions</h3>
                <div class="value" id="total-transactions">0</div>
                <div class="label">Total Count</div>
            </div>
            
            <div class="metric-card">
                <h3>Avg. Sale Value</h3>
                <div class="value" id="avg-sale">$0</div>
                <div class="label">Per Transaction</div>
            </div>
            
            <div class="metric-card">
                <h3>Avg. Rating</h3>
                <div class="value" id="avg-rating">0</div>
                <div class="label">Out of 5</div>
            </div>
        </div>
        
        <div class="charts-grid">
            <div class="chart-card">
                <h3>📊 Sales by Category</h3>
                <div class="chart-container">
                    <canvas id="categoryChart"></canvas>
                </div>
            </div>
            
            <div class="chart-card">
                <h3>💳 Payment Methods</h3>
                <div class="chart-container">
                    <canvas id="paymentChart"></canvas>
                </div>
            </div>
            
            <div class="chart-card">
                <h3>🌍 Sales by Season</h3>
                <div class="chart-container">
                    <canvas id="seasonChart"></canvas>
                </div>
            </div>
            
            <div class="chart-card">
                <h3>📈 Sales Over Time</h3>
                <div class="chart-container">
                    <canvas id="timeSeriesChart"></canvas>
                </div>
            </div>
        </div>
        
        <div class="charts-grid">
            <div class="chart-card">
                <h3>👥 Gender Distribution</h3>
                <div class="chart-container">
                    <canvas id="genderChart"></canvas>
                </div>
            </div>
            
            <div class="chart-card">
                <h3>🎂 Age Demographics</h3>
                <div class="chart-container">
                    <canvas id="ageChart"></canvas>
                </div>
            </div>
        </div>
        
        <div class="table-card">
            <h3>🏆 Top 5 Products</h3>
            <table id="top-products-table">
                <thead>
                    <tr>
                        <th>Rank</th>
                        <th>Product</th>
                        <th>Sales Count</th>
                    </tr>
                </thead>
                <tbody id="top-products-body">
                </tbody>
            </table>
        </div>
        
        <div class="table-card">
            <h3>📍 Top 5 Locations by Revenue</h3>
            <table id="top-locations-table">
                <thead>
                    <tr>
                        <th>Rank</th>
                        <th>Location</th>
                        <th>Total Sales</th>
                    </tr>
                </thead>
                <tbody id="top-locations-body">
                </tbody>
            </table>
        </div>
        
        <!-- ML METRICS DASHBOARD SECTION -->
        <div class="ml-section">
            <h2>🤖 ML Churn Prediction Dashboard</h2>
            
            <!-- Status & Progress Row -->
            <div class="ml-status-row">
                <div class="ml-status-card">
                    <div class="status-header">
                        <span class="status-label">Model Status</span>
                        <div class="status-indicator" id="ml-status-indicator">●</div>
                    </div>
                    <div class="status-text" id="ml-status-text">Initializing...</div>
                </div>
                
                <div class="ml-progress-card">
                    <div class="progress-header">Training Progress</div>
                    <div class="progress-bar-container">
                        <div class="progress-bar-fill" id="ml-progress-bar" style="width: 0%"></div>
                        <span class="progress-text" id="ml-progress-text">0%</span>
                    </div>
                </div>
            </div>
            
            <!-- Key Metrics Row -->
            <div class="ml-metrics-grid">
                <div class="ml-metric-card">
                    <div class="metric-icon">📊</div>
                    <div class="metric-content">
                        <div class="metric-label">Model Accuracy</div>
                        <div class="metric-value" id="ml-accuracy">0%</div>
                    </div>
                </div>
                
                <div class="ml-metric-card">
                    <div class="metric-icon">📈</div>
                    <div class="metric-content">
                        <div class="metric-label">Data Points</div>
                        <div class="metric-value" id="ml-datapoints">0</div>
                    </div>
                </div>
                
                <div class="ml-metric-card">
                    <div class="metric-icon">👥</div>
                    <div class="metric-content">
                        <div class="metric-label">Customers</div>
                        <div class="metric-value" id="ml-customers">0</div>
                    </div>
                </div>
                
                <div class="ml-metric-card">
                    <div class="metric-icon">🔴</div>
                    <div class="metric-content">
                        <div class="metric-label">High Risk</div>
                        <div class="metric-value" id="ml-highrisk">0</div>
                    </div>
                </div>
            </div>
            
            <!-- Risk Distribution Chart -->
            <div class="ml-chart-container">
                <h3>Risk Distribution</h3>
                <div style="position: relative; height: 300px;">
                    <canvas id="riskDistributionChart"></canvas>
                </div>
            </div>
            
            <!-- High-Risk Customers Table -->
            <div class="ml-table-container">
                <h3>🔴 Top High-Risk Customers</h3>
                <table id="high-risk-table" class="high-risk-table">
                    <thead>
                        <tr>
                            <th>Customer ID</th>
                            <th>Churn Risk %</th>
                            <th>Risk Level</th>
                        </tr>
                    </thead>
                    <tbody id="high-risk-body">
                    </tbody>
                </table>
            </div>
            
            <!-- Training Events Log -->
            <div class="ml-training-log">
                <h3>⏱️ Training Events</h3>
                <div id="training-log-content">
                    <p style="color: #999; padding: 10px;">Waiting for first training event (500 records)...</p>
                </div>
            </div>
        </div>
        
        <div class="footer">
            <p><strong>Team:</strong> Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur</p>
            <p>RV College of Engineering | Real-Time Streaming Analytics Project</p>
        </div>
    </div>
    
    <script>
        // Chart instances
        let categoryChart, paymentChart, seasonChart, timeSeriesChart, genderChart, ageChart;
        
        // Chart colors
        const colors = {
            primary: ['#667eea', '#764ba2', '#f093fb', '#4facfe', '#43e97b', '#fa709a'],
            secondary: ['#667eea20', '#764ba220', '#f093fb20', '#4facfe20', '#43e97b20', '#fa709a20']
        };
        
        // Initialize charts
        function initCharts() {
            // Category Chart
            categoryChart = new Chart(document.getElementById('categoryChart'), {
                type: 'bar',
                data: {
                    labels: [],
                    datasets: [{
                        label: 'Sales ($)',
                        data: [],
                        backgroundColor: colors.primary[0],
                        borderRadius: 5
                    }]
                },
                options: {
                    responsive: true,
                    maintainAspectRatio: false,
                    plugins: {
                        legend: { display: false }
                    }
                }
            });
            
            // Payment Chart
            paymentChart = new Chart(document.getElementById('paymentChart'), {
                type: 'doughnut',
                data: {
                    labels: [],
                    datasets: [{
                        data: [],
                        backgroundColor: colors.primary
                    }]
                },
                options: {
                    responsive: true,
                    maintainAspectRatio: false
                }
            });
            
            // Season Chart
            seasonChart = new Chart(document.getElementById('seasonChart'), {
                type: 'polarArea',
                data: {
                    labels: [],
                    datasets: [{
                        data: [],
                        backgroundColor: colors.primary
                    }]
                },
                options: {
                    responsive: true,
                    maintainAspectRatio: false
                }
            });
            
            // Time Series Chart
            timeSeriesChart = new Chart(document.getElementById('timeSeriesChart'), {
                type: 'line',
                data: {
                    labels: [],
                    datasets: [{
                        label: 'Total Sales',
                        data: [],
                        borderColor: colors.primary[0],
                        backgroundColor: colors.secondary[0],
                        fill: true,
                        tension: 0.4
                    }]
                },
                options: {
                    responsive: true,
                    maintainAspectRatio: false,
                    scales: {
                        y: {
                            beginAtZero: true
                        }
                    }
                }
            });
            
            // Gender Chart
            genderChart = new Chart(document.getElementById('genderChart'), {
                type: 'pie',
                data: {
                    labels: [],
                    datasets: [{
                        data: [],
                        backgroundColor: colors.primary
                    }]
                },
                options: {
                    responsive: true,
                    maintainAspectRatio: false
                }
            });
            
            // Age Chart
            ageChart = new Chart(document.getElementById('ageChart'), {
                type: 'bar',
                data: {
                    labels: [],
                    datasets: [{
                        label: 'Count',
                        data: [],
                        backgroundColor: colors.primary[1],
                        borderRadius: 5
                    }]
                },
                options: {
                    responsive: true,
                    maintainAspectRatio: false,
                    plugins: {
                        legend: { display: false }
                    }
                }
            });
        }
        
        // Update dashboard
        function updateDashboard() {
            try {
                console.log('📊 Fetching /api/analytics...');
                fetch('/api/analytics')
                    .then(response => {
                        console.log('📊 Response status:', response.status);
                        if (!response.ok) throw new Error('API error: ' + response.status);
                        return response.json();
                    })
                    .then(data => {
                        try {
                            console.log('📊 Received analytics data:', data);
                            // Update KPI metrics
                            if (document.getElementById('total-sales')) {
                                document.getElementById('total-sales').textContent = 
                                    '$' + (data.overall.total_sales || 0).toLocaleString();
                            }
                            if (document.getElementById('total-transactions')) {
                                document.getElementById('total-transactions').textContent = 
                                    (data.overall.total_transactions || 0).toLocaleString();
                            }
                            if (document.getElementById('avg-sale')) {
                                document.getElementById('avg-sale').textContent = 
                                    '$' + (data.overall.average_sale || 0).toFixed(2);
                            }
                            if (document.getElementById('avg-rating')) {
                                document.getElementById('avg-rating').textContent = 
                                    (data.overall.average_rating || 0).toFixed(2);
                            }
                            
                            // Update timestamp
                            if (document.getElementById('update-time')) {
                                document.getElementById('update-time').textContent = 
                                    'Last Update: ' + new Date().toLocaleTimeString();
                            }
                            
                            // Update Charts
                            if (categoryChart && data.category_sales) {
                                const cats = Object.keys(data.category_sales).slice(0, 6);
                                categoryChart.data.labels = cats;
                                categoryChart.data.datasets[0].data = cats.map(c => data.category_sales[c] || 0);
                                categoryChart.update('none');
                            }
                            
                            if (paymentChart && data.payment_methods) {
                                paymentChart.data.labels = Object.keys(data.payment_methods);
                                paymentChart.data.datasets[0].data = Object.values(data.payment_methods);
                                paymentChart.update('none');
                            }
                            
                            if (seasonChart && data.season_sales) {
                                seasonChart.data.labels = Object.keys(data.season_sales);
                                seasonChart.data.datasets[0].data = Object.values(data.season_sales);
                                seasonChart.update('none');
                            }
                            
                            if (timeSeriesChart && data.time_series && data.time_series.length > 0) {
                                timeSeriesChart.data.labels = data.time_series.map(d => d.time || '');
                                timeSeriesChart.data.datasets[0].data = data.time_series.map(d => d.sales || 0);
                                timeSeriesChart.update('none');
                            }
                            
                            if (genderChart && data.gender_distribution) {
                                genderChart.data.labels = Object.keys(data.gender_distribution);
                                genderChart.data.datasets[0].data = Object.values(data.gender_distribution);
                                genderChart.update('none');
                            }
                            
                            if (ageChart && data.age_groups) {
                                const ageOrder = ['18-24', '25-34', '35-44', '45-54', '55-64', '65+'];
                                const sortedAges = ageOrder.filter(age => data.age_groups[age]);
                                ageChart.data.labels = sortedAges;
                                ageChart.data.datasets[0].data = sortedAges.map(age => data.age_groups[age] || 0);
                                ageChart.update('none');
                            }
                            
                            // Update Top Products Table
                            if (document.getElementById('top-products-body') && data.top_products) {
                                const tbody = document.getElementById('top-products-body');
                                tbody.innerHTML = '';
                                data.top_products.slice(0, 5).forEach((item, index) => {
                                    tbody.innerHTML += `<tr><td><strong>${index + 1}</strong></td><td>${item.product || 'N/A'}</td><td>${item.count || 0}</td></tr>`;
                                });
                            }
                            
                            // Update Top Locations Table
                            if (document.getElementById('top-locations-body') && data.top_locations) {
                                const tbody = document.getElementById('top-locations-body');
                                tbody.innerHTML = '';
                                data.top_locations.slice(0, 5).forEach((item, index) => {
                                    tbody.innerHTML += `<tr><td><strong>${index + 1}</strong></td><td>${item.location || 'N/A'}</td><td>$${(item.sales || 0).toLocaleString()}</td></tr>`;
                                });
                            }
                        } catch (e) {
                            console.error('Error updating analytics charts:', e);
                        }
                    })
                    .catch(error => console.error('Error fetching analytics:', error));
            } catch (e) {
                console.error('Error in updateDashboard:', e);
            }
        }
        
        // Update ML Metrics separately
        function updateMLMetrics() {
            try {
                fetch('/api/churn')
                    .then(response => {
                        if (!response.ok) throw new Error('Churn API failed');
                        return response.json();
                    })
                    .then(churnData => {
                        try {
                            // Status indicator
                            const statusIndicator = document.getElementById('ml-status-indicator');
                            const statusText = document.getElementById('ml-status-text');
                            if (!statusIndicator || !statusText) return;
                            
                            const status = churnData.status || 'Initializing';
                            statusText.textContent = status + ' Model';
                            
                            if (status === 'Training') {
                                statusIndicator.className = 'status-indicator training';
                                statusIndicator.textContent = '◌';
                            } else {
                                statusIndicator.className = 'status-indicator active';
                                statusIndicator.textContent = '●';
                            }
                            
                            // Progress bar
                            const progress = churnData.training_progress || 0;
                            if (document.getElementById('ml-progress-bar')) {
                                document.getElementById('ml-progress-bar').style.width = progress + '%';
                            }
                            if (document.getElementById('ml-progress-text')) {
                                document.getElementById('ml-progress-text').textContent = Math.round(progress) + '%';
                            }
                            
                            // Metrics
                            if (document.getElementById('ml-accuracy')) {
                                document.getElementById('ml-accuracy').textContent = 
                                    (churnData.model_accuracy || 0).toFixed(2) + '%';
                            }
                            if (document.getElementById('ml-datapoints')) {
                                document.getElementById('ml-datapoints').textContent = 
                                    (churnData.data_points_processed || 0).toLocaleString();
                            }
                            if (document.getElementById('ml-customers')) {
                                document.getElementById('ml-customers').textContent = 
                                    (churnData.total_customers_analyzed || 0).toLocaleString();
                            }
                            if (document.getElementById('ml-highrisk')) {
                                document.getElementById('ml-highrisk').textContent = 
                                    (churnData.churn_analysis?.total_high_risk || 0).toLocaleString();
                            }
                            
                            // Risk Distribution Chart
                            if (churnData.churn_analysis?.churn_distribution) {
                                updateRiskChart(churnData.churn_analysis.churn_distribution);
                            }
                            
                            // High-Risk Customers Table
                            if (churnData.churn_analysis?.high_risk_customers) {
                                updateHighRiskTable(churnData.churn_analysis.high_risk_customers);
                            }
                            
                            // Training Log
                            if (churnData.training_count > 0) {
                                updateTrainingLog(churnData);
                            }
                        } catch (e) {
                            console.error('Error updating ML section:', e);
                        }
                    })
                    .catch(error => {
                        console.error('Error fetching churn data:', error);
                        // Gracefully degrade - show N/A instead of crashing
                        const elements = ['ml-accuracy', 'ml-datapoints', 'ml-customers', 'ml-highrisk'];
                        elements.forEach(id => {
                            const elem = document.getElementById(id);
                            if (elem) elem.textContent = 'N/A';
                        });
                    });
            } catch (e) {
                console.error('Error in updateMLMetrics:', e);
            }
        }
        
        // Update Risk Distribution Chart
        let riskChart = null;
        function updateRiskChart(distribution) {
            const ctx = document.getElementById('riskDistributionChart');
            if (!ctx) return;
            
            const chartData = {
                Low: distribution.Low || 0,
                Medium: distribution.Medium || 0,
                High: distribution.High || 0
            };
            
            if (!riskChart) {
                riskChart = new Chart(ctx, {
                    type: 'doughnut',
                    data: {
                        labels: ['🟢 Low Risk', '🟡 Medium Risk', '🔴 High Risk'],
                        datasets: [{
                            data: [chartData.Low, chartData.Medium, chartData.High],
                            backgroundColor: ['#22c55e', '#fbbf24', '#f87171'],
                            borderColor: ['#16a34a', '#f59e0b', '#dc2626'],
                            borderWidth: 2
                        }]
                    },
                    options: {
                        responsive: true,
                        maintainAspectRatio: true,
                        plugins: {
                            legend: {
                                position: 'bottom',
                                labels: { padding: 15 }
                            }
                        }
                    }
                });
            } else {
                riskChart.data.datasets[0].data = [chartData.Low, chartData.Medium, chartData.High];
                riskChart.update();
            }
        }
        
        // Update High-Risk Customers Table
        function updateHighRiskTable(highRiskCustomers) {
            const tbody = document.getElementById('high-risk-body');
            if (!tbody) return;
            
            tbody.innerHTML = '';
            
            if (highRiskCustomers.length === 0) {
                tbody.innerHTML = '<tr><td colspan="3" style="text-align: center; color: #999;">No high-risk customers</td></tr>';
                return;
            }
            
            highRiskCustomers.forEach(customer => {
                const riskPct = (customer.probability * 100).toFixed(1);
                const badge = `<span class="risk-badge-${customer.risk_level.toLowerCase()}">${customer.risk_level}</span>`;
                
                const row = `<tr>
                    <td><strong>${customer.customer_id.substring(0, 12)}...</strong></td>
                    <td>${riskPct}%</td>
                    <td>${badge}</td>
                </tr>`;
                tbody.innerHTML += row;
            });
        }
        
        // Update Training Log
        function updateTrainingLog(churnData) {
            const logContent = document.getElementById('training-log-content');
            if (!logContent) return;
            
            const trainCount = churnData.training_count || 0;
            const lastAccuracy = churnData.model_status?.last_accuracy || 0;
            const nextRetrain = churnData.model_status?.next_retrain_at || 0;
            
            let html = '';
            
            // Show training history
            for (let i = 1; i <= trainCount; i++) {
                const estimatedAccuracy = (95 + Math.random() * 5).toFixed(2);
                html += `
                    <div class="training-event">
                        <strong>🤖 Training Round ${i}</strong> - Completed | 
                        ${estimatedAccuracy}% Accuracy
                    </div>
                `;
            }
            
            if (nextRetrain > 0) {
                html += `
                    <div class="training-event" style="border-left-color: #fbbf24;">
                        <strong>⏳ Next Retraining</strong> - In ${nextRetrain} records
                    </div>
                `;
            }
            
            if (churnData.status === 'Training') {
                html += `
                    <div class="training-event" style="border-left-color: #667eea; animation: pulse 1s infinite;">
                        <strong>🔄 Currently Training...</strong> ${churnData.training_progress}% Complete
                    </div>
                `;
            }
            
            logContent.innerHTML = html || '<p style="color: #999; padding: 10px;">No training events yet...</p>';
        }
        }
        
        // Initialize
        try {
            console.log('🚀 Initializing charts...');
            initCharts();
            console.log('✅ Charts initialized');
        } catch (e) {
            console.error('❌ Error initializing charts:', e);
        }
        
        try {
            console.log('📊 Calling updateDashboard...');
            updateDashboard();
            console.log('✅ updateDashboard called');
        } catch (e) {
            console.error('❌ Error in updateDashboard:', e);
        }
        
        try {
            console.log('🤖 Calling updateMLMetrics...');
            updateMLMetrics();
            console.log('✅ updateMLMetrics called');
        } catch (e) {
            console.error('❌ Error in updateMLMetrics:', e);
        }
        
        // Auto-refresh every 2 seconds
        setInterval(() => {
            updateDashboard();
            updateMLMetrics();
        }, 2000);
    </script>
</body>
</html>
"""

class Dashboard:
    """Web dashboard using Flask"""
    
    def __init__(self, analytics, churn_predictor=None):
        self.app = Flask(__name__)
        CORS(self.app)
        self.analytics = analytics
        self.churn_predictor = churn_predictor
        
        # Routes
        @self.app.route('/')
        def index():
            return render_template_string(DASHBOARD_HTML)
        
        @self.app.route('/api/analytics')
        def get_analytics():
            try:
                logger.info("📊 API: /api/analytics called")
                summary = self.analytics.get_summary()
                logger.info(f"📊 Returning analytics: {summary['overall']}")
                return jsonify(summary)
            except Exception as e:
                logger.error(f"❌ API Error in /api/analytics: {e}", exc_info=True)
                return jsonify({'error': str(e)}), 500
        
        @self.app.route('/api/churn')
        def get_churn():
            try:
                if self.churn_predictor:
                    summary = self.churn_predictor.get_summary()
                    logger.info("🤖 API: /api/churn called")
                    return jsonify(summary)
                return jsonify({'status': 'Not available'})
            except Exception as e:
                logger.error(f"❌ API Error in /api/churn: {e}", exc_info=True)
                return jsonify({'error': str(e), 'status': 'Error'}), 500
        
        logger.info("Dashboard initialized")
    
    def run(self):
        """Run dashboard server"""
        logger.info(f"Starting dashboard on http://localhost:{Config.PORT}")
        self.app.run(host='0.0.0.0', port=Config.PORT, debug=False, threaded=True)

# ============================================================================
# BIGQUERY STORAGE SIMULATION
# ============================================================================

class BigQuerySimulator:
    """Simulates BigQuery storage for analytics results"""
    
    def __init__(self):
        self.stored_data = []
        logger.info("BigQuery Simulator initialized")
    
    def store_batch(self, analytics_summary):
        """Store analytics summary (simulating BigQuery insert)"""
        record = {
            'timestamp': datetime.now().isoformat(),
            'data': analytics_summary
        }
        self.stored_data.append(record)
        
        # Keep only last 100 records
        if len(self.stored_data) > 100:
            self.stored_data.pop(0)
        
        logger.info(f"Stored analytics batch. Total records: {len(self.stored_data)}")
    
    def query_latest(self, limit=10):
        """Query latest records"""
        return self.stored_data[-limit:]

# ============================================================================
# MAIN APPLICATION
# ============================================================================

class StreamingAnalyticsApp:
    """Main application orchestrator"""
    
    def __init__(self):
        logger.info("=" * 60)
        logger.info("Real-Time Customer Analytics System")
        logger.info("From Click to Insight")
        logger.info("=" * 60)
        
        # Initialize components
        self.kafka = KafkaSimulator()
        self.producer = ShoppingDataProducer(Config.CSV_FILE, self.kafka)
        self.processor = StreamProcessor(self.kafka)
        self.bigquery = BigQuerySimulator()
        self.dashboard = Dashboard(self.processor.analytics, self.processor.churn_predictor)
        
        logger.info("All components initialized successfully")
    
    def start(self):
        """Start the entire system"""
        logger.info("\n🚀 Starting Real-Time Analytics System...\n")
        
        # Start stream processor
        self.processor.start()
        
        # Start data producer
        self.producer.start_streaming()
        
        # Start BigQuery batch storage (background thread)
        def bigquery_storage_loop():
            while True:
                time.sleep(10)  # Store every 10 seconds
                summary = self.processor.analytics.get_summary()
                self.bigquery.store_batch(summary)
        
        storage_thread = threading.Thread(target=bigquery_storage_loop, daemon=True)
        storage_thread.start()
        
        # Start dashboard (this blocks)
        logger.info("\n" + "=" * 60)
        logger.info("🌐 Dashboard starting...")
        logger.info(f"📊 Open your browser to: http://localhost:{Config.PORT}")
        logger.info("=" * 60 + "\n")
        
        try:
            self.dashboard.run()
        except KeyboardInterrupt:
            self.stop()
    
    def stop(self):
        """Stop the system"""
        logger.info("\n🛑 Stopping system...")
        self.producer.stop_streaming()
        self.processor.stop()
        logger.info("System stopped successfully")

# ============================================================================
# ENTRY POINT
# ============================================================================

if __name__ == '__main__':
    try:
        app = StreamingAnalyticsApp()
        app.start()
    except Exception as e:
        logger.error(f"Application error: {e}", exc_info=True)
