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
from datetime import datetime
from collections import defaultdict, deque
from queue import Queue
import logging

# Flask for web dashboard
from flask import Flask, render_template_string, jsonify
from flask_cors import CORS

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
    STREAM_DELAY = 0.5  # Delay between streaming records (seconds)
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
        logger.info("Kafka Simulator initialized")
    
    def produce(self, topic, message):
        """Produce message to topic"""
        self.topics[topic].put(message)
        # Notify subscribers
        for callback in self.subscribers[topic]:
            callback(message)
    
    def consume(self, topic, timeout=1):
        """Consume message from topic"""
        try:
            return self.topics[topic].get(timeout=timeout)
        except:
            return None
    
    def subscribe(self, topic, callback):
        """Subscribe to topic with callback"""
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
        """Load CSV data"""
        try:
            self.df = pd.read_csv(self.csv_file)
            logger.info(f"Loaded {len(self.df)} records from {self.csv_file}")
            return True
        except Exception as e:
            logger.error(f"Error loading data: {e}")
            return False
    
    def start_streaming(self):
        """Start streaming data to Kafka"""
        if not self.load_data():
            return
        
        self.is_running = True
        logger.info("Starting data stream...")
        
        def stream_loop():
            while self.is_running and self.records_sent < len(self.df):
                # Get next record
                record = self.df.iloc[self.records_sent].to_dict()
                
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
        self.is_running = False
        
        # Subscribe to shopping events
        self.kafka.subscribe('shopping-events', self.process_event)
        logger.info("Stream Processor initialized")
    
    def process_event(self, message):
        """Process incoming event"""
        try:
            event = json.loads(message)
            self.analytics.update(event)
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
            fetch('/api/analytics')
                .then(response => response.json())
                .then(data => {
                    // Update metrics
                    document.getElementById('total-sales').textContent = 
                        '$' + data.overall.total_sales.toLocaleString();
                    document.getElementById('total-transactions').textContent = 
                        data.overall.total_transactions.toLocaleString();
                    document.getElementById('avg-sale').textContent = 
                        '$' + data.overall.average_sale.toFixed(2);
                    document.getElementById('avg-rating').textContent = 
                        data.overall.average_rating.toFixed(2);
                    
                    // Update timestamp
                    document.getElementById('update-time').textContent = 
                        'Last Update: ' + new Date().toLocaleTimeString();
                    
                    // Update Category Chart
                    categoryChart.data.labels = Object.keys(data.category_sales);
                    categoryChart.data.datasets[0].data = Object.values(data.category_sales);
                    categoryChart.update();
                    
                    // Update Payment Chart
                    paymentChart.data.labels = Object.keys(data.payment_methods);
                    paymentChart.data.datasets[0].data = Object.values(data.payment_methods);
                    paymentChart.update();
                    
                    // Update Season Chart
                    seasonChart.data.labels = Object.keys(data.season_sales);
                    seasonChart.data.datasets[0].data = Object.values(data.season_sales);
                    seasonChart.update();
                    
                    // Update Time Series Chart
                    if (data.time_series && data.time_series.length > 0) {
                        timeSeriesChart.data.labels = data.time_series.map(d => d.time);
                        timeSeriesChart.data.datasets[0].data = data.time_series.map(d => d.sales);
                        timeSeriesChart.update();
                    }
                    
                    // Update Gender Chart
                    genderChart.data.labels = Object.keys(data.gender_distribution);
                    genderChart.data.datasets[0].data = Object.values(data.gender_distribution);
                    genderChart.update();
                    
                    // Update Age Chart
                    const ageOrder = ['18-24', '25-34', '35-44', '45-54', '55-64', '65+'];
                    const sortedAges = ageOrder.filter(age => data.age_groups[age]);
                    ageChart.data.labels = sortedAges;
                    ageChart.data.datasets[0].data = sortedAges.map(age => data.age_groups[age] || 0);
                    ageChart.update();
                    
                    // Update Top Products Table
                    const productsBody = document.getElementById('top-products-body');
                    productsBody.innerHTML = '';
                    data.top_products.forEach((item, index) => {
                        const row = `<tr>
                            <td><strong>${index + 1}</strong></td>
                            <td>${item.product}</td>
                            <td>${item.count}</td>
                        </tr>`;
                        productsBody.innerHTML += row;
                    });
                    
                    // Update Top Locations Table
                    const locationsBody = document.getElementById('top-locations-body');
                    locationsBody.innerHTML = '';
                    data.top_locations.forEach((item, index) => {
                        const row = `<tr>
                            <td><strong>${index + 1}</strong></td>
                            <td>${item.location}</td>
                            <td>$${item.sales.toLocaleString()}</td>
                        </tr>`;
                        locationsBody.innerHTML += row;
                    });
                })
                .catch(error => console.error('Error fetching analytics:', error));
        }
        
        // Initialize
        initCharts();
        updateDashboard();
        
        // Auto-refresh every 2 seconds
        setInterval(updateDashboard, 2000);
    </script>
</body>
</html>
"""

class Dashboard:
    """Web dashboard using Flask"""
    
    def __init__(self, analytics):
        self.app = Flask(__name__)
        CORS(self.app)
        self.analytics = analytics
        
        # Routes
        @self.app.route('/')
        def index():
            return render_template_string(DASHBOARD_HTML)
        
        @self.app.route('/api/analytics')
        def get_analytics():
            return jsonify(self.analytics.get_summary())
        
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
        self.dashboard = Dashboard(self.processor.analytics)
        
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
