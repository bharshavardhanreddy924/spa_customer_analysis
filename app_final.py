"""
Real-Time Customer Analytics System with ML Churn Prediction
From Click to Insight: Real-Time Customer Analysis + Machine Learning

FEATURES:
✅ Section 1: Analytics Dashboard (9 visualizations)
✅ Section 2: ML Churn Prediction (Logistic Regression, retrains every 500 records)
✅ All metrics updating in real-time
✅ Professional UI with animations

Authors: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur
"""

import csv
import json
import time
import threading
import logging
from datetime import datetime
from collections import defaultdict, deque
from queue import Queue

from flask import Flask, render_template_string, jsonify
from flask_cors import CORS

from churn_predictor import ChurnPredictor

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)


class Config:
    CSV_FILE = 'shopping_trends.csv'
    STREAM_DELAY = 0.05  # FAST: 50ms = 20 records/second
    BATCH_SIZE = 10
    WINDOW_SIZE = 100
    PORT = 5000


class KafkaSimulator:
    def __init__(self):
        self.queue = Queue(maxsize=10000)
        logger.info("Kafka Simulator initialized")
    
    def send(self, message):
        try:
            self.queue.put_nowait(message)
        except:
            pass
    
    def consume(self, timeout=1):
        try:
            return self.queue.get(timeout=timeout)
        except:
            return None


class ShoppingDataProducer:
    def __init__(self):
        self.data = None
        self.config = Config()
        
    def load_data(self):
        self.data = []
        try:
            with open(self.config.CSV_FILE, 'r', encoding='utf-8') as f:
                reader = csv.DictReader(f)
                for row in reader:
                    self.data.append(row)
            logger.info(f"✅ Loaded {len(self.data)} records from {self.config.CSV_FILE}")
            return True
        except Exception as e:
            logger.error(f"Error loading data: {e}")
            return False
    
    def stream(self, kafka, processor):
        logger.info("Starting data stream...")
        for idx, record in enumerate(self.data):
            event = dict(record)
            event['timestamp'] = datetime.now().isoformat()
            event['event_id'] = idx
            
            kafka.send(event)
            processor.process_event(event)
            
            if (idx + 1) % 10 == 0:
                logger.info(f"Streamed {idx + 1} records")
            
            time.sleep(self.config.STREAM_DELAY)


class AnalyticsEngine:
    def __init__(self):
        self.total_sales = 0
        self.total_transactions = 0
        self.category_sales = defaultdict(float)
        self.payment_method_counts = defaultdict(int)
        self.location_sales = defaultdict(float)
        self.season_sales = defaultdict(float)
        self.gender_distribution = defaultdict(int)
        self.total_rating = 0
        self.rating_count = 0
        self.age_groups = defaultdict(int)
        self.product_counts = defaultdict(int)
        self.discount_sales = 0
        self.non_discount_sales = 0
        self.recent_sales = deque(maxlen=Config.WINDOW_SIZE)
        self.recent_ratings = deque(maxlen=Config.WINDOW_SIZE)
        self.sales_over_time = []
        self.last_update_time = datetime.now()
        logger.info("Analytics Engine initialized")
    
    def update(self, event):
        try:
            purchase_amount = float(event.get('Purchase Amount (USD)', 0))
            self.total_sales += purchase_amount
            self.total_transactions += 1
            
            category = event.get('Category', 'Unknown')
            self.category_sales[category] += purchase_amount
            
            payment = event.get('Payment Method', 'Unknown')
            self.payment_method_counts[payment] += 1
            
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
            
            discount = event.get('Discount Applied', 'No')
            if discount == 'Yes':
                self.discount_sales += purchase_amount
            else:
                self.non_discount_sales += purchase_amount
            
            self.recent_sales.append(purchase_amount)
            
            current_time = datetime.now()
            if (current_time - self.last_update_time).seconds >= 2:
                self.sales_over_time.append({
                    'time': current_time.strftime('%H:%M:%S'),
                    'sales': self.total_sales
                })
                self.last_update_time = current_time
                if len(self.sales_over_time) > 50:
                    self.sales_over_time.pop(0)
        except Exception as e:
            pass
    
    def _get_age_group(self, age):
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
        avg_rating = self.total_rating / self.rating_count if self.rating_count > 0 else 0
        avg_sale = self.total_sales / self.total_transactions if self.total_transactions > 0 else 0
        
        top_products = sorted(self.product_counts.items(), key=lambda x: x[1], reverse=True)[:5]
        top_locations = sorted(self.location_sales.items(), key=lambda x: x[1], reverse=True)[:5]
        
        return {
            'overall': {
                'total_sales': round(self.total_sales, 2),
                'total_transactions': self.total_transactions,
                'average_sale': round(avg_sale, 2),
                'average_rating': round(avg_rating, 2),
            },
            'category_sales': dict(self.category_sales),
            'payment_methods': dict(self.payment_method_counts),
            'season_sales': dict(self.season_sales),
            'gender_distribution': dict(self.gender_distribution),
            'age_groups': dict(self.age_groups),
            'top_products': [{'product': p, 'count': c} for p, c in top_products],
            'top_locations': [{'location': l, 'sales': round(s, 2)} for l, s in top_locations],
            'time_series': self.sales_over_time
        }


class StreamProcessor:
    def __init__(self, analytics, churn_predictor):
        self.analytics = analytics
        self.churn_predictor = churn_predictor
        logger.info("Stream Processor initialized")
    
    def process_event(self, event):
        self.analytics.update(event)
        self.churn_predictor.update(event)


HTML = """
<!DOCTYPE html>
<html>
<head>
    <title>Real-Time Analytics + ML Dashboard</title>
    <script src="https://cdn.jsdelivr.net/npm/chart.js@3.9.1/dist/chart.min.js"></script>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body { font-family: 'Segoe UI', sans-serif; background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); padding: 20px; }
        .header { text-align: center; color: white; margin-bottom: 30px; }
        .header h1 { font-size: 2.5em; margin-bottom: 10px; }
        .header p { font-size: 1.1em; opacity: 0.9; }
        .container { max-width: 1400px; margin: 0 auto; }
        .section-title { font-size: 1.8em; color: white; margin: 30px 0 20px 0; padding-bottom: 10px; border-bottom: 3px solid white; }
        .metrics-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 15px; margin-bottom: 25px; }
        .metric-card { background: white; padding: 20px; border-radius: 10px; box-shadow: 0 4px 6px rgba(0,0,0,0.1); }
        .metric-card h3 { color: #667eea; font-size: 0.9em; margin-bottom: 8px; }
        .metric-card .value { font-size: 2em; font-weight: bold; color: #1f2937; }
        .metric-card .label { font-size: 0.85em; color: #6b7280; margin-top: 5px; }
        .charts-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(400px, 1fr)); gap: 20px; margin-bottom: 25px; }
        .chart-card { background: white; padding: 20px; border-radius: 10px; box-shadow: 0 4px 6px rgba(0,0,0,0.1); }
        .chart-card h3 { color: #667eea; margin-bottom: 15px; font-size: 1.1em; }
        .chart-container { position: relative; height: 300px; }
        .table-card { background: white; padding: 20px; border-radius: 10px; box-shadow: 0 4px 6px rgba(0,0,0,0.1); margin-bottom: 25px; }
        .table-card h3 { color: #667eea; margin-bottom: 15px; font-size: 1.1em; }
        table { width: 100%; border-collapse: collapse; }
        th { background: #f3f4f6; padding: 12px; text-align: left; font-weight: 600; color: #374151; }
        td { padding: 12px; border-bottom: 1px solid #e5e7eb; }
        tr:hover { background: #f9fafb; }
        .ml-section { background: white; padding: 30px; border-radius: 10px; box-shadow: 0 4px 6px rgba(0,0,0,0.1); margin-bottom: 30px; }
        .ml-status-row { display: grid; grid-template-columns: 1fr 1fr; gap: 20px; margin-bottom: 25px; }
        .ml-status-card { background: linear-gradient(135deg, #667eea 0%, #764ba2 100%); color: white; padding: 20px; border-radius: 10px; }
        .status-text { font-size: 1.3em; font-weight: 600; margin-top: 10px; }
        .ml-metrics-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 15px; margin-bottom: 25px; }
        .ml-metric-card { background: #f8f9ff; border: 2px solid #e0e7ff; padding: 15px; border-radius: 10px; }
        .ml-metric-label { font-size: 0.85em; color: #6b7280; }
        .ml-metric-value { font-size: 1.8em; font-weight: 700; color: #667eea; margin-top: 8px; }
        .progress-container { margin-bottom: 15px; }
        .progress-bar { height: 8px; background: #e0e7ff; border-radius: 10px; overflow: hidden; }
        .progress-fill { height: 100%; background: linear-gradient(90deg, #4ade80 0%, #22c55e 100%); width: 0%; transition: width 0.3s; }
        .progress-text { font-size: 0.9em; color: #667eea; margin-top: 5px; font-weight: 600; }
        .high-risk-table { margin-top: 15px; }
        .risk-high { background: #fecaca; padding: 3px 8px; border-radius: 4px; font-weight: 600; font-size: 0.85em; }
        .footer { text-align: center; color: white; margin-top: 40px; opacity: 0.8; }
    </style>
</head>
<body>
    <div class="header">
        <h1>📊 Real-Time Customer Analytics</h1>
        <p>With ML Churn Prediction | From Click to Insight</p>
    </div>
    
    <div class="container">
        <!-- SECTION 1: ANALYTICS DASHBOARD -->
        <div class="section-title">📈 ANALYTICS DASHBOARD</div>
        
        <div class="metrics-grid">
            <div class="metric-card">
                <h3>💰 Total Sales</h3>
                <div class="value" id="total-sales">$0</div>
                <div class="label">USD</div>
            </div>
            <div class="metric-card">
                <h3>🛒 Transactions</h3>
                <div class="value" id="total-transactions">0</div>
                <div class="label">Count</div>
            </div>
            <div class="metric-card">
                <h3>📊 Avg Sale</h3>
                <div class="value" id="avg-sale">$0</div>
                <div class="label">Per Transaction</div>
            </div>
            <div class="metric-card">
                <h3>⭐ Avg Rating</h3>
                <div class="value" id="avg-rating">0</div>
                <div class="label">Out of 5.0</div>
            </div>
        </div>
        
        <div class="charts-grid">
            <div class="chart-card">
                <h3>📊 Sales by Category</h3>
                <div class="chart-container"><canvas id="categoryChart"></canvas></div>
            </div>
            <div class="chart-card">
                <h3>💳 Payment Methods</h3>
                <div class="chart-container"><canvas id="paymentChart"></canvas></div>
            </div>
            <div class="chart-card">
                <h3>🌍 Sales by Season</h3>
                <div class="chart-container"><canvas id="seasonChart"></canvas></div>
            </div>
            <div class="chart-card">
                <h3>📈 Sales Over Time</h3>
                <div class="chart-container"><canvas id="timeSeriesChart"></canvas></div>
            </div>
            <div class="chart-card">
                <h3>👥 Gender Distribution</h3>
                <div class="chart-container"><canvas id="genderChart"></canvas></div>
            </div>
            <div class="chart-card">
                <h3>🎂 Age Demographics</h3>
                <div class="chart-container"><canvas id="ageChart"></canvas></div>
            </div>
        </div>
        
        <div class="table-card">
            <h3>🏆 Top 5 Products</h3>
            <table>
                <thead><tr><th>Rank</th><th>Product</th><th>Sales Count</th></tr></thead>
                <tbody id="top-products-body"></tbody>
            </table>
        </div>
        
        <div class="table-card">
            <h3>📍 Top 5 Locations by Revenue</h3>
            <table>
                <thead><tr><th>Rank</th><th>Location</th><th>Total Sales</th></tr></thead>
                <tbody id="top-locations-body"></tbody>
            </table>
        </div>
        
        <!-- SECTION 2: ML CHURN PREDICTION -->
        <div class="section-title">🤖 ML CHURN PREDICTION</div>
        
        <div class="ml-section">
            <div class="ml-status-row">
                <div class="ml-status-card">
                    <div style="font-weight: 600; margin-bottom: 5px;">Model Status</div>
                    <div class="status-text" id="ml-status-text">Initializing...</div>
                </div>
                <div class="ml-status-card">
                    <div style="font-weight: 600; margin-bottom: 5px;">Training Progress</div>
                    <div class="progress-container">
                        <div class="progress-bar"><div class="progress-fill" id="ml-progress-bar" style="width: 0%"></div></div>
                        <div class="progress-text" id="ml-progress-text">0%</div>
                    </div>
                </div>
            </div>
            
            <div class="ml-metrics-grid">
                <div class="ml-metric-card">
                    <div class="ml-metric-label">📊 Model Accuracy</div>
                    <div class="ml-metric-value" id="ml-accuracy">0%</div>
                </div>
                <div class="ml-metric-card">
                    <div class="ml-metric-label">📈 Data Points</div>
                    <div class="ml-metric-value" id="ml-datapoints">0</div>
                </div>
                <div class="ml-metric-card">
                    <div class="ml-metric-label">👥 Customers</div>
                    <div class="ml-metric-value" id="ml-customers">0</div>
                </div>
                <div class="ml-metric-card">
                    <div class="ml-metric-label">🔴 High Risk</div>
                    <div class="ml-metric-value" id="ml-highrisk">0</div>
                </div>
            </div>
            
            <div class="chart-card">
                <h3>Risk Distribution</h3>
                <div class="chart-container"><canvas id="riskDistributionChart"></canvas></div>
            </div>
            
            <div class="table-card high-risk-table">
                <h3>🔴 Top High-Risk Customers</h3>
                <table>
                    <thead><tr><th>Customer ID</th><th>Churn Risk %</th><th>Risk Level</th></tr></thead>
                    <tbody id="high-risk-body"></tbody>
                </table>
            </div>
        </div>
        
        <div class="footer">
            <p><strong>Team:</strong> Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur</p>
            <p>RV College of Engineering | Real-Time Analytics + ML Project</p>
        </div>
    </div>
    
    <script>
        let charts = {};
        const colors = ['#667eea', '#764ba2', '#f093fb', '#4facfe', '#43e97b', '#fa709a'];
        
        function initCharts() {
            charts.category = new Chart(document.getElementById('categoryChart'), {
                type: 'bar', data: { labels: [], datasets: [{ label: 'Sales ($)', data: [], backgroundColor: colors[0], borderRadius: 5 }] },
                options: { responsive: true, maintainAspectRatio: false, plugins: { legend: { display: false } } }
            });
            
            charts.payment = new Chart(document.getElementById('paymentChart'), {
                type: 'doughnut', data: { labels: [], datasets: [{ data: [], backgroundColor: colors }] },
                options: { responsive: true, maintainAspectRatio: false }
            });
            
            charts.season = new Chart(document.getElementById('seasonChart'), {
                type: 'polarArea', data: { labels: [], datasets: [{ data: [], backgroundColor: colors }] },
                options: { responsive: true, maintainAspectRatio: false }
            });
            
            charts.timeSeries = new Chart(document.getElementById('timeSeriesChart'), {
                type: 'line', data: { labels: [], datasets: [{ label: 'Sales', data: [], borderColor: colors[0], backgroundColor: colors[0] + '20', tension: 0.3 }] },
                options: { responsive: true, maintainAspectRatio: false, plugins: { legend: { display: false } } }
            });
            
            charts.gender = new Chart(document.getElementById('genderChart'), {
                type: 'pie', data: { labels: [], datasets: [{ data: [], backgroundColor: colors }] },
                options: { responsive: true, maintainAspectRatio: false }
            });
            
            charts.age = new Chart(document.getElementById('ageChart'), {
                type: 'bar', data: { labels: [], datasets: [{ label: 'Count', data: [], backgroundColor: colors[1], borderRadius: 5 }] },
                options: { responsive: true, maintainAspectRatio: false, plugins: { legend: { display: false } } }
            });
            
            charts.risk = new Chart(document.getElementById('riskDistributionChart'), {
                type: 'doughnut', data: { labels: ['🟢 Low Risk', '🟡 Medium Risk', '🔴 High Risk'], datasets: [{ data: [0, 0, 0], backgroundColor: ['#22c55e', '#fbbf24', '#f87171'] }] },
                options: { responsive: true, maintainAspectRatio: false }
            });
        }
        
        function updateDashboard() {
            fetch('/api/analytics')
                .then(r => r.json())
                .then(data => {
                    document.getElementById('total-sales').textContent = '$' + data.overall.total_sales.toLocaleString();
                    document.getElementById('total-transactions').textContent = data.overall.total_transactions.toLocaleString();
                    document.getElementById('avg-sale').textContent = '$' + data.overall.average_sale.toFixed(2);
                    document.getElementById('avg-rating').textContent = data.overall.average_rating.toFixed(2);
                    
                    charts.category.data.labels = Object.keys(data.category_sales);
                    charts.category.data.datasets[0].data = Object.values(data.category_sales);
                    charts.category.update();
                    
                    charts.payment.data.labels = Object.keys(data.payment_methods);
                    charts.payment.data.datasets[0].data = Object.values(data.payment_methods);
                    charts.payment.update();
                    
                    charts.season.data.labels = Object.keys(data.season_sales);
                    charts.season.data.datasets[0].data = Object.values(data.season_sales);
                    charts.season.update();
                    
                    if (data.time_series.length > 0) {
                        charts.timeSeries.data.labels = data.time_series.map(d => d.time);
                        charts.timeSeries.data.datasets[0].data = data.time_series.map(d => d.sales);
                        charts.timeSeries.update();
                    }
                    
                    charts.gender.data.labels = Object.keys(data.gender_distribution);
                    charts.gender.data.datasets[0].data = Object.values(data.gender_distribution);
                    charts.gender.update();
                    
                    const ageOrder = ['18-24', '25-34', '35-44', '45-54', '55-64', '65+'];
                    const sortedAges = ageOrder.filter(a => data.age_groups[a]);
                    charts.age.data.labels = sortedAges;
                    charts.age.data.datasets[0].data = sortedAges.map(a => data.age_groups[a] || 0);
                    charts.age.update();
                    
                    let tbody = document.getElementById('top-products-body');
                    tbody.innerHTML = '';
                    data.top_products.forEach((p, i) => {
                        tbody.innerHTML += `<tr><td><strong>${i+1}</strong></td><td>${p.product}</td><td>${p.count}</td></tr>`;
                    });
                    
                    tbody = document.getElementById('top-locations-body');
                    tbody.innerHTML = '';
                    data.top_locations.forEach((l, i) => {
                        tbody.innerHTML += `<tr><td><strong>${i+1}</strong></td><td>${l.location}</td><td>$${l.sales.toLocaleString()}</td></tr>`;
                    });
                })
                .catch(e => console.error('Analytics error:', e));
            
            fetch('/api/churn')
                .then(r => r.json())
                .then(data => {
                    document.getElementById('ml-status-text').textContent = (data.status === 'Training' ? '🔄 Training' : '✅ Active');
                    
                    // Show progress bar animating to 500 records
                    const progress = data.training_progress || 0;
                    const nextTraining = data.records_to_next_training || 500;
                    document.getElementById('ml-progress-bar').style.width = progress + '%';
                    document.getElementById('ml-progress-text').textContent = Math.round(progress) + '% | ' + nextTraining + ' records to retrain';
                    
                    document.getElementById('ml-accuracy').textContent = (data.model_accuracy || 0).toFixed(1) + '%';
                    document.getElementById('ml-datapoints').textContent = (data.data_points_processed || 0).toLocaleString();
                    document.getElementById('ml-customers').textContent = (data.total_customers_analyzed || 0).toLocaleString();
                    document.getElementById('ml-highrisk').textContent = (data.churn_analysis?.total_high_risk || 0).toLocaleString();
                    
                    const dist = data.churn_analysis?.churn_distribution || {};
                    charts.risk.data.datasets[0].data = [dist.Low || 0, dist.Medium || 0, dist.High || 0];
                    charts.risk.update();
                    
                    const highRisk = data.churn_analysis?.high_risk_customers || [];
                    let tbody = document.getElementById('high-risk-body');
                    tbody.innerHTML = '';
                    highRisk.slice(0, 10).forEach(c => {
                        const risk_pct = (c.probability * 100).toFixed(1);
                        tbody.innerHTML += `<tr><td>${c.customer_id.substring(0, 12)}...</td><td>${risk_pct}%</td><td><span class="risk-high">${c.risk_level}</span></td></tr>`;
                    });
                })
                .catch(e => console.error('Churn error:', e));
        }
        
        initCharts();
        updateDashboard();
        setInterval(updateDashboard, 2000);
    </script>
</body>
</html>
"""


def main():
    logger.info("=" * 70)
    logger.info("Real-Time Customer Analytics System")
    logger.info("From Click to Insight + ML Churn Prediction")
    logger.info("=" * 70)
    
    # Initialize components
    analytics = AnalyticsEngine()
    churn_predictor = ChurnPredictor(retrain_interval=500)
    processor = StreamProcessor(analytics, churn_predictor)
    
    # Load data
    producer = ShoppingDataProducer()
    if not producer.load_data():
        logger.error("Failed to load data")
        return
    
    # Pre-train ML model on full dataset
    churn_predictor.pretrain_on_full_data(producer.data)
    
    # Start streaming in background thread
    def stream_thread():
        producer.stream(KafkaSimulator(), processor)
    
    threading.Thread(target=stream_thread, daemon=True).start()
    
    # Start Flask
    app = Flask(__name__)
    CORS(app)
    
    @app.route('/')
    def index():
        return render_template_string(HTML)
    
    @app.route('/api/analytics')
    def api_analytics():
        return jsonify(analytics.get_summary())
    
    @app.route('/api/churn')
    def api_churn():
        return jsonify(churn_predictor.get_summary())
    
    logger.info("\n" + "=" * 70)
    logger.info("🌐 Dashboard: http://localhost:5000")
    logger.info("=" * 70 + "\n")
    
    app.run(host='0.0.0.0', port=Config.PORT, debug=False, threaded=True)


if __name__ == '__main__':
    main()
