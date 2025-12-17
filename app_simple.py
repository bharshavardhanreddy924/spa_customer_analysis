"""
Real-Time Customer Analytics System - SIMPLE WORKING VERSION
Uses meta refresh to update data instead of JavaScript AJAX
"""
import pandas as pd
import threading
import time
import logging
from datetime import datetime
from collections import defaultdict, deque
from queue import Queue

from flask import Flask, jsonify
from flask_cors import CORS

from churn_predictor import ChurnPredictor

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class Config:
    CSV_FILE = 'shopping_trends.csv'
    STREAM_DELAY = 0.1
    PORT = 5000

class KafkaSimulator:
    def __init__(self):
        self.queue = Queue()
        self.handlers = []
        logger.info("Kafka Simulator initialized")
    
    def produce(self, topic, event):
        self.queue.put(event)
        for handler in self.handlers:
            try:
                handler(event)
            except Exception as e:
                logger.error(f"Handler error: {e}")
    
    def add_handler(self, handler):
        self.handlers.append(handler)

class ShoppingDataProducer:
    def __init__(self, csv_file, kafka):
        self.kafka = kafka
        self.df = pd.read_csv(csv_file)
        self.running = False
        logger.info(f"✅ Loaded {len(self.df)} records from {csv_file}")
    
    def start_streaming(self):
        self.running = True
        def stream():
            for idx, row in self.df.iterrows():
                if not self.running:
                    break
                event = {
                    'customer_id': row['Customer ID'],
                    'age': row['Age'],
                    'gender': row['Gender'],
                    'item': row['Item Purchased'],
                    'category': row['Category'],
                    'amount': row['Purchase Amount (USD)'],
                    'location': row['Location'],
                    'season': row['Season'],
                    'rating': row['Review Rating'],
                    'payment_method': row['Payment Method'],
                    'discount': row['Discount Applied'] == 'Yes',
                    'timestamp': datetime.now().isoformat()
                }
                self.kafka.produce('shopping-events', event)
                if (idx + 1) % 50 == 0:
                    logger.info(f"Streamed {idx + 1} records")
                time.sleep(Config.STREAM_DELAY)
        
        thread = threading.Thread(target=stream, daemon=True)
        thread.start()

class Analytics:
    def __init__(self):
        self.total_sales = 0
        self.total_transactions = 0
        self.total_rating = 0
        self.rating_count = 0
        self.category_sales = defaultdict(float)
        self.payment_method_counts = defaultdict(int)
        self.season_sales = defaultdict(float)
        self.gender_distribution = defaultdict(int)
        self.age_groups = defaultdict(int)
        self.product_counts = defaultdict(int)
        self.location_sales = defaultdict(float)
        self.lock = threading.Lock()
        logger.info("Analytics Engine initialized")
    
    def update(self, event):
        with self.lock:
            amount = float(event.get('amount', 0))
            self.total_sales += amount
            self.total_transactions += 1
            
            rating = float(event.get('rating', 0))
            if rating > 0:
                self.total_rating += rating
                self.rating_count += 1
            
            self.category_sales[event.get('category', 'Unknown')] += amount
            self.payment_method_counts[event.get('payment_method', 'Unknown')] += 1
            self.season_sales[event.get('season', 'Unknown')] += amount
            self.gender_distribution[event.get('gender', 'Unknown')] += 1
            self.product_counts[event.get('item', 'Unknown')] += 1
            self.location_sales[event.get('location', 'Unknown')] += amount
            
            age = int(event.get('age', 0))
            if age < 25: self.age_groups['18-24'] += 1
            elif age < 35: self.age_groups['25-34'] += 1
            elif age < 45: self.age_groups['35-44'] += 1
            elif age < 55: self.age_groups['45-54'] += 1
            elif age < 65: self.age_groups['55-64'] += 1
            else: self.age_groups['65+'] += 1
            
            if self.total_transactions % 100 == 0:
                logger.info(f"📊 Analytics: {self.total_transactions} transactions, ${self.total_sales:,.2f}")
    
    def get_summary(self):
        with self.lock:
            avg_rating = self.total_rating / self.rating_count if self.rating_count > 0 else 0
            avg_sale = self.total_sales / self.total_transactions if self.total_transactions > 0 else 0
            top_products = sorted(self.product_counts.items(), key=lambda x: x[1], reverse=True)[:5]
            top_locations = sorted(self.location_sales.items(), key=lambda x: x[1], reverse=True)[:5]
            
            return {
                'total_sales': round(self.total_sales, 2),
                'total_transactions': self.total_transactions,
                'average_sale': round(avg_sale, 2),
                'average_rating': round(avg_rating, 2),
                'category_sales': dict(self.category_sales),
                'payment_methods': dict(self.payment_method_counts),
                'season_sales': dict(self.season_sales),
                'gender_distribution': dict(self.gender_distribution),
                'age_groups': dict(self.age_groups),
                'top_products': [{'product': p, 'count': c} for p, c in top_products],
                'top_locations': [{'location': l, 'sales': round(s, 2)} for l, s in top_locations]
            }

class StreamProcessor:
    def __init__(self, kafka):
        self.kafka = kafka
        self.analytics = Analytics()
        self.churn_predictor = ChurnPredictor()
        kafka.add_handler(self.process_event)
        logger.info("Stream Processor initialized")
    
    def process_event(self, event):
        self.analytics.update(event)
        self.churn_predictor.update(event)

# Flask App
app = Flask(__name__)
CORS(app)

# Global instances
kafka = KafkaSimulator()
producer = ShoppingDataProducer(Config.CSV_FILE, kafka)
processor = StreamProcessor(kafka)

@app.route('/')
def index():
    data = processor.analytics.get_summary()
    churn = processor.churn_predictor.get_summary()
    
    # Build HTML with embedded data
    html = f"""<!DOCTYPE html>
<html>
<head>
    <title>Real-Time Analytics Dashboard</title>
    <meta http-equiv="refresh" content="2">
    <script src="https://cdn.jsdelivr.net/npm/chart.js@3.9.1/dist/chart.min.js"></script>
    <style>
        * {{ margin: 0; padding: 0; box-sizing: border-box; }}
        body {{ font-family: 'Segoe UI', sans-serif; background: linear-gradient(135deg, #1a1a2e 0%, #16213e 100%); color: white; min-height: 100vh; padding: 20px; }}
        .header {{ text-align: center; padding: 20px; margin-bottom: 20px; }}
        .header h1 {{ font-size: 2.5em; background: linear-gradient(90deg, #667eea, #764ba2); -webkit-background-clip: text; -webkit-text-fill-color: transparent; }}
        .status {{ display: inline-block; padding: 5px 15px; background: #22c55e; border-radius: 20px; font-size: 0.8em; margin-top: 10px; }}
        .grid {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 20px; margin-bottom: 20px; }}
        .card {{ background: rgba(255,255,255,0.1); border-radius: 15px; padding: 25px; text-align: center; }}
        .card h3 {{ color: #a0a0a0; font-size: 0.9em; margin-bottom: 10px; }}
        .card .value {{ font-size: 2.5em; font-weight: bold; color: #667eea; }}
        .card .sub {{ color: #888; font-size: 0.8em; }}
        .charts {{ display: grid; grid-template-columns: repeat(3, 1fr); gap: 20px; margin-bottom: 20px; }}
        .chart-card {{ background: rgba(255,255,255,0.1); border-radius: 15px; padding: 20px; }}
        .chart-card h3 {{ margin-bottom: 15px; font-size: 1em; }}
        .tables {{ display: grid; grid-template-columns: repeat(2, 1fr); gap: 20px; margin-bottom: 20px; }}
        .table-card {{ background: rgba(255,255,255,0.1); border-radius: 15px; padding: 20px; }}
        table {{ width: 100%; border-collapse: collapse; }}
        th, td {{ padding: 10px; text-align: left; border-bottom: 1px solid rgba(255,255,255,0.1); }}
        th {{ color: #667eea; }}
        .ml-section {{ background: rgba(102, 126, 234, 0.2); border-radius: 15px; padding: 20px; margin-bottom: 20px; }}
        .ml-grid {{ display: grid; grid-template-columns: repeat(4, 1fr); gap: 15px; }}
        .ml-card {{ background: rgba(0,0,0,0.2); border-radius: 10px; padding: 15px; text-align: center; }}
        .footer {{ text-align: center; padding: 20px; color: #666; }}
    </style>
</head>
<body>
    <div class="header">
        <h1>🛍️ Real-Time Customer Analytics</h1>
        <p>From Click to Insight: Live Shopping Trends Analysis</p>
        <div class="status">🟢 Live Streaming - Updated: {datetime.now().strftime('%H:%M:%S')}</div>
    </div>
    
    <div class="grid">
        <div class="card">
            <h3>💰 Total Sales</h3>
            <div class="value">${data['total_sales']:,.0f}</div>
            <div class="sub">USD</div>
        </div>
        <div class="card">
            <h3>📦 Transactions</h3>
            <div class="value">{data['total_transactions']:,}</div>
            <div class="sub">Total Count</div>
        </div>
        <div class="card">
            <h3>📊 Avg. Sale</h3>
            <div class="value">${data['average_sale']:.2f}</div>
            <div class="sub">Per Transaction</div>
        </div>
        <div class="card">
            <h3>⭐ Avg. Rating</h3>
            <div class="value">{data['average_rating']:.2f}</div>
            <div class="sub">Out of 5</div>
        </div>
    </div>
    
    <div class="charts">
        <div class="chart-card">
            <h3>📊 Sales by Category</h3>
            <canvas id="categoryChart" height="200"></canvas>
        </div>
        <div class="chart-card">
            <h3>💳 Payment Methods</h3>
            <canvas id="paymentChart" height="200"></canvas>
        </div>
        <div class="chart-card">
            <h3>🌍 Sales by Season</h3>
            <canvas id="seasonChart" height="200"></canvas>
        </div>
        <div class="chart-card">
            <h3>👥 Gender Distribution</h3>
            <canvas id="genderChart" height="200"></canvas>
        </div>
        <div class="chart-card">
            <h3>🎂 Age Demographics</h3>
            <canvas id="ageChart" height="200"></canvas>
        </div>
        <div class="chart-card">
            <h3>🤖 Churn Risk Distribution</h3>
            <canvas id="riskChart" height="200"></canvas>
        </div>
    </div>
    
    <div class="tables">
        <div class="table-card">
            <h3>🏆 Top 5 Products</h3>
            <table>
                <tr><th>#</th><th>Product</th><th>Count</th></tr>
                {''.join(f"<tr><td>{i+1}</td><td>{p['product']}</td><td>{p['count']}</td></tr>" for i, p in enumerate(data['top_products']))}
            </table>
        </div>
        <div class="table-card">
            <h3>📍 Top 5 Locations</h3>
            <table>
                <tr><th>#</th><th>Location</th><th>Sales</th></tr>
                {''.join(f"<tr><td>{i+1}</td><td>{l['location']}</td><td>${l['sales']:,.0f}</td></tr>" for i, l in enumerate(data['top_locations']))}
            </table>
        </div>
    </div>
    
    <div class="ml-section">
        <h3 style="margin-bottom: 15px;">🤖 ML Churn Prediction</h3>
        <div class="ml-grid">
            <div class="ml-card">
                <h4>Status</h4>
                <div style="font-size: 1.5em; color: #22c55e;">● {churn.get('status', 'Active')}</div>
            </div>
            <div class="ml-card">
                <h4>Model Accuracy</h4>
                <div style="font-size: 1.5em; color: #667eea;">{churn.get('model_accuracy', 0):.1f}%</div>
            </div>
            <div class="ml-card">
                <h4>Data Points</h4>
                <div style="font-size: 1.5em;">{churn.get('data_points_processed', 0):,}</div>
            </div>
            <div class="ml-card">
                <h4>Training Count</h4>
                <div style="font-size: 1.5em;">{churn.get('training_count', 0)}</div>
            </div>
        </div>
    </div>
    
    <div class="footer">
        <p>Team: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur</p>
        <p>RV College of Engineering | Real-Time Streaming Analytics</p>
    </div>
    
    <script>
        const colors = ['#667eea', '#764ba2', '#22c55e', '#fbbf24', '#f87171', '#38bdf8'];
        
        // Category Chart
        new Chart(document.getElementById('categoryChart'), {{
            type: 'bar',
            data: {{
                labels: {list(data['category_sales'].keys())},
                datasets: [{{ data: {list(data['category_sales'].values())}, backgroundColor: colors }}]
            }},
            options: {{ plugins: {{ legend: {{ display: false }} }}, scales: {{ y: {{ beginAtZero: true }} }} }}
        }});
        
        // Payment Chart
        new Chart(document.getElementById('paymentChart'), {{
            type: 'doughnut',
            data: {{
                labels: {list(data['payment_methods'].keys())},
                datasets: [{{ data: {list(data['payment_methods'].values())}, backgroundColor: colors }}]
            }}
        }});
        
        // Season Chart
        new Chart(document.getElementById('seasonChart'), {{
            type: 'polarArea',
            data: {{
                labels: {list(data['season_sales'].keys())},
                datasets: [{{ data: {list(data['season_sales'].values())}, backgroundColor: colors }}]
            }}
        }});
        
        // Gender Chart
        new Chart(document.getElementById('genderChart'), {{
            type: 'pie',
            data: {{
                labels: {list(data['gender_distribution'].keys())},
                datasets: [{{ data: {list(data['gender_distribution'].values())}, backgroundColor: colors }}]
            }}
        }});
        
        // Age Chart
        new Chart(document.getElementById('ageChart'), {{
            type: 'bar',
            data: {{
                labels: {list(data['age_groups'].keys())},
                datasets: [{{ data: {list(data['age_groups'].values())}, backgroundColor: '#764ba2' }}]
            }},
            options: {{ plugins: {{ legend: {{ display: false }} }} }}
        }});
        
        // Risk Chart
        const churnDist = {churn.get('churn_analysis', {}).get('churn_distribution', {'Low': 0, 'Medium': 0, 'High': 0})};
        new Chart(document.getElementById('riskChart'), {{
            type: 'doughnut',
            data: {{
                labels: ['Low Risk', 'Medium Risk', 'High Risk'],
                datasets: [{{ data: [churnDist.Low || 0, churnDist.Medium || 0, churnDist.High || 0], backgroundColor: ['#22c55e', '#fbbf24', '#f87171'] }}]
            }}
        }});
    </script>
</body>
</html>"""
    return html

@app.route('/api/analytics')
def get_analytics():
    return jsonify(processor.analytics.get_summary())

@app.route('/api/churn')
def get_churn():
    return jsonify(processor.churn_predictor.get_summary())

if __name__ == '__main__':
    logger.info("=" * 60)
    logger.info("Real-Time Customer Analytics - SIMPLE VERSION")
    logger.info("=" * 60)
    
    # Start streaming
    producer.start_streaming()
    
    logger.info(f"\n🌐 Dashboard: http://localhost:{Config.PORT}")
    logger.info("=" * 60)
    
    app.run(host='0.0.0.0', port=Config.PORT, debug=False, threaded=True)
