"""
Real-Time Customer Analytics Dashboard with ML Churn Prediction
Features:
- Real-time streaming data visualization
- Complete analytics plots (Category, Payment, Season, Gender, Age, Churn)
- ML model training progress animation (0-500 records)
- Proper Low/Medium/High risk distribution
- CrewAI + Groq Retention Strategy Agent

Authors: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur
"""

from flask import Flask, jsonify, Response
from flask_cors import CORS
import threading
import time
import csv
import json
import logging
import os
from datetime import datetime
from collections import defaultdict

# Import our ML components
from ml_churn_model import MLChurnPredictor
from retention_agent import get_retention_engine, CREWAI_AVAILABLE

# Configure logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

app = Flask(__name__)
CORS(app)


# ============== Global State ==============
class GlobalState:
    def __init__(self):
        self.analytics = {
            'total_transactions': 0,
            'total_sales': 0.0,
            'categories': defaultdict(int),
            'category_sales': defaultdict(float),
            'payment_methods': defaultdict(int),
            'seasons': defaultdict(float),
            'genders': defaultdict(int),
            'age_groups': defaultdict(int),
            'subscription_status': {'Yes': 0, 'No': 0},
            'locations': defaultdict(float),
            'products': defaultdict(int),
            'ratings': [],
            'last_update': None,
            'streaming_active': False
        }
        self.lock = threading.Lock()
        
        # ML Churn Predictor
        self.churn_predictor = MLChurnPredictor(retrain_interval=500)
        
        # Retention Agent
        groq_key = os.environ.get('GROQ_API_KEY')
        self.retention_engine = get_retention_engine(groq_key)
        
        self.streaming_started = False

state = GlobalState()


# ============== Kafka Simulator ==============
class KafkaSimulator:
    def __init__(self):
        self.handlers = []
    
    def register_handler(self, handler):
        self.handlers.append(handler)
    
    def send(self, topic, event):
        for handler in self.handlers:
            try:
                handler(event)
            except Exception as e:
                logger.error(f"Handler error: {e}")

kafka = KafkaSimulator()


# ============== Helper Functions ==============
def get_age_group(age):
    """Convert age to age group"""
    if age < 25:
        return '18-24'
    elif age < 35:
        return '25-34'
    elif age < 45:
        return '35-44'
    elif age < 55:
        return '45-54'
    else:
        return '55+'


# ============== Event Handlers ==============
def analytics_handler(event):
    """Update analytics counters"""
    with state.lock:
        state.analytics['total_transactions'] += 1
        amount = float(event.get('amount', 0))
        state.analytics['total_sales'] += amount
        
        category = event.get('category', 'Unknown')
        state.analytics['categories'][category] += 1
        state.analytics['category_sales'][category] += amount
        
        state.analytics['payment_methods'][event.get('payment_method', 'Unknown')] += 1
        state.analytics['seasons'][event.get('season', 'Unknown')] += amount
        state.analytics['genders'][event.get('gender', 'Unknown')] += 1
        state.analytics['age_groups'][get_age_group(event.get('age', 30))] += 1
        state.analytics['subscription_status'][event.get('subscription', 'No')] += 1
        state.analytics['locations'][event.get('location', 'Unknown')] += amount
        state.analytics['products'][event.get('item', 'Unknown')] += 1
        state.analytics['ratings'].append(float(event.get('rating', 0)))
        state.analytics['last_update'] = datetime.now().isoformat()


def churn_handler(event):
    """Update ML churn predictor"""
    state.churn_predictor.update(event)


# Register handlers
kafka.register_handler(analytics_handler)
kafka.register_handler(churn_handler)


# ============== Data Streaming ==============
def stream_data():
    """Stream data from CSV file"""
    csv_path = os.path.join(os.path.dirname(__file__), 'shopping_trends.csv')
    
    if not os.path.exists(csv_path):
        logger.error(f"CSV file not found: {csv_path}")
        return
    
    state.analytics['streaming_active'] = True
    logger.info("Starting data stream from shopping_trends.csv")
    
    try:
        with open(csv_path, 'r', encoding='utf-8') as f:
            reader = csv.DictReader(f)
            
            for i, row in enumerate(reader):
                event = {
                    'customer_id': row.get('Customer ID', f'C{i}'),
                    'age': int(row.get('Age', 0)),
                    'gender': row.get('Gender', 'Unknown'),
                    'category': row.get('Category', 'Unknown'),
                    'item': row.get('Item Purchased', 'Unknown'),
                    'amount': float(row.get('Purchase Amount (USD)', 0)),
                    'rating': float(row.get('Review Rating', 0)),
                    'subscription': row.get('Subscription Status', 'No'),
                    'payment_method': row.get('Payment Method', 'Unknown'),
                    'season': row.get('Season', 'Unknown'),
                    'location': row.get('Location', 'Unknown'),
                    'discount': row.get('Discount Applied', 'No') == 'Yes',
                    'promo_code': row.get('Promo Code Used', 'No') == 'Yes',
                    'timestamp': datetime.now().isoformat()
                }
                
                kafka.send('shopping-events', event)
                
                # Log progress
                if (i + 1) % 100 == 0:
                    summary = state.churn_predictor.get_summary()
                    logger.info(
                        f"Streamed {i+1} records | "
                        f"Sales: ${state.analytics['total_sales']:,.2f} | "
                        f"Model: {'Trained' if summary['is_trained'] else 'Collecting'} | "
                        f"Accuracy: {summary['model_accuracy']:.1f}%"
                    )
                
                time.sleep(0.02)
                
    except Exception as e:
        logger.error(f"Streaming error: {e}")
    finally:
        state.analytics['streaming_active'] = False
        logger.info("Data streaming complete")


def start_streaming():
    """Start the data streaming thread"""
    if not state.streaming_started:
        state.streaming_started = True
        thread = threading.Thread(target=stream_data, daemon=True)
        thread.start()
        logger.info("Streaming thread started")


# ============== Dashboard HTML ==============
def get_dashboard_html():
    """Generate the complete dashboard HTML with embedded data"""
    analytics = state.analytics
    churn_summary = state.churn_predictor.get_summary()
    retention_summary = state.retention_engine.get_summary()
    
    # Get retention strategies for high-risk customers
    high_risk = churn_summary.get('high_risk_customers', [])
    strategies = []
    for customer in high_risk[:3]:
        strategy = state.retention_engine.get_strategy_for_customer(
            customer['customer_id'],
            customer
        )
        strategies.append(strategy)
    
    # Calculate metrics
    progress = churn_summary['progress_to_next_train']
    records_until = churn_summary['records_until_retrain']
    
    # Risk distribution
    risk_dist = churn_summary.get('risk_distribution', {'Low': 0, 'Medium': 0, 'High': 0})
    total_predictions = sum(risk_dist.values()) or 1
    
    # Average rating
    avg_rating = sum(analytics['ratings']) / len(analytics['ratings']) if analytics['ratings'] else 0
    
    # Average sale
    avg_sale = analytics['total_sales'] / analytics['total_transactions'] if analytics['total_transactions'] > 0 else 0
    
    # Top products
    top_products = sorted(analytics['products'].items(), key=lambda x: x[1], reverse=True)[:5]
    
    # Top locations
    top_locations = sorted(analytics['locations'].items(), key=lambda x: x[1], reverse=True)[:5]
    
    html = f"""
<!DOCTYPE html>
<html lang="en">
<head>
    <meta charset="UTF-8">
    <meta http-equiv="refresh" content="2">
    <title>Real-Time Customer Analytics Dashboard</title>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <style>
        * {{ margin: 0; padding: 0; box-sizing: border-box; }}
        
        body {{
            font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif;
            background: #f5f7fa;
            color: #333;
            min-height: 100vh;
            padding: 20px;
        }}
        
        .header {{
            text-align: center;
            margin-bottom: 25px;
            padding: 20px;
            background: #fff;
            border-radius: 12px;
            box-shadow: 0 2px 10px rgba(0,0,0,0.08);
        }}
        
        .header h1 {{ font-size: 2em; color: #2c3e50; margin-bottom: 5px; }}
        .header .subtitle {{ color: #7f8c8d; font-size: 1em; }}
        
        .live-badge {{
            display: inline-flex;
            align-items: center;
            gap: 8px;
            margin-top: 10px;
            padding: 5px 15px;
            background: #e8f5e9;
            border-radius: 20px;
            font-size: 0.85em;
            color: #27ae60;
        }}
        
        .pulse {{
            width: 8px;
            height: 8px;
            background: #27ae60;
            border-radius: 50%;
            animation: pulse 1.5s infinite;
        }}
        
        @keyframes pulse {{
            0% {{ box-shadow: 0 0 0 0 rgba(39, 174, 96, 0.7); }}
            70% {{ box-shadow: 0 0 0 10px rgba(39, 174, 96, 0); }}
            100% {{ box-shadow: 0 0 0 0 rgba(39, 174, 96, 0); }}
        }}
        
        .grid {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(280px, 1fr));
            gap: 20px;
            margin-bottom: 20px;
        }}
        
        .card {{
            background: #fff;
            border-radius: 12px;
            padding: 20px;
            box-shadow: 0 2px 10px rgba(0,0,0,0.08);
        }}
        
        .card h3 {{
            color: #2c3e50;
            margin-bottom: 15px;
            font-size: 1em;
            font-weight: 600;
            border-bottom: 2px solid #f0f0f0;
            padding-bottom: 10px;
        }}
        
        .stat-card {{ text-align: center; }}
        .stat-value {{ font-size: 2em; font-weight: bold; color: #2c3e50; }}
        .stat-label {{ color: #95a5a6; font-size: 0.85em; margin-top: 5px; }}
        
        .chart-container {{ position: relative; height: 200px; }}
        
        .data-table {{ width: 100%; font-size: 0.9em; }}
        .data-table th {{ text-align: left; padding: 8px; border-bottom: 2px solid #f0f0f0; color: #7f8c8d; font-weight: 600; }}
        .data-table td {{ padding: 8px; border-bottom: 1px solid #f5f5f5; }}
        .data-table tr:hover {{ background: #f9f9f9; }}
        
        .section-header {{
            background: #fff;
            padding: 15px 20px;
            border-radius: 12px;
            margin-bottom: 20px;
            box-shadow: 0 2px 10px rgba(0,0,0,0.08);
        }}
        .section-header h2 {{ color: #2c3e50; font-size: 1.3em; }}
        
        .progress-container {{
            background: #ecf0f1;
            border-radius: 10px;
            height: 30px;
            overflow: hidden;
            position: relative;
            margin: 15px 0;
        }}
        
        .progress-bar {{
            height: 100%;
            border-radius: 10px;
            background: linear-gradient(90deg, #3498db, #2980b9, #3498db);
            background-size: 200% 100%;
            animation: shimmer 2s infinite;
            transition: width 0.5s ease;
        }}
        
        @keyframes shimmer {{
            0% {{ background-position: 200% 0; }}
            100% {{ background-position: -200% 0; }}
        }}
        
        .progress-text {{
            position: absolute;
            width: 100%;
            text-align: center;
            line-height: 30px;
            font-weight: 600;
            color: #2c3e50;
            font-size: 0.9em;
        }}
        
        .risk-bar {{
            display: flex;
            height: 25px;
            border-radius: 8px;
            overflow: hidden;
            margin: 10px 0;
        }}
        
        .risk-segment {{
            display: flex;
            align-items: center;
            justify-content: center;
            font-size: 0.75em;
            font-weight: bold;
            color: #fff;
            transition: width 0.5s ease;
        }}
        
        .risk-low {{ background: #27ae60; }}
        .risk-medium {{ background: #f39c12; }}
        .risk-high {{ background: #e74c3c; }}
        
        .risk-legend {{
            display: flex;
            justify-content: space-around;
            margin-top: 10px;
            font-size: 0.85em;
        }}
        
        .legend-item {{ display: flex; align-items: center; gap: 5px; }}
        .legend-dot {{ width: 10px; height: 10px; border-radius: 50%; }}
        
        .status-badge {{
            display: inline-block;
            padding: 4px 12px;
            border-radius: 15px;
            font-size: 0.8em;
            font-weight: 600;
        }}
        .status-active {{ background: #d5f4e6; color: #27ae60; }}
        .status-collecting {{ background: #fef3cd; color: #f39c12; }}
        
        .risk-card {{
            background: #fdf2f2;
            border-radius: 8px;
            padding: 12px;
            margin: 8px 0;
            border-left: 4px solid #e74c3c;
        }}
        .risk-card .customer-id {{ font-size: 0.8em; color: #7f8c8d; }}
        .risk-card .probability {{ font-weight: bold; color: #e74c3c; }}
        .risk-card .explanation {{ font-size: 0.85em; color: #555; margin-top: 5px; }}
        
        .strategy-card {{
            background: #f8f9fa;
            border-radius: 8px;
            padding: 12px;
            margin: 8px 0;
            border-left: 4px solid #3498db;
        }}
        .strategy-action {{ font-weight: 600; color: #2c3e50; }}
        .strategy-reason {{ font-size: 0.85em; color: #7f8c8d; margin-top: 5px; }}
        
        .agent-badge {{
            font-size: 0.75em;
            padding: 3px 8px;
            border-radius: 10px;
            background: #ecf0f1;
            color: #7f8c8d;
        }}
        .agent-badge.ai {{ background: #d5f4e6; color: #27ae60; }}
        
        .wide-card {{ grid-column: span 2; }}
        .footer {{ text-align: center; padding: 20px; color: #95a5a6; font-size: 0.85em; margin-top: 20px; }}
        
        @media (max-width: 768px) {{
            .wide-card {{ grid-column: span 1; }}
            .grid {{ grid-template-columns: 1fr; }}
        }}
    </style>
</head>
<body>
    <div class="header">
        <h1>Real-Time Customer Analytics</h1>
        <p class="subtitle">From Click to Insight: Live Shopping Trends Analysis</p>
        <div class="live-badge">
            <span class="pulse"></span>
            <span>Live Streaming - Updated: {datetime.now().strftime('%H:%M:%S')}</span>
        </div>
    </div>
    
    <div class="grid">
        <div class="card stat-card">
            <h3>Total Sales</h3>
            <div class="stat-value">${analytics['total_sales']:,.0f}</div>
            <div class="stat-label">USD</div>
        </div>
        <div class="card stat-card">
            <h3>Transactions</h3>
            <div class="stat-value">{analytics['total_transactions']:,}</div>
            <div class="stat-label">Total Count</div>
        </div>
        <div class="card stat-card">
            <h3>Avg. Sale</h3>
            <div class="stat-value">${avg_sale:.2f}</div>
            <div class="stat-label">Per Transaction</div>
        </div>
        <div class="card stat-card">
            <h3>Avg. Rating</h3>
            <div class="stat-value">{avg_rating:.2f}</div>
            <div class="stat-label">Out of 5</div>
        </div>
    </div>
    
    <div class="grid">
        <div class="card">
            <h3>Sales by Category</h3>
            <div class="chart-container"><canvas id="categoryChart"></canvas></div>
        </div>
        <div class="card">
            <h3>Payment Methods</h3>
            <div class="chart-container"><canvas id="paymentChart"></canvas></div>
        </div>
    </div>
    
    <div class="grid">
        <div class="card">
            <h3>Sales by Season</h3>
            <div class="chart-container"><canvas id="seasonChart"></canvas></div>
        </div>
        <div class="card">
            <h3>Gender Distribution</h3>
            <div class="chart-container"><canvas id="genderChart"></canvas></div>
        </div>
    </div>
    
    <div class="grid">
        <div class="card">
            <h3>Age Demographics</h3>
            <div class="chart-container"><canvas id="ageChart"></canvas></div>
        </div>
        <div class="card">
            <h3>Churn Risk Distribution</h3>
            <div class="risk-bar">
                <div class="risk-segment risk-low" style="width: {risk_dist['Low']/total_predictions*100:.1f}%">{risk_dist['Low']}</div>
                <div class="risk-segment risk-medium" style="width: {risk_dist['Medium']/total_predictions*100:.1f}%">{risk_dist['Medium']}</div>
                <div class="risk-segment risk-high" style="width: {risk_dist['High']/total_predictions*100:.1f}%">{risk_dist['High']}</div>
            </div>
            <div class="risk-legend">
                <div class="legend-item"><div class="legend-dot" style="background: #27ae60"></div><span>Low ({risk_dist['Low']/total_predictions*100:.1f}%)</span></div>
                <div class="legend-item"><div class="legend-dot" style="background: #f39c12"></div><span>Medium ({risk_dist['Medium']/total_predictions*100:.1f}%)</span></div>
                <div class="legend-item"><div class="legend-dot" style="background: #e74c3c"></div><span>High ({risk_dist['High']/total_predictions*100:.1f}%)</span></div>
            </div>
        </div>
    </div>
    
    <div class="grid">
        <div class="card">
            <h3>Top 5 Products</h3>
            <table class="data-table">
                <thead><tr><th>#</th><th>Product</th><th>Count</th></tr></thead>
                <tbody>{"".join([f'<tr><td>{i+1}</td><td>{p[0]}</td><td>{p[1]}</td></tr>' for i, p in enumerate(top_products)])}</tbody>
            </table>
        </div>
        <div class="card">
            <h3>Top 5 Locations</h3>
            <table class="data-table">
                <thead><tr><th>#</th><th>Location</th><th>Sales</th></tr></thead>
                <tbody>{"".join([f'<tr><td>{i+1}</td><td>{l[0]}</td><td>${l[1]:,.0f}</td></tr>' for i, l in enumerate(top_locations)])}</tbody>
            </table>
        </div>
    </div>
    
    <div class="section-header"><h2>ML Churn Prediction</h2></div>
    
    <div class="grid">
        <div class="card">
            <h3>Model Status</h3>
            <div style="display: flex; justify-content: space-between; align-items: center; margin-bottom: 15px;">
                <div><span class="status-badge {'status-active' if churn_summary['is_trained'] else 'status-collecting'}">{churn_summary['status']}</span></div>
                <div style="text-align: right;">
                    <div style="font-size: 1.5em; font-weight: bold; color: #2c3e50;">{churn_summary['model_accuracy']:.1f}%</div>
                    <div style="font-size: 0.8em; color: #95a5a6;">Accuracy</div>
                </div>
            </div>
            <div style="display: flex; justify-content: space-between; font-size: 0.9em; color: #7f8c8d;">
                <span>Data Points: {churn_summary['data_points_processed']:,}</span>
                <span>Training Count: {churn_summary['training_count']}</span>
            </div>
        </div>
        <div class="card">
            <h3>Training Progress (Next Retrain)</h3>
            <div class="progress-container">
                <div class="progress-bar" style="width: {progress}%"></div>
                <div class="progress-text">{int(500 - records_until)}/500 records ({progress:.1f}%)</div>
            </div>
            <div style="display: flex; justify-content: space-between; font-size: 0.85em; color: #7f8c8d; margin-top: 10px;">
                <span>{records_until} records until retrain</span>
                <span>Interval: 500 records</span>
            </div>
        </div>
    </div>
    
    <div class="grid">
        <div class="card">
            <h3>High Risk Customers</h3>
            {"".join([f'<div class="risk-card"><div class="customer-id">Customer #{c["customer_id"]}</div><div class="probability">{c["probability"]:.1f}% churn probability</div><div class="explanation">{c["explanation"]}</div></div>' for c in high_risk[:5]]) if high_risk else '<p style="color: #95a5a6; padding: 20px 0;">No high-risk customers detected yet. Model will identify them after training.</p>'}
        </div>
        <div class="card">
            <h3>Retention Strategies <span class="agent-badge {'ai' if retention_summary['is_ai_enabled'] else ''}">{'CrewAI + Groq' if retention_summary['is_ai_enabled'] else 'Rule-Based'}</span></h3>
            {"".join([f'<div class="strategy-card"><div style="font-size: 0.8em; color: #95a5a6;">For Customer #{s.get("customer_id", "Unknown")}</div><div class="strategy-action">{s.get("primary_action", "Analyzing...")}</div><div class="strategy-reason">{s.get("reason", "")}</div></div>' for s in strategies]) if strategies else '<p style="color: #95a5a6; padding: 20px 0;">Strategies will appear when high-risk customers are detected.</p>'}
        </div>
    </div>
    
    <div class="footer">
        <p>Team: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur</p>
        <p>RV College of Engineering | Real-Time Streaming Analytics</p>
    </div>
    
    <script>
        const chartColors = ['#3498db', '#2ecc71', '#e74c3c', '#f39c12', '#9b59b6', '#1abc9c'];
        const chartOptions = {{
            responsive: true,
            maintainAspectRatio: false,
            plugins: {{ legend: {{ position: 'right', labels: {{ color: '#555', font: {{ size: 10 }} }} }} }}
        }};
        
        new Chart(document.getElementById('categoryChart'), {{
            type: 'doughnut',
            data: {{ labels: Object.keys({json.dumps(dict(analytics['categories']))}), datasets: [{{ data: Object.values({json.dumps(dict(analytics['categories']))}), backgroundColor: chartColors }}] }},
            options: chartOptions
        }});
        
        new Chart(document.getElementById('paymentChart'), {{
            type: 'bar',
            data: {{ labels: Object.keys({json.dumps(dict(analytics['payment_methods']))}), datasets: [{{ label: 'Transactions', data: Object.values({json.dumps(dict(analytics['payment_methods']))}), backgroundColor: '#3498db' }}] }},
            options: {{ responsive: true, maintainAspectRatio: false, plugins: {{ legend: {{ display: false }} }}, scales: {{ y: {{ ticks: {{ color: '#888' }}, grid: {{ color: '#f0f0f0' }} }}, x: {{ ticks: {{ color: '#888' }}, grid: {{ display: false }} }} }} }}
        }});
        
        new Chart(document.getElementById('seasonChart'), {{
            type: 'pie',
            data: {{ labels: Object.keys({json.dumps(dict(analytics['seasons']))}), datasets: [{{ data: Object.values({json.dumps(dict(analytics['seasons']))}), backgroundColor: ['#3498db', '#2ecc71', '#f39c12', '#e74c3c'] }}] }},
            options: chartOptions
        }});
        
        new Chart(document.getElementById('genderChart'), {{
            type: 'doughnut',
            data: {{ labels: Object.keys({json.dumps(dict(analytics['genders']))}), datasets: [{{ data: Object.values({json.dumps(dict(analytics['genders']))}), backgroundColor: ['#3498db', '#e74c3c', '#95a5a6'] }}] }},
            options: chartOptions
        }});
        
        const ageData = {json.dumps(dict(analytics['age_groups']))};
        const ageOrder = ['18-24', '25-34', '35-44', '45-54', '55+'];
        const orderedAgeData = {{}};
        ageOrder.forEach(k => {{ orderedAgeData[k] = ageData[k] || 0; }});
        new Chart(document.getElementById('ageChart'), {{
            type: 'bar',
            data: {{ labels: Object.keys(orderedAgeData), datasets: [{{ label: 'Customers', data: Object.values(orderedAgeData), backgroundColor: '#9b59b6' }}] }},
            options: {{ responsive: true, maintainAspectRatio: false, plugins: {{ legend: {{ display: false }} }}, scales: {{ y: {{ ticks: {{ color: '#888' }}, grid: {{ color: '#f0f0f0' }} }}, x: {{ ticks: {{ color: '#888' }}, grid: {{ display: false }} }} }} }}
        }});
    </script>
</body>
</html>
    """
    return html


# ============== Routes ==============
@app.route('/')
def dashboard():
    if not state.streaming_started:
        start_streaming()
    return get_dashboard_html()

@app.route('/api/analytics')
def api_analytics():
    return jsonify(state.analytics)

@app.route('/api/churn')
def api_churn():
    return jsonify(state.churn_predictor.get_summary())

@app.route('/api/strategies')
def api_strategies():
    high_risk = state.churn_predictor.get_high_risk_customers(5)
    strategies = []
    for cid, pred in high_risk:
        strategy = state.retention_engine.get_strategy_for_customer(cid, pred)
        strategies.append(strategy)
    return jsonify({'strategies': strategies, 'engine_status': state.retention_engine.get_summary()})

@app.route('/health')
def health():
    return jsonify({
        'status': 'healthy',
        'streaming': state.analytics['streaming_active'],
        'transactions': state.analytics['total_transactions'],
        'model_trained': state.churn_predictor.get_summary()['is_trained']
    })


if __name__ == '__main__':
    print("""
    ╔══════════════════════════════════════════════════════════════════╗
    ║         Real-Time Customer Analytics Dashboard                   ║
    ║──────────────────────────────────────────────────────────────────║
    ║  Authors: Srivanth Srinivasan, Boru Harshavardhan Reddy,         ║
    ║           Niranjan Mallikarjun Sindhur                           ║
    ║──────────────────────────────────────────────────────────────────║
    ║  Features:                                                       ║
    ║  - Real-time streaming analytics                                 ║
    ║  - ML churn prediction (Logistic Regression)                     ║
    ║  - Training at 500 records, retrain every 500                    ║
    ║  - CrewAI + Groq Retention Agent                                 ║
    ║──────────────────────────────────────────────────────────────────║
    ║  Dashboard: http://localhost:5000                                ║
    ╚══════════════════════════════════════════════════════════════════╝
    """)
    
    if os.environ.get('GROQ_API_KEY'):
        logger.info("GROQ_API_KEY found - CrewAI agent enabled")
    else:
        logger.info("GROQ_API_KEY not set - using rule-based retention strategies")
        logger.info("To enable AI: set GROQ_API_KEY=your_key")
    
    app.run(host='0.0.0.0', port=5000, debug=False, threaded=True)
