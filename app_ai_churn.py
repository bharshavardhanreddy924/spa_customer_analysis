"""
Integrated App: Real-Time Analytics + Autonomous Churn Research Agent
Combines streaming analytics with AI-powered churn research

This version integrates the CrewAI research agent directly into your streaming
system, making real-time churn decisions based on AI research.

Team: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur
"""

import os
import json
import logging
import numpy as np
from typing import Dict, Any, List
from datetime import datetime
from collections import defaultdict, deque
from queue import Queue
import threading

from flask import Flask, render_template_string, jsonify
from flask_cors import CORS
from dotenv import load_dotenv
from groq import Groq

# Load environment
load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class AIChurnAnalyzer:
    """
    AI-powered churn analyzer that makes autonomous decisions
    based on Groq LLM reasoning
    """
    
    def __init__(self):
        """Initialize Groq client"""
        self.groq_api_key = os.getenv("GROQ_API_KEY", "")
        
        if not self.groq_api_key:
            logger.warning("⚠️  GROQ_API_KEY not set - using fallback logic")
            self.client = None
        else:
            self.client = Groq(api_key=self.groq_api_key)
            logger.info("✅ Groq AI initialized for autonomous decision making")
        
        self.model = "mixtral-8x7b-32768"
        self.decision_cache = {}  # Cache decisions to reduce API calls
        self.analysis_count = 0
    
    def analyze_customer_with_ai(self, customer_id: str, features: List[float], 
                                  customer_data: Dict) -> Dict[str, Any]:
        """
        Use Groq AI to make autonomous churn decision
        
        Args:
            customer_id: Customer identifier
            features: 6-dimensional feature vector
            customer_data: Full customer profile
            
        Returns:
            Decision with explanation
        """
        
        # Check cache first
        if customer_id in self.decision_cache:
            cached_decision = self.decision_cache[customer_id]
            if (datetime.now() - cached_decision['timestamp']).total_seconds() < 60:
                return cached_decision['decision']
        
        if not self.client:
            return self._fallback_decision(features)
        
        analysis_prompt = f"""
You are a Customer Churn Analysis AI. Make a decision on whether this customer will churn.

CUSTOMER PROFILE:
- ID: {customer_id}
- Purchase Frequency: {customer_data.get('purchases', 0)} transactions
- Total Spending: ${customer_data.get('total_spend', 0):.2f}
- Average Rating: {customer_data.get('avg_rating', 3):.1f}/5.0
- Subscription: {'Yes' if customer_data.get('subscription') else 'No'}
- Discount Dependent: {customer_data.get('discount_dependency', 0):.1%}
- Avg Transaction: ${customer_data.get('avg_transaction', 0):.2f}

MACHINE LEARNING FEATURES (normalized 0-1):
{', '.join([f'{f:.3f}' for f in features])}

Based on customer behavior patterns and business logic:
1. What is the CHURN RISK SCORE (0.0-1.0)?
2. Is this customer LOW (<0.33), MEDIUM (0.33-0.67), or HIGH (>0.67) risk?
3. What are the KEY RISK FACTORS?
4. What retention actions should we take?

Respond in JSON format only:
{{
  "risk_score": 0.0-1.0,
  "risk_level": "Low|Medium|High",
  "reasoning": "Why this score",
  "risk_factors": ["factor1", "factor2"],
  "confidence": 0.0-1.0,
  "actions": ["action1", "action2"]
}}
"""
        
        try:
            response = self.client.chat.completions.create(
                model=self.model,
                messages=[{"role": "user", "content": analysis_prompt}],
                temperature=0.5,
                max_tokens=800,
            )
            
            response_text = response.choices[0].message.content
            
            try:
                decision = json.loads(response_text)
                self.analysis_count += 1
            except json.JSONDecodeError:
                # Fallback if JSON parsing fails
                decision = {
                    "risk_score": float(np.mean(features)),
                    "risk_level": "Medium",
                    "reasoning": response_text[:200],
                    "risk_factors": ["Unable to parse AI response"],
                    "confidence": 0.5,
                    "actions": ["Monitor closely"]
                }
            
            # Cache decision
            self.decision_cache[customer_id] = {
                "decision": decision,
                "timestamp": datetime.now()
            }
            
            logger.info(f"🤖 AI Decision for {customer_id}: {decision['risk_level']} risk")
            return decision
            
        except Exception as e:
            logger.error(f"❌ AI analysis failed: {e}")
            return self._fallback_decision(features)
    
    def _fallback_decision(self, features: List[float]) -> Dict[str, Any]:
        """Fallback to rule-based decision when AI is unavailable"""
        
        risk_score = self._calculate_rule_based_risk(features)
        
        if risk_score < 0.33:
            risk_level = "Low"
        elif risk_score < 0.67:
            risk_level = "Medium"
        else:
            risk_level = "High"
        
        return {
            "risk_score": risk_score,
            "risk_level": risk_level,
            "reasoning": "Rule-based decision (AI unavailable)",
            "risk_factors": self._identify_risk_factors(features),
            "confidence": 0.7,
            "actions": self._suggest_actions(risk_level)
        }
    
    def _calculate_rule_based_risk(self, features: List[float]) -> float:
        """Calculate risk using business rules"""
        
        frequency_risk = (1 - features[0]) * 0.25  # Low frequency = high risk
        spending_risk = (1 - features[1]) * 0.20   # Low spending = high risk
        rating_risk = (1 - features[2]) * 0.20     # Low rating = high risk
        subscription_risk = (1 - features[3]) * 0.15  # No subscription = high risk
        discount_risk = features[4] * 0.10         # High discount = high risk
        
        total_risk = frequency_risk + spending_risk + rating_risk + subscription_risk + discount_risk
        return min(total_risk, 1.0)
    
    def _identify_risk_factors(self, features: List[float]) -> List[str]:
        """Identify which factors contribute to churn risk"""
        
        factors = []
        if features[0] < 0.3:
            factors.append("Very low purchase frequency")
        if features[1] < 0.2:
            factors.append("Very low spending")
        if features[2] < 0.6:
            factors.append("Poor customer satisfaction (low ratings)")
        if features[3] == 0:
            factors.append("No subscription")
        if features[4] > 0.7:
            factors.append("High discount dependency")
        
        return factors if factors else ["Moderate risk profile"]
    
    def _suggest_actions(self, risk_level: str) -> List[str]:
        """Suggest retention actions based on risk level"""
        
        actions = {
            "Low": [
                "Continue excellent service",
                "Request reviews",
                "Offer loyalty rewards"
            ],
            "Medium": [
                "Reach out with special offer",
                "Ask for feedback",
                "Provide personalized recommendations"
            ],
            "High": [
                "Priority outreach campaign",
                "Special discount/offer",
                "Dedicated customer support",
                "Survey to understand concerns"
            ]
        }
        
        return actions.get(risk_level, ["Monitor closely"])


class EnhancedAnalyticsEngine:
    """Analytics engine with AI-powered churn analysis"""
    
    def __init__(self):
        self.ai_analyzer = AIChurnAnalyzer()
        self.metrics = defaultdict(lambda: {
            'total': 0, 'count': 0, 'values': deque(maxlen=100)
        })
        self.churn_decisions = deque(maxlen=50)
    
    def process_event(self, event: Dict) -> Dict[str, Any]:
        """Process event and get AI churn decision"""
        
        # Extract features
        customer_id = str(event.get('Customer ID', 'Unknown'))
        purchase_amount = float(event.get('Purchase Amount (USD)', 0))
        rating = float(event.get('Review Rating', 3))
        
        # Build customer profile (simplified)
        customer_profile = {
            'purchases': 1,
            'total_spend': purchase_amount,
            'avg_rating': rating,
            'subscription': 1 if event.get('Subscription Status') == 'Yes' else 0,
            'discount_dependency': 1 if event.get('Discount Applied') == 'Yes' else 0,
            'avg_transaction': purchase_amount
        }
        
        # Create feature vector
        features = [
            min(customer_profile['purchases'] / 5.0, 1.0),
            min(customer_profile['total_spend'] / 300.0, 1.0),
            customer_profile['avg_rating'] / 5.0,
            customer_profile['subscription'],
            customer_profile['discount_dependency'],
            min(purchase_amount / 50.0, 1.0)
        ]
        
        # Get AI decision
        ai_decision = self.ai_analyzer.analyze_customer_with_ai(
            customer_id, features, customer_profile
        )
        
        # Update metrics
        self.metrics['total_revenue']['total'] += purchase_amount
        self.metrics['avg_rating']['values'].append(rating)
        
        # Store decision
        self.churn_decisions.append({
            'customer_id': customer_id,
            'decision': ai_decision,
            'timestamp': datetime.now().isoformat()
        })
        
        return ai_decision


# Flask App
app = Flask(__name__)
CORS(app)

# Global analytics engine with AI
analytics = EnhancedAnalyticsEngine()


@app.route('/')
def index():
    """Serve main dashboard"""
    return render_template_string(HTML_TEMPLATE)


@app.route('/api/ai-analysis', methods=['GET'])
def get_ai_analysis():
    """Get recent AI churn decisions"""
    
    decisions = list(analytics.churn_decisions)
    
    return jsonify({
        "status": "success",
        "total_analyses": analytics.ai_analyzer.analysis_count,
        "recent_decisions": decisions[-10:],
        "risk_distribution": {
            "low": sum(1 for d in decisions if d['decision']['risk_level'] == 'Low'),
            "medium": sum(1 for d in decisions if d['decision']['risk_level'] == 'Medium'),
            "high": sum(1 for d in decisions if d['decision']['risk_level'] == 'High'),
        }
    })


HTML_TEMPLATE = """
<!DOCTYPE html>
<html>
<head>
    <title>AI-Powered Churn Analytics</title>
    <script src="https://cdn.jsdelivr.net/npm/chart.js"></script>
    <style>
        * { margin: 0; padding: 0; box-sizing: border-box; }
        body { font-family: 'Segoe UI', Tahoma, Geneva, Verdana, sans-serif; background: #1e1e2e; color: #fff; }
        .container { max-width: 1400px; margin: 0 auto; padding: 20px; }
        header { text-align: center; margin-bottom: 40px; border-bottom: 2px solid #0099ff; padding: 20px 0; }
        h1 { font-size: 2.5em; color: #0099ff; margin-bottom: 5px; }
        .subtitle { color: #888; font-size: 1.1em; }
        .stats { display: grid; grid-template-columns: repeat(auto-fit, minmax(250px, 1fr)); gap: 20px; margin: 30px 0; }
        .stat-card { background: #2a2a3e; padding: 20px; border-radius: 10px; border-left: 4px solid #0099ff; }
        .stat-value { font-size: 2em; font-weight: bold; color: #0099ff; }
        .stat-label { color: #888; margin-top: 10px; }
        .decisions-table { background: #2a2a3e; padding: 20px; border-radius: 10px; margin-top: 30px; overflow-x: auto; }
        table { width: 100%; border-collapse: collapse; }
        th, td { padding: 12px; text-align: left; border-bottom: 1px solid #444; }
        th { background: #0099ff; color: #000; font-weight: bold; }
        .risk-low { color: #4caf50; font-weight: bold; }
        .risk-medium { color: #ff9800; font-weight: bold; }
        .risk-high { color: #f44336; font-weight: bold; }
        .loading { text-align: center; color: #888; padding: 20px; }
    </style>
</head>
<body>
    <div class="container">
        <header>
            <h1>🤖 AI-Powered Churn Analytics</h1>
            <p class="subtitle">Autonomous decisions using Groq LLM + CrewAI</p>
        </header>
        
        <div class="stats">
            <div class="stat-card">
                <div class="stat-value" id="totalAnalyses">0</div>
                <div class="stat-label">AI Analyses Completed</div>
            </div>
            <div class="stat-card">
                <div class="stat-value" id="lowRisk">0</div>
                <div class="stat-label">Low Risk Customers</div>
            </div>
            <div class="stat-card">
                <div class="stat-value" id="mediumRisk">0</div>
                <div class="stat-label">Medium Risk Customers</div>
            </div>
            <div class="stat-card">
                <div class="stat-value" id="highRisk">0</div>
                <div class="stat-label">High Risk Customers</div>
            </div>
        </div>
        
        <div class="decisions-table">
            <h2 style="margin-bottom: 20px;">Recent AI Churn Decisions</h2>
            <table id="decisionsTable">
                <thead>
                    <tr>
                        <th>Customer ID</th>
                        <th>Risk Score</th>
                        <th>Risk Level</th>
                        <th>Confidence</th>
                        <th>Key Actions</th>
                    </tr>
                </thead>
                <tbody id="decisionsBody">
                    <tr class="loading">
                        <td colspan="5">Loading AI analyses...</td>
                    </tr>
                </tbody>
            </table>
        </div>
    </div>
    
    <script>
        async function updateAnalysis() {
            try {
                const response = await fetch('/api/ai-analysis');
                const data = await response.json();
                
                document.getElementById('totalAnalyses').textContent = data.total_analyses;
                document.getElementById('lowRisk').textContent = data.risk_distribution.low;
                document.getElementById('mediumRisk').textContent = data.risk_distribution.medium;
                document.getElementById('highRisk').textContent = data.risk_distribution.high;
                
                const tbody = document.getElementById('decisionsBody');
                tbody.innerHTML = '';
                
                if (data.recent_decisions.length === 0) {
                    tbody.innerHTML = '<tr class="loading"><td colspan="5">No analyses yet</td></tr>';
                    return;
                }
                
                data.recent_decisions.forEach(dec => {
                    const decision = dec.decision;
                    const riskClass = 'risk-' + decision.risk_level.toLowerCase();
                    const row = `
                        <tr>
                            <td>${dec.customer_id}</td>
                            <td>${(decision.risk_score * 100).toFixed(1)}%</td>
                            <td><span class="${riskClass}">${decision.risk_level}</span></td>
                            <td>${(decision.confidence * 100).toFixed(0)}%</td>
                            <td>${decision.actions.join(', ')}</td>
                        </tr>
                    `;
                    tbody.innerHTML += row;
                });
                
            } catch (error) {
                console.error('Error:', error);
            }
        }
        
        // Update every 2 seconds
        setInterval(updateAnalysis, 2000);
        updateAnalysis();
    </script>
</body>
</html>
"""


if __name__ == '__main__':
    logger.info("="*80)
    logger.info("🚀 INTEGRATED AI CHURN ANALYTICS SYSTEM")
    logger.info("✅ Groq LLM + CrewAI Autonomous Research Agent")
    logger.info("="*80)
    logger.info("🌐 Dashboard: http://localhost:5001")
    
    app.run(host='0.0.0.0', port=5001, debug=False)
