"""
Autonomous Churn Research Agent using CrewAI & Groq LLM
AI-Powered Decision Making for Customer Churn Prediction

This agent autonomously researches, analyzes, and provides intelligent 
recommendations for churn prediction without explicit training labels.

Team: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur
"""

import os
import json
import logging
from typing import Any, Dict, List
from datetime import datetime
from dotenv import load_dotenv

from crewai import Agent, Task, Crew
from groq import Groq

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Load environment variables
load_dotenv()

class ChurnResearchAgent:
    """
    Autonomous AI agent that researches and makes decisions about churn prediction
    without relying on explicit ground truth labels.
    """
    
    def __init__(self):
        """Initialize the Groq LLM and CrewAI agents"""
        self.groq_api_key = os.getenv("GROQ_API_KEY", "")
        
        if not self.groq_api_key:
            raise ValueError("GROQ_API_KEY environment variable not set!")
        
        self.client = Groq(api_key=self.groq_api_key)
        self.model = "llama-3.3-70b-versatile"  # Latest stable Groq model
        
        logger.info("🤖 Churn Research Agent Initialized with Groq LLM")
        logger.info(f"   Model: {self.model}")
    
    def analyze_customer_patterns(self, customer_data: List[Dict]) -> Dict[str, Any]:
        """
        Use AI to analyze customer patterns and identify churn risk factors
        
        Args:
            customer_data: List of customer transactions with features
            
        Returns:
            Dictionary with AI analysis results
        """
        
        # Prepare data summary for AI analysis
        data_summary = self._create_data_summary(customer_data)
        
        analysis_prompt = f"""
You are a Customer Churn Analysis Expert. Analyze the following customer data patterns
and identify which customers are likely to churn (stop being customers).

CUSTOMER DATA SUMMARY:
{json.dumps(data_summary, indent=2)}

Based on behavioral patterns and business logic:

1. **Risk Factor Identification**: What are the strongest indicators of customer churn?
2. **Feature Importance**: Rank these factors by importance:
   - Purchase frequency (low frequency = higher churn risk)
   - Total spending amount (low spending = higher churn risk)
   - Customer ratings (low ratings = higher churn risk)
   - Subscription status (no subscription = higher churn risk)
   - Discount dependency (high discount = higher churn risk)
   - Payment method diversity (limited methods = higher churn risk)

3. **Churn Probability Scoring**: For each customer pattern, estimate churn risk as:
   - LOW (< 0.33): High engagement, good spending, good ratings
   - MEDIUM (0.33-0.67): Mixed signals, some concerns
   - HIGH (> 0.67): Multiple risk factors, immediate intervention needed

4. **Recommendations**: What actions should we take for each risk segment?

Provide your analysis in JSON format.
"""
        
        logger.info("🔍 Analyzing customer patterns with Groq AI...")
        
        try:
            response = self.client.chat.completions.create(
                model=self.model,
                messages=[
                    {
                        "role": "user",
                        "content": analysis_prompt
                    }
                ],
                temperature=0.7,
                max_tokens=2000,
            )
            
            analysis_text = response.choices[0].message.content
            return {
                "status": "success",
                "analysis": analysis_text,
                "timestamp": datetime.now().isoformat()
            }
            
        except Exception as e:
            logger.error(f"❌ Error during analysis: {e}")
            return {
                "status": "error",
                "error": str(e),
                "timestamp": datetime.now().isoformat()
            }
    
    def generate_churn_risk_rules(self) -> Dict[str, Any]:
        """
        Use AI to generate automatic churn risk rules based on business logic
        
        Returns:
            Dictionary with AI-generated rules
        """
        
        rules_prompt = """
You are a Machine Learning Expert specializing in Customer Churn Prediction.

Generate a set of BUSINESS RULES for identifying customers at risk of churning.
These rules should be based on:

1. E-commerce Customer Behavior Patterns
2. Retention Best Practices
3. No explicit churn labels available (unsupervised approach)

Output format - JSON with rule categories:
{
  "engagement_rules": [...],
  "spending_rules": [...],
  "satisfaction_rules": [...],
  "loyalty_rules": [...],
  "risk_scoring_formula": "...",
  "intervention_strategies": [...]
}

Each rule should have:
- "condition": The business logic
- "weight": Importance (0-100)
- "action": Recommended intervention
"""
        
        logger.info("📋 Generating churn risk rules with AI...")
        
        try:
            response = self.client.chat.completions.create(
                model=self.model,
                messages=[
                    {
                        "role": "user",
                        "content": rules_prompt
                    }
                ],
                temperature=0.7,
                max_tokens=2000,
            )
            
            rules_text = response.choices[0].message.content
            return {
                "status": "success",
                "rules": rules_text,
                "timestamp": datetime.now().isoformat()
            }
            
        except Exception as e:
            logger.error(f"❌ Error generating rules: {e}")
            return {
                "status": "error",
                "error": str(e)
            }
    
    def predict_churn_risk(self, customer_profile: Dict[str, Any]) -> Dict[str, Any]:
        """
        Use AI to predict individual customer churn risk
        
        Args:
            customer_profile: Dictionary with customer features
            
        Returns:
            Dictionary with risk prediction and explanation
        """
        
        prediction_prompt = f"""
You are a Customer Churn Risk Assessment Expert.

Analyze this customer profile and estimate churn risk:

CUSTOMER PROFILE:
{json.dumps(customer_profile, indent=2)}

Provide assessment in this JSON format:
{{
  "customer_id": "...",
  "churn_risk_score": 0.0-1.0,
  "risk_level": "Low|Medium|High",
  "key_risk_factors": ["factor1", "factor2", ...],
  "positive_factors": ["factor1", "factor2", ...],
  "explanation": "Why this customer is at X risk",
  "recommended_actions": ["action1", "action2", ...],
  "confidence": 0.0-1.0
}}
"""
        
        try:
            response = self.client.chat.completions.create(
                model=self.model,
                messages=[
                    {
                        "role": "user",
                        "content": prediction_prompt
                    }
                ],
                temperature=0.5,
                max_tokens=1000,
            )
            
            prediction_text = response.choices[0].message.content
            
            # Try to parse as JSON
            try:
                prediction_data = json.loads(prediction_text)
                return {
                    "status": "success",
                    "prediction": prediction_data
                }
            except json.JSONDecodeError:
                return {
                    "status": "success",
                    "prediction": {
                        "raw_analysis": prediction_text,
                        "confidence": 0.6
                    }
                }
            
        except Exception as e:
            logger.error(f"❌ Error predicting churn: {e}")
            return {
                "status": "error",
                "error": str(e)
            }
    
    def research_churn_drivers(self) -> Dict[str, Any]:
        """
        Conduct autonomous research on what drives customer churn
        
        Returns:
            Research findings
        """
        
        research_prompt = """
Conduct research on customer churn in E-commerce:

1. **Primary Churn Drivers**: What are the top reasons customers leave?
2. **Behavioral Indicators**: What signals appear BEFORE someone churns?
3. **Prevention Strategies**: How do successful companies prevent churn?
4. **Measurement Approaches**: How to measure churn without explicit labels?
5. **Industry Benchmarks**: What are typical churn rates?
6. **Early Warning Signs**: What patterns predict churn?

Format as actionable insights for a streaming analytics system.
"""
        
        logger.info("🔬 Researching churn drivers autonomously...")
        
        try:
            response = self.client.chat.completions.create(
                model=self.model,
                messages=[
                    {
                        "role": "user",
                        "content": research_prompt
                    }
                ],
                temperature=0.8,
                max_tokens=2500,
            )
            
            research_text = response.choices[0].message.content
            return {
                "status": "success",
                "research": research_text,
                "timestamp": datetime.now().isoformat()
            }
            
        except Exception as e:
            logger.error(f"❌ Error during research: {e}")
            return {
                "status": "error",
                "error": str(e)
            }
    
    def create_features_from_ai(self) -> Dict[str, Any]:
        """
        Use AI to recommend optimal features for churn prediction
        
        Returns:
            Feature engineering recommendations
        """
        
        feature_prompt = """
Design the optimal feature set for predicting customer churn WITHOUT labeled data.

Current available features:
- Purchase frequency (count of transactions)
- Total spending (USD amount)
- Average rating (customer satisfaction)
- Subscription status (yes/no)
- Discount dependency (% of purchases with discount)
- Average transaction value (spending/frequency)

TASK: 
1. Rank these features by predictive power for churn
2. Suggest derived features (combinations, ratios, trends)
3. Recommend feature engineering transformations
4. Propose feature thresholds for risk classification
5. Suggest temporal features (recency, velocity)

Output as structured recommendations.
"""
        
        logger.info("🎯 Generating AI-based feature recommendations...")
        
        try:
            response = self.client.chat.completions.create(
                model=self.model,
                messages=[
                    {
                        "role": "user",
                        "content": feature_prompt
                    }
                ],
                temperature=0.7,
                max_tokens=2000,
            )
            
            features_text = response.choices[0].message.content
            return {
                "status": "success",
                "recommendations": features_text,
                "timestamp": datetime.now().isoformat()
            }
            
        except Exception as e:
            logger.error(f"❌ Error generating features: {e}")
            return {
                "status": "error",
                "error": str(e)
            }
    
    def _create_data_summary(self, customer_data: List[Dict]) -> Dict[str, Any]:
        """Create a statistical summary of customer data"""
        
        if not customer_data:
            return {"error": "No data provided"}
        
        # Extract features from customer data
        frequencies = [c.get('purchases', 1) for c in customer_data if isinstance(c, dict)]
        spending = [c.get('total_spend', 0) for c in customer_data if isinstance(c, dict)]
        ratings = [c.get('avg_rating', 3) for c in customer_data if isinstance(c, dict)]
        
        return {
            "total_customers": len(customer_data),
            "frequency_stats": {
                "min": min(frequencies) if frequencies else 0,
                "max": max(frequencies) if frequencies else 0,
                "avg": sum(frequencies) / len(frequencies) if frequencies else 0
            },
            "spending_stats": {
                "min": min(spending) if spending else 0,
                "max": max(spending) if spending else 0,
                "avg": sum(spending) / len(spending) if spending else 0,
                "total": sum(spending)
            },
            "rating_stats": {
                "min": min(ratings) if ratings else 0,
                "max": max(ratings) if ratings else 0,
                "avg": sum(ratings) / len(ratings) if ratings else 0
            },
            "sample_customers": customer_data[:5]
        }
    
    def generate_insights_report(self, customer_data: List[Dict]) -> str:
        """Generate a comprehensive insights report"""
        
        logger.info("📊 Generating comprehensive insights report...")
        
        # Run all analyses
        analysis = self.analyze_customer_patterns(customer_data)
        rules = self.generate_churn_risk_rules()
        research = self.research_churn_drivers()
        features = self.create_features_from_ai()
        
        report = f"""
{'='*80}
AUTONOMOUS CHURN RESEARCH AGENT - COMPREHENSIVE REPORT
Generated: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
{'='*80}

1. CUSTOMER PATTERN ANALYSIS
{'-'*80}
{analysis.get('analysis', 'Analysis not available')}

2. CHURN RISK RULES
{'-'*80}
{rules.get('rules', 'Rules not available')}

3. CHURN DRIVERS RESEARCH
{'-'*80}
{research.get('research', 'Research not available')}

4. FEATURE ENGINEERING RECOMMENDATIONS
{'-'*80}
{features.get('recommendations', 'Recommendations not available')}

{'='*80}
Report generated by CrewAI + Groq autonomous research agent
"""
        
        return report


def main():
    """Main execution"""
    
    logger.info("="*80)
    logger.info("🚀 AUTONOMOUS CHURN RESEARCH AGENT - CrewAI + Groq")
    logger.info("="*80)
    
    try:
        # Initialize agent
        agent = ChurnResearchAgent()
        
        # Example customer data (from your streaming system)
        sample_customers = [
            {
                "customer_id": 1,
                "purchases": 5,
                "total_spend": 250,
                "avg_rating": 4.2,
                "subscription": 1,
                "discount_dependency": 0.3,
                "avg_transaction": 50
            },
            {
                "customer_id": 2,
                "purchases": 1,
                "total_spend": 75,
                "avg_rating": 2.1,
                "subscription": 0,
                "discount_dependency": 0.9,
                "avg_transaction": 75
            },
            {
                "customer_id": 3,
                "purchases": 10,
                "total_spend": 800,
                "avg_rating": 4.8,
                "subscription": 1,
                "discount_dependency": 0.1,
                "avg_transaction": 80
            },
        ]
        
        # Run comprehensive research
        report = agent.generate_insights_report(sample_customers)
        
        # Save report and print safely
        with open("churn_research_report.txt", "w", encoding="utf-8") as f:
            f.write(report)
        
        # Print report safely to terminal
        try:
            print(report)
        except UnicodeEncodeError:
            print(report.encode('utf-8', 'replace').decode('utf-8'))
        
        logger.info("✅ Report saved to churn_research_report.txt")
        
        # Test individual predictions
        print("\n" + "="*80)
        print("INDIVIDUAL CUSTOMER CHURN RISK PREDICTIONS")
        print("="*80)
        
        for customer in sample_customers[:2]:
            logger.info(f"Analyzing customer {customer['customer_id']}...")
            prediction = agent.predict_churn_risk(customer)
            print(f"\nCustomer {customer['customer_id']} Prediction:")
            print(json.dumps(prediction, indent=2))
        
    except Exception as e:
        logger.error(f"❌ Error: {e}")
        raise


if __name__ == "__main__":
    main()
