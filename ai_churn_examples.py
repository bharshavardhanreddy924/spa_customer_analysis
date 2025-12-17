"""
Example Usage: AI Churn Research Agent
Demonstrates how to use the autonomous agent in different scenarios

Team: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur
"""

import os
import json
import pandas as pd
from datetime import datetime
from dotenv import load_dotenv

# Import the research agent
from churn_research_agent import ChurnResearchAgent

# Load environment
load_dotenv()

def example_1_research_churn_drivers():
    """
    Example 1: Research what drives customer churn
    Useful for: Understanding churn patterns without labeled data
    """
    
    print("\n" + "="*80)
    print("EXAMPLE 1: RESEARCH CHURN DRIVERS")
    print("="*80)
    
    agent = ChurnResearchAgent()
    
    # Ask the agent to research churn drivers
    research = agent.research_churn_drivers()
    
    print("\n📊 Research Findings:")
    print(research['research'])
    
    # Save to file
    with open("research_findings.txt", "w") as f:
        f.write(research['research'])
    
    print("\n✅ Research saved to research_findings.txt")


def example_2_generate_rules():
    """
    Example 2: Auto-generate business rules for churn detection
    Useful for: Creating rule-based system without training data
    """
    
    print("\n" + "="*80)
    print("EXAMPLE 2: GENERATE CHURN RULES")
    print("="*80)
    
    agent = ChurnResearchAgent()
    
    rules = agent.generate_churn_risk_rules()
    
    print("\n📋 Generated Rules:")
    print(rules['rules'])
    
    # Save to file
    with open("churn_rules.json", "w") as f:
        f.write(rules['rules'])
    
    print("\n✅ Rules saved to churn_rules.json")


def example_3_analyze_patterns():
    """
    Example 3: Analyze customer behavioral patterns
    Useful for: Understanding patterns in your specific data
    """
    
    print("\n" + "="*80)
    print("EXAMPLE 3: ANALYZE CUSTOMER PATTERNS")
    print("="*80)
    
    # Load your CSV data
    try:
        df = pd.read_csv('shopping_trends.csv')
        
        # Convert to list of dicts
        customers = df.head(20).to_dict('records')
        
        agent = ChurnResearchAgent()
        analysis = agent.analyze_customer_patterns(customers)
        
        print("\n🔍 Pattern Analysis:")
        print(analysis['analysis'])
        
        # Save to file
        with open("pattern_analysis.txt", "w") as f:
            f.write(analysis['analysis'])
        
        print("\n✅ Analysis saved to pattern_analysis.txt")
        
    except FileNotFoundError:
        print("❌ shopping_trends.csv not found")


def example_4_predict_individual_customer():
    """
    Example 4: Predict churn risk for individual customers
    Useful for: Real-time scoring in your streaming system
    """
    
    print("\n" + "="*80)
    print("EXAMPLE 4: PREDICT INDIVIDUAL CUSTOMER RISK")
    print("="*80)
    
    agent = ChurnResearchAgent()
    
    # Example customers with different profiles
    customers = [
        {
            "customer_id": "101",
            "name": "High-Value Loyal Customer",
            "purchases": 12,
            "total_spend": 1200,
            "avg_rating": 4.8,
            "subscription": 1,
            "discount_dependency": 0.1,
            "avg_transaction": 100
        },
        {
            "customer_id": "102",
            "name": "At-Risk Customer",
            "purchases": 2,
            "total_spend": 80,
            "avg_rating": 2.1,
            "subscription": 0,
            "discount_dependency": 0.95,
            "avg_transaction": 40
        },
        {
            "customer_id": "103",
            "name": "Moderate Customer",
            "purchases": 5,
            "total_spend": 350,
            "avg_rating": 3.5,
            "subscription": 0,
            "discount_dependency": 0.5,
            "avg_transaction": 70
        }
    ]
    
    print("\n📊 Analyzing customers...")
    
    for customer in customers:
        print(f"\n{'─'*80}")
        print(f"Customer: {customer['name']}")
        print(f"ID: {customer['customer_id']}")
        print(f"─"*80)
        
        prediction = agent.predict_churn_risk(customer)
        
        if prediction['status'] == 'success':
            pred = prediction['prediction']
            
            # Handle both JSON and raw format
            if isinstance(pred, dict):
                print(f"Risk Score: {pred.get('churn_risk_score', 'N/A'):.2f}")
                print(f"Risk Level: {pred.get('risk_level', 'N/A')}")
                print(f"Confidence: {pred.get('confidence', 'N/A'):.1%}")
                print(f"\nExplanation:")
                print(f"{pred.get('explanation', 'N/A')}")
                print(f"\nRecommended Actions:")
                for action in pred.get('recommended_actions', []):
                    print(f"  • {action}")
            else:
                print(f"Raw Analysis:\n{pred.get('raw_analysis', 'N/A')}")
        else:
            print(f"Error: {prediction['error']}")


def example_5_feature_engineering():
    """
    Example 5: Get AI recommendations for feature engineering
    Useful for: Building optimal feature set for churn prediction
    """
    
    print("\n" + "="*80)
    print("EXAMPLE 5: FEATURE ENGINEERING RECOMMENDATIONS")
    print("="*80)
    
    agent = ChurnResearchAgent()
    
    features = agent.create_features_from_ai()
    
    print("\n🎯 Feature Engineering Recommendations:")
    print(features['recommendations'])
    
    # Save to file
    with open("feature_recommendations.txt", "w") as f:
        f.write(features['recommendations'])
    
    print("\n✅ Recommendations saved to feature_recommendations.txt")


def example_6_comprehensive_report():
    """
    Example 6: Generate comprehensive research report
    Useful for: Complete analysis and decision-making
    """
    
    print("\n" + "="*80)
    print("EXAMPLE 6: COMPREHENSIVE RESEARCH REPORT")
    print("="*80)
    
    try:
        df = pd.read_csv('shopping_trends.csv')
        customers = df.head(50).to_dict('records')
        
        agent = ChurnResearchAgent()
        report = agent.generate_insights_report(customers)
        
        print(report)
        
        # Save to file
        timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
        filename = f"churn_report_{timestamp}.txt"
        
        with open(filename, "w") as f:
            f.write(report)
        
        print(f"\n✅ Report saved to {filename}")
        
    except FileNotFoundError:
        print("❌ shopping_trends.csv not found")


def example_7_batch_scoring():
    """
    Example 7: Score all customers in a batch
    Useful for: Analyzing entire customer base
    """
    
    print("\n" + "="*80)
    print("EXAMPLE 7: BATCH CUSTOMER SCORING")
    print("="*80)
    
    try:
        df = pd.read_csv('shopping_trends.csv')
        agent = ChurnResearchAgent()
        
        print(f"🔄 Scoring {len(df)} customers...")
        
        results = []
        
        for idx, row in df.iterrows():
            if idx >= 10:  # Score first 10 for demo
                break
            
            customer = {
                "customer_id": str(row['Customer ID']),
                "purchases": 1,
                "total_spend": float(row['Purchase Amount (USD)']),
                "avg_rating": float(row['Review Rating']),
                "subscription": 1 if row['Subscription Status'] == 'Yes' else 0,
                "discount_dependency": 1 if row['Discount Applied'] == 'Yes' else 0,
                "avg_transaction": float(row['Purchase Amount (USD)'])
            }
            
            prediction = agent.predict_churn_risk(customer)
            results.append({
                "customer_id": customer["customer_id"],
                "prediction": prediction
            })
            
            print(f"  ✓ Customer {customer['customer_id']} scored")
        
        # Create summary
        print("\n📊 Batch Scoring Summary:")
        print(f"Total customers scored: {len(results)}")
        
        # Save results
        with open("batch_scoring_results.json", "w") as f:
            json.dump(results, f, indent=2)
        
        print("✅ Results saved to batch_scoring_results.json")
        
    except FileNotFoundError:
        print("❌ shopping_trends.csv not found")


def main():
    """Run all examples"""
    
    print("\n" + "="*80)
    print("🤖 AUTONOMOUS CHURN RESEARCH AGENT - EXAMPLES")
    print("="*80)
    
    examples = [
        ("1", "Research churn drivers", example_1_research_churn_drivers),
        ("2", "Generate churn rules", example_2_generate_rules),
        ("3", "Analyze customer patterns", example_3_analyze_patterns),
        ("4", "Predict individual customer risk", example_4_predict_individual_customer),
        ("5", "Feature engineering recommendations", example_5_feature_engineering),
        ("6", "Generate comprehensive report", example_6_comprehensive_report),
        ("7", "Batch customer scoring", example_7_batch_scoring),
    ]
    
    print("\nAvailable Examples:")
    for num, desc, _ in examples:
        print(f"  {num}. {desc}")
    
    print("\nRunning all examples...\n")
    
    for num, desc, func in examples:
        try:
            func()
        except Exception as e:
            print(f"\n❌ Error in example {num}: {e}")
    
    print("\n" + "="*80)
    print("✅ ALL EXAMPLES COMPLETED")
    print("="*80)
    print("\nOutput files generated:")
    print("  • research_findings.txt")
    print("  • churn_rules.json")
    print("  • pattern_analysis.txt")
    print("  • feature_recommendations.txt")
    print("  • churn_report_*.txt")
    print("  • batch_scoring_results.json")


if __name__ == "__main__":
    # Check if Groq API key is set
    if not os.getenv("GROQ_API_KEY"):
        print("⚠️  WARNING: GROQ_API_KEY not set!")
        print("   Set it in .env file: GROQ_API_KEY=your_key_here")
        print("   Get free key at: https://console.groq.com")
        print()
    
    main()
