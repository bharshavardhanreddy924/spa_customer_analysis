"""
Retention Strategy Agent using CrewAI + Groq
Generates personalized retention strategies for high-risk customers

Authors: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur
"""
import os
import logging
from datetime import datetime
from typing import Dict, List, Any
import threading

logger = logging.getLogger(__name__)

# Check if CrewAI is available
try:
    from crewai import Agent, Task, Crew, Process
    from langchain_groq import ChatGroq
    CREWAI_AVAILABLE = True
    logger.info("✅ CrewAI loaded successfully")
except ImportError:
    CREWAI_AVAILABLE = False
    logger.warning("⚠️ CrewAI not available - using rule-based fallback")


class RuleBasedRetentionAgent:
    """Fallback rule-based retention strategy when CrewAI is not available"""
    
    def __init__(self):
        self.strategies = {
            'High': [
                {"action": "Offer 25% discount", "reason": "High churn risk - aggressive retention needed"},
                {"action": "Free shipping for 3 months", "reason": "Remove cost barriers"},
                {"action": "Personal outreach call", "reason": "Build personal relationship"},
                {"action": "Exclusive early access to sales", "reason": "Make them feel valued"},
            ],
            'Medium': [
                {"action": "Offer 15% discount", "reason": "Moderate risk - incentivize loyalty"},
                {"action": "Free shipping on next order", "reason": "Encourage next purchase"},
                {"action": "Points bonus on next purchase", "reason": "Reward engagement"},
                {"action": "Send personalized recommendations", "reason": "Improve relevance"},
            ],
            'Low': [
                {"action": "Thank you note with 5% reward", "reason": "Acknowledge loyalty"},
                {"action": "Early access to new products", "reason": "Maintain engagement"},
                {"action": "Referral bonus program", "reason": "Leverage satisfied customers"},
            ]
        }
    
    def get_strategy(self, customer_data: Dict) -> Dict:
        """Generate retention strategy based on customer data"""
        risk = customer_data.get('risk', 'Medium')
        probability = customer_data.get('probability', 50)
        explanation = customer_data.get('explanation', '')
        
        strategies = self.strategies.get(risk, self.strategies['Medium'])
        
        # Select strategy based on probability
        if probability > 75:
            selected = strategies[0]  # Most aggressive
        elif probability > 50:
            selected = strategies[1] if len(strategies) > 1 else strategies[0]
        else:
            selected = strategies[-1]  # Least aggressive
        
        # Customize based on explanation
        additional_actions = []
        if 'discount' in explanation.lower():
            additional_actions.append("Consider non-discount incentives (exclusive access)")
        if 'inactivity' in explanation.lower():
            additional_actions.append("Send re-engagement campaign")
        if 'rating' in explanation.lower():
            additional_actions.append("Follow up on past issues")
        
        return {
            'primary_action': selected['action'],
            'reason': selected['reason'],
            'additional_actions': additional_actions,
            'risk_level': risk,
            'confidence': min(95, 70 + (probability / 5)),
            'generated_at': datetime.now().isoformat(),
            'method': 'rule_based'
        }


class CrewAIRetentionAgent:
    """CrewAI-powered retention strategy agent using Groq"""
    
    def __init__(self, groq_api_key: str = None):
        self.api_key = groq_api_key or os.environ.get('GROQ_API_KEY')
        self.agent = None
        self.llm = None
        self._initialized = False
        
        if self.api_key and CREWAI_AVAILABLE:
            self._initialize_agent()
    
    def _initialize_agent(self):
        """Initialize the CrewAI agent with Groq LLM"""
        try:
            # Initialize Groq LLM
            self.llm = ChatGroq(
                api_key=self.api_key,
                model_name="llama-3.1-8b-instant",  # Fast and efficient
                temperature=0.7,
            )
            
            # Create the retention strategy agent
            self.agent = Agent(
                role="Customer Retention Specialist",
                goal="Analyze customer churn risk and develop personalized retention strategies",
                backstory="""You are an expert customer retention specialist with years of 
                experience in e-commerce. You understand customer behavior patterns and know 
                exactly which retention tactics work best for different customer segments.
                You always provide specific, actionable recommendations with clear reasoning.""",
                llm=self.llm,
                verbose=False,
                allow_delegation=False
            )
            
            self._initialized = True
            logger.info("✅ CrewAI Retention Agent initialized with Groq")
            
        except Exception as e:
            logger.error(f"❌ Failed to initialize CrewAI: {e}")
            self._initialized = False
    
    def get_strategy(self, customer_data: Dict) -> Dict:
        """Generate AI-powered retention strategy"""
        if not self._initialized:
            # Fallback to rule-based
            fallback = RuleBasedRetentionAgent()
            return fallback.get_strategy(customer_data)
        
        try:
            # Create task for this customer
            task = Task(
                description=f"""
                Analyze this customer and provide a retention strategy:
                
                Customer Risk Level: {customer_data.get('risk', 'Unknown')}
                Churn Probability: {customer_data.get('probability', 0)}%
                Risk Factors: {customer_data.get('explanation', 'None specified')}
                
                Based on this information:
                1. Recommend the PRIMARY retention action (be specific: exact discount %, offer type)
                2. Explain WHY this action will work for this customer
                3. Suggest 2 ADDITIONAL supporting actions
                4. Rate your confidence (0-100%)
                
                Format your response as:
                PRIMARY_ACTION: [specific action]
                REASON: [why this works]
                ADDITIONAL_1: [supporting action]
                ADDITIONAL_2: [supporting action]
                CONFIDENCE: [percentage]
                """,
                expected_output="A specific retention strategy with primary action, reasoning, and additional actions",
                agent=self.agent
            )
            
            # Execute the task
            crew = Crew(
                agents=[self.agent],
                tasks=[task],
                process=Process.sequential,
                verbose=False
            )
            
            result = crew.kickoff()
            
            # Parse the result
            return self._parse_result(str(result), customer_data)
            
        except Exception as e:
            logger.error(f"CrewAI error: {e}")
            fallback = RuleBasedRetentionAgent()
            return fallback.get_strategy(customer_data)
    
    def _parse_result(self, result: str, customer_data: Dict) -> Dict:
        """Parse CrewAI result into structured format"""
        lines = result.strip().split('\n')
        
        strategy = {
            'primary_action': '',
            'reason': '',
            'additional_actions': [],
            'risk_level': customer_data.get('risk', 'Medium'),
            'confidence': 80,
            'generated_at': datetime.now().isoformat(),
            'method': 'crewai_groq',
            'raw_response': result[:500]  # Store truncated raw response
        }
        
        for line in lines:
            line = line.strip()
            if line.startswith('PRIMARY_ACTION:'):
                strategy['primary_action'] = line.replace('PRIMARY_ACTION:', '').strip()
            elif line.startswith('REASON:'):
                strategy['reason'] = line.replace('REASON:', '').strip()
            elif line.startswith('ADDITIONAL_1:') or line.startswith('ADDITIONAL_2:'):
                action = line.split(':', 1)[1].strip() if ':' in line else ''
                if action:
                    strategy['additional_actions'].append(action)
            elif line.startswith('CONFIDENCE:'):
                try:
                    conf = line.replace('CONFIDENCE:', '').replace('%', '').strip()
                    strategy['confidence'] = float(conf)
                except:
                    pass
        
        # If parsing failed, use the whole result as the action
        if not strategy['primary_action']:
            strategy['primary_action'] = result[:200]
            strategy['reason'] = "AI-generated recommendation"
        
        return strategy


class RetentionStrategyEngine:
    """
    Main engine that combines ML predictions with AI-powered retention strategies
    """
    
    def __init__(self, groq_api_key: str = None):
        self.groq_api_key = groq_api_key
        self.strategies_cache = {}  # customer_id -> strategy
        self.cache_ttl = 300  # 5 minutes
        
        # Initialize agent
        if CREWAI_AVAILABLE and groq_api_key:
            self.agent = CrewAIRetentionAgent(groq_api_key)
            self.mode = 'crewai'
        else:
            self.agent = RuleBasedRetentionAgent()
            self.mode = 'rule_based'
        
        # Statistics
        self.strategies_generated = 0
        self.lock = threading.Lock()
        
        logger.info(f"🎯 RetentionStrategyEngine initialized | Mode: {self.mode}")
    
    def get_strategy_for_customer(self, customer_id: str, churn_prediction: Dict) -> Dict:
        """Get or generate retention strategy for a customer"""
        with self.lock:
            # Check cache
            cached = self.strategies_cache.get(customer_id)
            if cached:
                cache_time = datetime.fromisoformat(cached['generated_at'])
                if (datetime.now() - cache_time).seconds < self.cache_ttl:
                    return cached
            
            # Generate new strategy
            strategy = self.agent.get_strategy(churn_prediction)
            strategy['customer_id'] = customer_id
            
            # Cache it
            self.strategies_cache[customer_id] = strategy
            self.strategies_generated += 1
            
            return strategy
    
    def get_bulk_strategies(self, high_risk_customers: List[Dict]) -> List[Dict]:
        """Generate strategies for multiple high-risk customers"""
        strategies = []
        for customer in high_risk_customers:
            strategy = self.get_strategy_for_customer(
                customer['customer_id'],
                customer
            )
            strategies.append(strategy)
        return strategies
    
    def get_summary(self) -> Dict:
        """Get engine summary for dashboard"""
        return {
            'mode': self.mode,
            'is_ai_enabled': self.mode == 'crewai',
            'strategies_generated': self.strategies_generated,
            'cached_strategies': len(self.strategies_cache),
            'crewai_available': CREWAI_AVAILABLE,
            'groq_configured': bool(self.groq_api_key)
        }


# Singleton instance
_retention_engine = None

def get_retention_engine(groq_api_key: str = None) -> RetentionStrategyEngine:
    """Get or create the global retention engine instance"""
    global _retention_engine
    if _retention_engine is None:
        _retention_engine = RetentionStrategyEngine(groq_api_key)
    return _retention_engine
