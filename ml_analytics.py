"""
Machine Learning Analytics Module
Churn Prediction with Logistic Regression (Retrains every 500 data points)
Customer Segmentation, CLV Analysis, Anomaly Detection

Authors: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur
"""

import pandas as pd
import numpy as np
import logging
from collections import defaultdict, deque
from sklearn.preprocessing import StandardScaler, LabelEncoder
from sklearn.linear_model import LogisticRegression
from sklearn.ensemble import IsolationForest
from sklearn.decomposition import PCA
import warnings
warnings.filterwarnings('ignore')

logger = logging.getLogger(__name__)

class ChurnPredictor:
    """
    Logistic Regression-based Churn Predictor
    Retrains model every 500 data points for continuous learning
    """
    
    def __init__(self, retrain_interval=500):
        self.retrain_interval = retrain_interval
        self.data_count = 0
        self.model = None
        self.scaler = StandardScaler()
        self.is_trained = False
        self.training_data = []
        self.customer_metrics = defaultdict(lambda: {
            'purchases': 0,
            'total_spent': 0,
            'avg_rating': 0,
            'ratings': [],
            'last_purchase': 0,
            'days_since_purchase': 0,
            'discount_usage': 0,
            'churn_risk': 'Unknown'
        })
        
        logger.info("🤖 Churn Predictor initialized (Retrain interval: {} records)".format(retrain_interval))
    
    def extract_features(self, customer_id, metrics):
        """Extract features for churn prediction"""
        try:
            purchases = metrics.get('purchases', 1)
            total_spent = metrics.get('total_spent', 0)
            avg_rating = metrics.get('avg_rating', 3.0)
            days_since = metrics.get('days_since_purchase', 0)
            discount_usage = metrics.get('discount_usage', 0)
            
            # Prevent division by zero
            if purchases == 0:
                purchases = 1
            
            features = {
                'purchase_frequency': purchases,
                'total_spent': float(total_spent),
                'avg_rating': float(avg_rating),
                'days_inactive': float(days_since),
                'discount_sensitivity': float(discount_usage) / max(purchases, 1),
                'avg_purchase_value': float(total_spent) / max(purchases, 1)
            }
            
            return features
        except Exception as e:
            logger.error(f"Error extracting features: {e}")
            return None
    
    def update(self, event):
        """Update with new transaction data"""
        try:
            customer_id = event.get('Customer ID', 0)
            purchase_amount = float(event.get('Purchase Amount (USD)', 0))
            rating = float(event.get('Review Rating', 3.0))
            discount_applied = 1 if event.get('Discount Applied', 'No') == 'Yes' else 0
            
            # Update customer metrics
            metrics = self.customer_metrics[customer_id]
            metrics['purchases'] += 1
            metrics['total_spent'] += purchase_amount
            metrics['ratings'].append(rating)
            metrics['avg_rating'] = np.mean(metrics['ratings']) if metrics['ratings'] else 3.0
            metrics['last_purchase'] = self.data_count
            metrics['days_since_purchase'] = 0
            metrics['discount_usage'] += discount_applied
            
            self.data_count += 1
            
            # Retrain every 500 records
            if self.data_count % self.retrain_interval == 0:
                self._train_model()
            
            # Predict churn for this customer
            if self.is_trained:
                self._predict_churn(customer_id)
                
        except Exception as e:
            logger.error(f"Error in churn predictor update: {e}")
    
    def _train_model(self):
        """Train logistic regression model on collected data"""
        try:
            if len(self.customer_metrics) < 10:  # Need minimum samples
                return
            
            X = []
            y = []
            
            for customer_id, metrics in self.customer_metrics.items():
                if metrics['purchases'] > 0:
                    features = self.extract_features(customer_id, metrics)
                    if features:
                        feature_values = [
                            features['purchase_frequency'],
                            features['total_spent'],
                            features['avg_rating'],
                            features['days_inactive'],
                            features['discount_sensitivity'],
                            features['avg_purchase_value']
                        ]
                        X.append(feature_values)
                        
                        # Simple churn label: low rating + low frequency = churn risk
                        churn_score = (
                            (1 - (features['avg_rating'] / 5.0)) * 0.3 +
                            (1 - min(features['purchase_frequency'] / 10.0, 1.0)) * 0.4 +
                            min(features['days_inactive'] / 30.0, 1.0) * 0.3
                        )
                        y.append(1 if churn_score > 0.5 else 0)
            
            if len(X) > 5:
                X = np.array(X)
                y = np.array(y)
                
                # Scale features
                X_scaled = self.scaler.fit_transform(X)
                
                # Train logistic regression
                self.model = LogisticRegression(max_iter=100, random_state=42)
                self.model.fit(X_scaled, y)
                
                self.is_trained = True
                
                # Log training metrics
                train_accuracy = self.model.score(X_scaled, y)
                logger.info(f"🤖 Churn Model Trained | Data Points: {self.data_count} | Accuracy: {train_accuracy:.2%}")
                
        except Exception as e:
            logger.error(f"Error training churn model: {e}")
    
    def _predict_churn(self, customer_id):
        """Predict churn for a customer"""
        try:
            if not self.is_trained or customer_id not in self.customer_metrics:
                return
            
            metrics = self.customer_metrics[customer_id]
            features = self.extract_features(customer_id, metrics)
            
            if features:
                feature_values = np.array([
                    features['purchase_frequency'],
                    features['total_spent'],
                    features['avg_rating'],
                    features['days_inactive'],
                    features['discount_sensitivity'],
                    features['avg_purchase_value']
                ]).reshape(1, -1)
                
                X_scaled = self.scaler.transform(feature_values)
                churn_prob = self.model.predict_proba(X_scaled)[0][1]
                
                # Assign risk level
                if churn_prob > 0.7:
                    metrics['churn_risk'] = 'High'
                elif churn_prob > 0.4:
                    metrics['churn_risk'] = 'Medium'
                else:
                    metrics['churn_risk'] = 'Low'
                    
        except Exception as e:
            logger.error(f"Error predicting churn: {e}")
    
    def get_churn_summary(self):
        """Get churn analysis summary"""
        try:
            if not self.is_trained:
                return {
                    'status': 'Training',
                    'samples_collected': self.data_count,
                    'samples_needed': self.retrain_interval,
                    'progress': int((self.data_count / self.retrain_interval) * 100) if self.data_count < self.retrain_interval else 100,
                    'total_customers': len(self.customer_metrics),
                    'churn_distribution': {'Low': 0, 'Medium': 0, 'High': 0}
                }
            
            # Count churn risks
            churn_dist = {'Low': 0, 'Medium': 0, 'High': 0}
            for metrics in self.customer_metrics.values():
                risk = metrics.get('churn_risk', 'Unknown')
                if risk in churn_dist:
                    churn_dist[risk] += 1
            
            high_risk_customers = [
                {
                    'customer_id': cid,
                    'risk': metrics['churn_risk'],
                    'purchases': metrics['purchases'],
                    'avg_rating': round(metrics['avg_rating'], 2),
                    'total_spent': round(metrics['total_spent'], 2)
                }
                for cid, metrics in list(self.customer_metrics.items())[-10:]
                if metrics['churn_risk'] == 'High'
            ]
            
            return {
                'status': 'Active',
                'total_customers_analyzed': len(self.customer_metrics),
                'model_data_points': self.data_count,
                'last_retrain': self.data_count - (self.data_count % self.retrain_interval),
                'churn_distribution': churn_dist,
                'high_risk_customers': high_risk_customers,
                'is_trained': self.is_trained
            }
            
        except Exception as e:
            logger.error(f"Error getting churn summary: {e}")
            return {'status': 'Error', 'error': str(e)}
    
    def get_customer_churn_risk(self, customer_id):
        """Get churn risk for specific customer"""
        if customer_id in self.customer_metrics:
            metrics = self.customer_metrics[customer_id]
            return {
                'customer_id': customer_id,
                'risk': metrics['churn_risk'],
                'purchases': metrics['purchases'],
                'avg_rating': round(metrics['avg_rating'], 2),
                'total_spent': round(metrics['total_spent'], 2),
                'discount_usage': metrics['discount_usage']
            }
        return None


class AnomalyDetector:
    """Detect anomalous transactions using Isolation Forest"""
    
    def __init__(self):
        self.model = None
        self.data = []
        self.anomalies = []
        self.is_trained = False
        
        logger.info("🔍 Anomaly Detector initialized")
    
    def update(self, event):
        """Add transaction for anomaly detection"""
        try:
            purchase_amount = float(event.get('Purchase Amount (USD)', 0))
            rating = float(event.get('Review Rating', 3.0))
            
            # Create feature vector
            features = [purchase_amount, rating]
            self.data.append(features)
            
            # Retrain periodically
            if len(self.data) >= 50 and len(self.data) % 100 == 0:
                self._train_model()
                
        except Exception as e:
            logger.error(f"Error in anomaly detector: {e}")
    
    def _train_model(self):
        """Train isolation forest"""
        try:
            if len(self.data) > 10:
                X = np.array(self.data[-500:])  # Use last 500 records
                self.model = IsolationForest(contamination=0.05, random_state=42)
                predictions = self.model.fit_predict(X)
                
                # Track anomalies
                self.anomalies = np.where(predictions == -1)[0].tolist()
                self.is_trained = True
                
                logger.info(f"🔍 Anomaly Model Trained | Total Anomalies: {len(self.anomalies)}")
                
        except Exception as e:
            logger.error(f"Error training anomaly model: {e}")
    
    def get_anomaly_count(self):
        """Get count of detected anomalies"""
        return len(self.anomalies) if self.is_trained else 0


class MLCustomerAnalytics:
    """Main ML Analytics Engine combining all models"""
    
    def __init__(self):
        self.churn_predictor = ChurnPredictor(retrain_interval=500)
        self.anomaly_detector = AnomalyDetector()
        self.data_count = 0
        
        logger.info("🤖 ML Customer Analytics Engine initialized")
        logger.info("   ├─ Churn Prediction: Logistic Regression (retrain every 500 records)")
        logger.info("   ├─ Anomaly Detection: Isolation Forest")
        logger.info("   └─ Real-time feature extraction and analysis")
    
    def update(self, event):
        """Update all ML models with new event"""
        self.churn_predictor.update(event)
        self.anomaly_detector.update(event)
        self.data_count += 1
    
    def get_ml_summary(self):
        """Get comprehensive ML summary"""
        churn_summary = self.churn_predictor.get_churn_summary()
        
        return {
            'status': 'Active' if self.churn_predictor.is_trained else 'Training',
            'data_points_processed': self.data_count,
            'churn_analysis': churn_summary,
            'anomaly_detection': {
                'total_detected': self.anomaly_detector.get_anomaly_count(),
                'is_trained': self.anomaly_detector.is_trained
            }
        }


class RealTimeSentimentAnalyzer:
    """Real-time sentiment analysis from ratings"""
    
    def __init__(self):
        self.ratings = deque(maxlen=100)
        self.category_sentiment = defaultdict(lambda: {'scores': [], 'count': 0})
        self.segment_sentiment = defaultdict(lambda: {'scores': [], 'count': 0})
        self.sentiment_history = deque(maxlen=50)
        
        logger.info("💬 Real-Time Sentiment Analyzer initialized")
    
    def analyze(self, rating, category, segment=None):
        """Analyze sentiment for a transaction"""
        try:
            self.ratings.append(rating)
            
            # Category sentiment
            self.category_sentiment[category]['scores'].append(rating)
            self.category_sentiment[category]['count'] += 1
            
            # Segment sentiment
            if segment:
                self.segment_sentiment[segment]['scores'].append(rating)
                self.segment_sentiment[segment]['count'] += 1
            
            # History tracking
            avg_sentiment = np.mean(list(self.ratings)) if self.ratings else 3.0
            self.sentiment_history.append({
                'timestamp': pd.Timestamp.now().isoformat(),
                'avg_sentiment': avg_sentiment
            })
            
        except Exception as e:
            logger.error(f"Error in sentiment analysis: {e}")
    
    def get_summary(self):
        """Get sentiment summary"""
        if not self.ratings:
            return {'status': 'No data'}
        
        avg_rating = np.mean(list(self.ratings))
        positive = sum(1 for r in self.ratings if r >= 4)
        negative = sum(1 for r in self.ratings if r <= 2)
        
        sentiment_map = {
            5: 'Excellent 😍',
            4: 'Good 😊',
            3: 'Neutral 😐',
            2: 'Poor 😕',
            1: 'Bad 😞'
        }
        
        return {
            'status': 'Active',
            'overall_sentiment': round(avg_rating, 2),
            'sentiment_label': sentiment_map.get(int(avg_rating), 'Neutral 😐'),
            'positive_ratio': int((positive / len(self.ratings)) * 100),
            'negative_ratio': int((negative / len(self.ratings)) * 100),
            'total_analyzed': len(self.ratings),
            'category_sentiment': {
                cat: {
                    'avg_score': round(np.mean(data['scores']), 2),
                    'label': sentiment_map.get(int(np.mean(data['scores'])), 'Neutral 😐'),
                    'count': data['count']
                }
                for cat, data in self.category_sentiment.items()
            },
            'trend': [
                {'timestamp': h['timestamp'], 'avg_sentiment': round(h['avg_sentiment'], 2)}
                for h in list(self.sentiment_history)[-10:]
            ]
        }


class CustomerBehaviorPredictor:
    """Predict customer behavior patterns"""
    
    def __init__(self):
        self.category_transitions = defaultdict(lambda: defaultdict(int))
        self.customer_categories = defaultdict(list)
        self.discount_impact = {'with': [], 'without': []}
        
        logger.info("📊 Customer Behavior Predictor initialized")
    
    def update(self, customer_id, category, purchase_amount, discount_applied):
        """Track behavior patterns"""
        try:
            # Category transitions
            if customer_id in self.customer_categories:
                last_category = self.customer_categories[customer_id][-1]
                if last_category != category:
                    self.category_transitions[last_category][category] += 1
            
            self.customer_categories[customer_id].append(category)
            
            # Discount sensitivity
            if discount_applied:
                self.discount_impact['with'].append(purchase_amount)
            else:
                self.discount_impact['without'].append(purchase_amount)
                
        except Exception as e:
            logger.error(f"Error updating behavior predictor: {e}")
    
    def get_category_transition_matrix(self):
        """Get category transition probabilities"""
        transitions = []
        
        for from_cat, to_cats in self.category_transitions.items():
            total = sum(to_cats.values())
            for to_cat, count in to_cats.items():
                if count > 0:
                    transitions.append({
                        'from': from_cat,
                        'to': to_cat,
                        'probability': int((count / total) * 100) if total > 0 else 0,
                        'count': count
                    })
        
        return sorted(transitions, key=lambda x: x['count'], reverse=True)[:10]
