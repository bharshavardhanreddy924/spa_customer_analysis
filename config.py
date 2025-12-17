"""
Configuration Module
Loads environment variables for Kafka, BigQuery, and processing settings
"""

import os
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

class Config:
    """System configuration from environment variables"""
    
    # Data Source
    CSV_FILE = 'shopping_trends.csv'
    
    # Kafka Configuration
    KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    KAFKA_TOPIC = 'shopping-events'
    KAFKA_API_KEY = os.getenv('KAFKA_API_KEY', '')
    KAFKA_API_SECRET = os.getenv('KAFKA_API_SECRET', '')
    
    # BigQuery Configuration
    GCP_PROJECT_ID = os.getenv('GCP_PROJECT_ID', 'real-time-analytics')
    GCP_DATASET = os.getenv('GCP_DATASET', 'customer_analytics')
    GCP_TABLE = os.getenv('GCP_TABLE', 'streaming_data')
    GOOGLE_APPLICATION_CREDENTIALS = os.getenv('GOOGLE_APPLICATION_CREDENTIALS', './gcp-credentials.json')
    
    # Processing Configuration
    STREAM_DELAY = float(os.getenv('STREAM_DELAY', '0.5'))  # Seconds between records
    BATCH_INTERVAL = int(os.getenv('BATCH_INTERVAL', '10'))  # Spark batch interval
    
    # Spark Configuration
    SPARK_APP_NAME = "RealTimeCustomerAnalytics"
    SPARK_MASTER = "local[*]"
    
    @classmethod
    def get_kafka_config(cls):
        """Get Kafka configuration dictionary"""
        config = {
            'bootstrap.servers': cls.KAFKA_BOOTSTRAP_SERVERS,
        }
        
        # Add authentication if using Confluent Cloud
        if cls.KAFKA_API_KEY and cls.KAFKA_API_SECRET:
            config.update({
                'security.protocol': 'SASL_SSL',
                'sasl.mechanisms': 'PLAIN',
                'sasl.username': cls.KAFKA_API_KEY,
                'sasl.password': cls.KAFKA_API_SECRET,
            })
        
        return config
    
    @classmethod
    def get_bigquery_table_id(cls):
        """Get full BigQuery table ID"""
        return f"{cls.GCP_PROJECT_ID}.{cls.GCP_DATASET}.{cls.GCP_TABLE}"
    
    @classmethod
    def validate(cls, require_gcp=False):
        """Validate configuration"""
        errors = []
        
        if not os.path.exists(cls.CSV_FILE):
            errors.append(f"CSV file not found: {cls.CSV_FILE}")
        
        # Only check GCP credentials if explicitly required
        if require_gcp and not os.path.exists(cls.GOOGLE_APPLICATION_CREDENTIALS):
            errors.append(f"GCP credentials not found: {cls.GOOGLE_APPLICATION_CREDENTIALS}")
        
        if errors:
            raise ValueError("Configuration errors:\n" + "\n".join(errors))
        
        return True
