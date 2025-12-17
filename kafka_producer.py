"""
Module 1: Data Ingestion - Kafka Producer
Streams customer transaction data to Apache Kafka in real-time

Team: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur
"""

import pandas as pd
import json
import time
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError
import logging
from config import Config

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class ShoppingDataProducer:
    """Real Kafka Producer for streaming customer data"""
    
    def __init__(self):
        """Initialize Kafka producer"""
        self.config = Config()
        self.producer = None
        self.df = None
        self.records_sent = 0
        
    def connect(self):
        """Connect to Kafka broker"""
        try:
            logger.info("Connecting to Kafka...")
            logger.info(f"Bootstrap servers: {Config.KAFKA_BOOTSTRAP_SERVERS}")
            
            # Configure producer
            producer_config = {
                'bootstrap_servers': Config.KAFKA_BOOTSTRAP_SERVERS.split(','),
                'value_serializer': lambda v: json.dumps(v).encode('utf-8'),
                'key_serializer': lambda k: k.encode('utf-8') if k else None,
                'acks': 'all',  # Wait for all replicas
                'retries': 3,
            }
            
            # Add SASL authentication if using Confluent Cloud
            if Config.KAFKA_API_KEY and Config.KAFKA_API_SECRET:
                producer_config.update({
                    'security_protocol': 'SASL_SSL',
                    'sasl_mechanism': 'PLAIN',
                    'sasl_plain_username': Config.KAFKA_API_KEY,
                    'sasl_plain_password': Config.KAFKA_API_SECRET,
                })
                logger.info("Using SASL_SSL authentication")
            
            self.producer = KafkaProducer(**producer_config)
            logger.info("✅ Connected to Kafka successfully!")
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to connect to Kafka: {e}")
            return False
    
    def load_data(self):
        """Load CSV data"""
        try:
            self.df = pd.read_csv(Config.CSV_FILE)
            logger.info(f"✅ Loaded {len(self.df)} records from {Config.CSV_FILE}")
            return True
        except Exception as e:
            logger.error(f"❌ Error loading data: {e}")
            return False
    
    def send_event(self, record):
        """Send single event to Kafka"""
        try:
            # Add metadata
            event = record.copy()
            event['timestamp'] = datetime.now().isoformat()
            event['event_id'] = self.records_sent + 1
            
            # Send to Kafka
            future = self.producer.send(
                Config.KAFKA_TOPIC,
                key=str(event['event_id']),
                value=event
            )
            
            # Wait for confirmation (blocking)
            record_metadata = future.get(timeout=10)
            
            self.records_sent += 1
            
            if self.records_sent % 10 == 0:
                logger.info(f"📤 Streamed {self.records_sent} records to topic '{Config.KAFKA_TOPIC}'")
                logger.info(f"   Partition: {record_metadata.partition}, Offset: {record_metadata.offset}")
            
            return True
            
        except KafkaError as e:
            logger.error(f"❌ Kafka error: {e}")
            return False
        except Exception as e:
            logger.error(f"❌ Error sending event: {e}")
            return False
    
    def start_streaming(self):
        """Start streaming data to Kafka"""
        logger.info("=" * 70)
        logger.info("🚀 STARTING KAFKA PRODUCER - Module 1: Data Ingestion")
        logger.info("=" * 70)
        
        # Validate configuration (GCP not required for producer)
        try:
            Config.validate(require_gcp=False)
        except ValueError as e:
            logger.error(f"❌ Configuration error: {e}")
            return
        
        # Connect to Kafka
        if not self.connect():
            logger.error("❌ Cannot proceed without Kafka connection")
            return
        
        # Load data
        if not self.load_data():
            logger.error("❌ Cannot proceed without data")
            return
        
        logger.info(f"⚙️  Stream delay: {Config.STREAM_DELAY} seconds between records")
        logger.info(f"📊 Starting to stream {len(self.df)} records...")
        logger.info("-" * 70)
        
        try:
            # Stream each record
            for idx, row in self.df.iterrows():
                record = row.to_dict()
                
                # Send event
                if self.send_event(record):
                    # Delay before next record
                    time.sleep(Config.STREAM_DELAY)
                else:
                    logger.warning(f"⚠️  Failed to send record {idx}")
            
            # Flush remaining messages
            self.producer.flush()
            
            logger.info("=" * 70)
            logger.info(f"✅ STREAMING COMPLETE!")
            logger.info(f"📊 Total records sent: {self.records_sent}")
            logger.info("=" * 70)
            
        except KeyboardInterrupt:
            logger.info("\n⚠️  Streaming interrupted by user")
        except Exception as e:
            logger.error(f"❌ Streaming error: {e}")
        finally:
            if self.producer:
                self.producer.close()
                logger.info("🔒 Kafka producer closed")


def main():
    """Main entry point"""
    producer = ShoppingDataProducer()
    producer.start_streaming()


if __name__ == '__main__':
    main()
