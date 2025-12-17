"""
Module 2: Stream Processing - Apache Spark Structured Streaming
Consumes Kafka events, processes in real-time, and writes to BigQuery

Team: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur
"""

import os
os.environ['PYSPARK_SUBMIT_ARGS'] = '--packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0 pyspark-shell'

from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from google.cloud import bigquery
import logging
from config import Config

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


class SparkStreamProcessor:
    """Apache Spark Structured Streaming processor"""
    
    def __init__(self):
        """Initialize Spark session"""
        self.spark = None
        self.bigquery_client = None
        
    def create_spark_session(self):
        """Create Spark session with Kafka integration"""
        try:
            logger.info("Creating Spark session...")
            
            self.spark = SparkSession.builder \
                .appName(Config.SPARK_APP_NAME) \
                .master(Config.SPARK_MASTER) \
                .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
                .config("spark.sql.streaming.checkpointLocation", "./checkpoints") \
                .getOrCreate()
            
            # Set log level
            self.spark.sparkContext.setLogLevel("WARN")
            
            logger.info("✅ Spark session created successfully!")
            return True
            
        except Exception as e:
            logger.error(f"❌ Failed to create Spark session: {e}")
            return False
    
    def define_schema(self):
        """Define schema for incoming JSON events"""
        return StructType([
            StructField("event_id", IntegerType(), True),
            StructField("timestamp", StringType(), True),
            StructField("Customer ID", IntegerType(), True),
            StructField("Age", IntegerType(), True),
            StructField("Gender", StringType(), True),
            StructField("Item Purchased", StringType(), True),
            StructField("Category", StringType(), True),
            StructField("Purchase Amount (USD)", DoubleType(), True),
            StructField("Location", StringType(), True),
            StructField("Size", StringType(), True),
            StructField("Color", StringType(), True),
            StructField("Season", StringType(), True),
            StructField("Review Rating", DoubleType(), True),
            StructField("Subscription Status", StringType(), True),
            StructField("Payment Method", StringType(), True),
            StructField("Shipping Type", StringType(), True),
            StructField("Discount Applied", StringType(), True),
            StructField("Promo Code Used", StringType(), True),
            StructField("Previous Purchases", IntegerType(), True),
            StructField("Preferred Payment Method", StringType(), True),
            StructField("Frequency of Purchases", StringType(), True)
        ])
    
    def read_kafka_stream(self):
        """Read streaming data from Kafka"""
        try:
            logger.info(f"Connecting to Kafka topic: {Config.KAFKA_TOPIC}")
            
            # Configure Kafka source
            kafka_options = {
                "kafka.bootstrap.servers": Config.KAFKA_BOOTSTRAP_SERVERS,
                "subscribe": Config.KAFKA_TOPIC,
                "startingOffsets": "earliest",
                "failOnDataLoss": "false"
            }
            
            # Add SASL authentication if needed
            if Config.KAFKA_API_KEY and Config.KAFKA_API_SECRET:
                kafka_options.update({
                    "kafka.security.protocol": "SASL_SSL",
                    "kafka.sasl.mechanism": "PLAIN",
                    "kafka.sasl.jaas.config": f'org.apache.kafka.common.security.plain.PlainLoginModule required username="{Config.KAFKA_API_KEY}" password="{Config.KAFKA_API_SECRET}";'
                })
            
            # Read from Kafka
            df = self.spark.readStream \
                .format("kafka") \
                .options(**kafka_options) \
                .load()
            
            logger.info("✅ Connected to Kafka stream")
            return df
            
        except Exception as e:
            logger.error(f"❌ Error reading Kafka stream: {e}")
            return None
    
    def process_stream(self, df):
        """Process and transform streaming data"""
        try:
            logger.info("Processing stream...")
            
            schema = self.define_schema()
            
            # Parse JSON from Kafka value
            parsed_df = df.select(
                from_json(col("value").cast("string"), schema).alias("data")
            ).select("data.*")
            
            # Clean and transform
            processed_df = parsed_df \
                .withColumnRenamed("Customer ID", "customer_id") \
                .withColumnRenamed("Age", "age") \
                .withColumnRenamed("Gender", "gender") \
                .withColumnRenamed("Item Purchased", "item_purchased") \
                .withColumnRenamed("Category", "category") \
                .withColumnRenamed("Purchase Amount (USD)", "purchase_amount") \
                .withColumnRenamed("Location", "location") \
                .withColumnRenamed("Size", "size") \
                .withColumnRenamed("Color", "color") \
                .withColumnRenamed("Season", "season") \
                .withColumnRenamed("Review Rating", "review_rating") \
                .withColumnRenamed("Subscription Status", "subscription_status") \
                .withColumnRenamed("Payment Method", "payment_method") \
                .withColumnRenamed("Shipping Type", "shipping_type") \
                .withColumnRenamed("Discount Applied", "discount_applied") \
                .withColumnRenamed("Promo Code Used", "promo_code_used") \
                .withColumnRenamed("Previous Purchases", "previous_purchases") \
                .withColumnRenamed("Preferred Payment Method", "preferred_payment_method") \
                .withColumnRenamed("Frequency of Purchases", "frequency_of_purchases") \
                .withColumn("timestamp", to_timestamp(col("timestamp")))
            
            logger.info("✅ Stream processing configured")
            return processed_df
            
        except Exception as e:
            logger.error(f"❌ Error processing stream: {e}")
            return None
    
    def write_to_bigquery(self, batch_df, batch_id):
        """Write batch to BigQuery"""
        try:
            if batch_df.count() == 0:
                logger.info(f"Batch {batch_id}: No data to write")
                return
            
            logger.info(f"📊 Batch {batch_id}: Processing {batch_df.count()} records")
            
            # Convert to pandas for BigQuery insertion
            pandas_df = batch_df.toPandas()
            
            # Initialize BigQuery client
            if not self.bigquery_client:
                self.bigquery_client = bigquery.Client(
                    project=Config.GCP_PROJECT_ID,
                    credentials=None  # Uses GOOGLE_APPLICATION_CREDENTIALS env var
                )
            
            # Get table reference
            table_id = Config.get_bigquery_table_id()
            
            # Insert rows
            errors = self.bigquery_client.insert_rows_from_dataframe(
                self.bigquery_client.get_table(table_id),
                pandas_df
            )
            
            if errors:
                logger.error(f"❌ BigQuery insertion errors: {errors}")
            else:
                logger.info(f"✅ Batch {batch_id}: Successfully written {len(pandas_df)} records to BigQuery")
            
        except Exception as e:
            logger.error(f"❌ Error writing batch {batch_id} to BigQuery: {e}")
    
    def start_streaming(self):
        """Start Spark Structured Streaming"""
        logger.info("=" * 70)
        logger.info("🚀 STARTING SPARK STRUCTURED STREAMING - Module 2: Stream Processing")
        logger.info("=" * 70)
        
        # Validate configuration
        try:
            Config.validate()
        except ValueError as e:
            logger.error(f"❌ Configuration error: {e}")
            return
        
        # Set GCP credentials
        os.environ['GOOGLE_APPLICATION_CREDENTIALS'] = Config.GOOGLE_APPLICATION_CREDENTIALS
        
        # Create Spark session
        if not self.create_spark_session():
            logger.error("❌ Cannot proceed without Spark session")
            return
        
        # Read Kafka stream
        kafka_df = self.read_kafka_stream()
        if kafka_df is None:
            logger.error("❌ Cannot proceed without Kafka stream")
            return
        
        # Process stream
        processed_df = self.process_stream(kafka_df)
        if processed_df is None:
            logger.error("❌ Cannot proceed without processed stream")
            return
        
        logger.info(f"⚙️  Batch interval: {Config.BATCH_INTERVAL} seconds")
        logger.info(f"💾 Target: BigQuery table {Config.get_bigquery_table_id()}")
        logger.info("-" * 70)
        
        try:
            # Write stream to BigQuery using foreachBatch
            query = processed_df.writeStream \
                .foreachBatch(self.write_to_bigquery) \
                .trigger(processingTime=f"{Config.BATCH_INTERVAL} seconds") \
                .option("checkpointLocation", "./checkpoints") \
                .start()
            
            logger.info("✅ Streaming query started!")
            logger.info("📊 Waiting for data from Kafka...")
            logger.info("💡 Press Ctrl+C to stop")
            logger.info("-" * 70)
            
            # Wait for termination
            query.awaitTermination()
            
        except KeyboardInterrupt:
            logger.info("\n⚠️  Streaming interrupted by user")
        except Exception as e:
            logger.error(f"❌ Streaming error: {e}")
        finally:
            if self.spark:
                self.spark.stop()
                logger.info("🔒 Spark session stopped")


def main():
    """Main entry point"""
    processor = SparkStreamProcessor()
    processor.start_streaming()


if __name__ == '__main__':
    main()
