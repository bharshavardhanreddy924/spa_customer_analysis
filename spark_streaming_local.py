"""
Spark Structured Streaming - LOCAL VERSION (No BigQuery Required!)
Module 2: Stream Processing with Local Storage

This version stores data locally as Parquet files instead of BigQuery.
Works completely offline!

Authors: Srivanth Srinivasan, Boru Harshavardhan Reddy, Niranjan Mallikarjun Sindhur
RV College of Engineering - Real-Time Customer Analytics System
"""

import os
import sys
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, to_timestamp
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType
import logging
from datetime import datetime

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

class SparkStreamProcessorLocal:
    """Spark Structured Streaming processor with local Parquet storage"""
    
    def __init__(self):
        self.spark = None
        self.kafka_bootstrap_servers = "localhost:9092"
        self.kafka_topic = "shopping-events"
        self.output_path = "./data/streaming_output"
        self.checkpoint_path = "./data/checkpoints"
        
        logger.info("=" * 70)
        logger.info("🚀 SPARK STRUCTURED STREAMING - LOCAL VERSION")
        logger.info("=" * 70)
    
    def create_spark_session(self):
        """Create Spark session with Kafka support"""
        logger.info("Creating Spark session...")
        
        try:
            self.spark = SparkSession.builder \
                .appName("CustomerAnalytics-Local") \
                .config("spark.jars.packages", 
                       "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
                .config("spark.sql.streaming.checkpointLocation", self.checkpoint_path) \
                .config("spark.sql.shuffle.partitions", "2") \
                .getOrCreate()
            
            self.spark.sparkContext.setLogLevel("WARN")
            
            logger.info("✅ Spark session created successfully!")
            return True
            
        except Exception as e:
            logger.error(f"❌ Error creating Spark session: {e}")
            return False
    
    def define_schema(self):
        """Define schema for incoming JSON data"""
        return StructType([
            StructField("event_id", IntegerType(), True),
            StructField("timestamp", StringType(), True),
            StructField("Customer ID", IntegerType(), True),
            StructField("Age", IntegerType(), True),
            StructField("Gender", StringType(), True),
            StructField("Item Purchased", StringType(), True),
            StructField("Category", StringType(), True),
            StructField("Purchase Amount (USD)", FloatType(), True),
            StructField("Location", StringType(), True),
            StructField("Size", StringType(), True),
            StructField("Color", StringType(), True),
            StructField("Season", StringType(), True),
            StructField("Review Rating", FloatType(), True),
            StructField("Subscription Status", StringType(), True),
            StructField("Payment Method", StringType(), True),
            StructField("Shipping Type", StringType(), True),
            StructField("Discount Applied", StringType(), True),
            StructField("Promo Code Used", StringType(), True),
            StructField("Previous Purchases", IntegerType(), True),
            StructField("Preferred Payment Method", StringType(), True),
            StructField("Frequency of Purchases", StringType(), True)
        ])
    
    def start_streaming(self):
        """Start Spark Structured Streaming with local Parquet output"""
        if not self.create_spark_session():
            return
        
        try:
            logger.info(f"Connecting to Kafka topic: {self.kafka_topic}")
            
            # Read from Kafka
            kafka_stream = self.spark \
                .readStream \
                .format("kafka") \
                .option("kafka.bootstrap.servers", self.kafka_bootstrap_servers) \
                .option("subscribe", self.kafka_topic) \
                .option("startingOffsets", "earliest") \
                .load()
            
            logger.info("✅ Connected to Kafka stream")
            
            # Parse JSON data
            schema = self.define_schema()
            parsed_stream = kafka_stream.select(
                from_json(col("value").cast("string"), schema).alias("data")
            ).select("data.*")
            
            # Rename columns (remove spaces and special characters)
            transformed_stream = parsed_stream \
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
            
            # Create output directory
            os.makedirs(self.output_path, exist_ok=True)
            os.makedirs(self.checkpoint_path, exist_ok=True)
            
            logger.info("⚙️  Batch interval: 10 seconds")
            logger.info(f"💾 Output path: {os.path.abspath(self.output_path)}")
            logger.info(f"📁 Storage format: Parquet (compressed)")
            logger.info("-" * 70)
            
            # Write stream to local Parquet files
            query = transformed_stream \
                .writeStream \
                .outputMode("append") \
                .format("parquet") \
                .option("path", self.output_path) \
                .option("checkpointLocation", self.checkpoint_path) \
                .trigger(processingTime="10 seconds") \
                .start()
            
            logger.info("✅ Streaming query started!")
            logger.info("📊 Waiting for data from Kafka...")
            logger.info("💡 Data will be saved to local Parquet files")
            logger.info("💡 Press Ctrl+C to stop")
            logger.info("-" * 70)
            
            # Wait for termination
            query.awaitTermination()
            
        except KeyboardInterrupt:
            logger.info("\n⚠️  Stopping streaming...")
            self.stop()
        except Exception as e:
            logger.error(f"❌ Streaming error: {e}", exc_info=True)
            self.stop()
    
    def stop(self):
        """Stop Spark session"""
        if self.spark:
            logger.info("Stopping Spark session...")
            self.spark.stop()
            logger.info("✅ Spark session stopped")

def main():
    """Main entry point"""
    processor = SparkStreamProcessorLocal()
    processor.start_streaming()

if __name__ == "__main__":
    main()
