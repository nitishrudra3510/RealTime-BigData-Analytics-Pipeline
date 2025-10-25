#!/usr/bin/env python3
"""
Spark Streaming Consumer for Real-Time Big Data Analytics Pipeline
Consumes retail transaction data from Kafka and processes in real-time
"""

import json
import logging
import os
import sys
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.streaming import StreamingContext
from pyspark.sql.streaming import DataStreamWriter
import yaml

# Add project root to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('../logs/spark_streaming_logs.txt'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class RetailSparkStreamingConsumer:
    """Spark Streaming consumer for retail transaction data"""
    
    def __init__(self, config_path='../configs/spark_config.yaml'):
        """Initialize Spark streaming consumer"""
        self.config = self._load_config(config_path)
        self.spark = None
        self.kafka_config = self._load_kafka_config()
        
    def _load_config(self, config_path):
        """Load Spark configuration from YAML file"""
        try:
            with open(config_path, 'r') as f:
                config = yaml.safe_load(f)
            logger.info(f"Loaded Spark configuration from {config_path}")
            return config
        except Exception as e:
            logger.error(f"Error loading config: {e}")
            # Default configuration
            return {
                "spark": {
                    "master": "local[*]",
                    "appName": "RealTimeBigDataPipeline",
                    "memory": "4g"
                }
            }
    
    def _load_kafka_config(self):
        """Load Kafka configuration"""
        try:
            with open('../configs/kafka_config.json', 'r') as f:
                kafka_config = json.load(f)
            return kafka_config
        except Exception as e:
            logger.error(f"Error loading Kafka config: {e}")
            return {
                "bootstrap_servers": "localhost:9092",
                "topic_name": "retail_transactions",
                "group_id": "spark-streaming-group"
            }
    
    def _create_spark_session(self):
        """Create Spark session with configuration"""
        try:
            spark_config = self.config['spark']
            
            spark = SparkSession.builder \
                .appName(spark_config['appName']) \
                .master(spark_config['master']) \
                .config("spark.sql.adaptive.enabled", "true") \
                .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
                .config("spark.sql.adaptive.skewJoin.enabled", "true") \
                .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
                .config("spark.sql.execution.arrow.pyspark.enabled", "true") \
                .config("spark.sql.streaming.checkpointLocation", "../checkpoints/") \
                .getOrCreate()
            
            # Set log level
            spark.sparkContext.setLogLevel("WARN")
            
            self.spark = spark
            logger.info("Spark session created successfully")
            return True
            
        except Exception as e:
            logger.error(f"Error creating Spark session: {e}")
            return False
    
    def _define_schema(self):
        """Define schema for retail transaction data"""
        schema = StructType([
            StructField("CustomerID", StringType(), True),
            StructField("Product", StringType(), True),
            StructField("Category", StringType(), True),
            StructField("Quantity", IntegerType(), True),
            StructField("Price", DoubleType(), True),
            StructField("Country", StringType(), True),
            StructField("InvoiceDate", StringType(), True),
            StructField("PaymentMode", StringType(), True),
            StructField("Rating", DoubleType(), True),
            StructField("Status", StringType(), True),
            StructField("Timestamp", StringType(), True),
            StructField("MessageID", StringType(), True)
        ])
        return schema
    
    def _create_kafka_stream(self):
        """Create Kafka streaming DataFrame"""
        try:
            kafka_options = {
                "kafka.bootstrap.servers": self.kafka_config['bootstrap_servers'],
                "subscribe": self.kafka_config['topic_name'],
                "startingOffsets": "earliest",
                "failOnDataLoss": "false",
                "kafka.group.id": self.kafka_config['group_id'],
                "kafka.auto.offset.reset": "earliest",
                "kafka.enable.auto.commit": "true",
                "kafka.session.timeout.ms": "30000",
                "kafka.heartbeat.interval.ms": "10000",
                "max.poll.records": "500"
            }
            
            # Read from Kafka
            kafka_df = self.spark \
                .readStream \
                .format("kafka") \
                .options(**kafka_options) \
                .load()
            
            logger.info("Kafka stream created successfully")
            return kafka_df
            
        except Exception as e:
            logger.error(f"Error creating Kafka stream: {e}")
            return None
    
    def _parse_kafka_messages(self, kafka_df):
        """Parse Kafka messages and convert to structured data"""
        try:
            # Define schema
            schema = self._define_schema()
            
            # Parse JSON messages
            parsed_df = kafka_df.select(
                col("key").cast("string"),
                col("value").cast("string"),
                col("timestamp"),
                col("partition"),
                col("offset")
            ).select(
                col("key"),
                from_json(col("value"), schema).alias("data"),
                col("timestamp"),
                col("partition"),
                col("offset")
            ).select(
                col("key"),
                col("data.*"),
                col("timestamp").alias("kafka_timestamp"),
                col("partition"),
                col("offset")
            )
            
            # Add processing timestamp
            processed_df = parsed_df.withColumn(
                "processing_timestamp", 
                current_timestamp()
            )
            
            logger.info("Kafka messages parsed successfully")
            return processed_df
            
        except Exception as e:
            logger.error(f"Error parsing Kafka messages: {e}")
            return None
    
    def _create_aggregations(self, df):
        """Create real-time aggregations"""
        try:
            # Real-time aggregations
            aggregations = df.groupBy(
                window(col("processing_timestamp"), "1 minute", "30 seconds"),
                col("Category"),
                col("Country")
            ).agg(
                count("*").alias("transaction_count"),
                sum("Quantity").alias("total_quantity"),
                sum(col("Quantity") * col("Price")).alias("total_revenue"),
                avg("Rating").alias("avg_rating"),
                countDistinct("CustomerID").alias("unique_customers")
            ).withColumn(
                "window_start", col("window.start")
            ).withColumn(
                "window_end", col("window.end")
            )
            
            return aggregations
            
        except Exception as e:
            logger.error(f"Error creating aggregations: {e}")
            return None
    
    def _write_to_console(self, df, query_name="console_output"):
        """Write streaming data to console"""
        try:
            query = df.writeStream \
                .outputMode("update") \
                .format("console") \
                .option("truncate", "false") \
                .option("numRows", 20) \
                .trigger(processingTime="10 seconds") \
                .queryName(query_name) \
                .start()
            
            logger.info(f"Console output query '{query_name}' started")
            return query
            
        except Exception as e:
            logger.error(f"Error writing to console: {e}")
            return None
    
    def _write_to_parquet(self, df, output_path="../results/stream_output/"):
        """Write streaming data to Parquet files"""
        try:
            query = df.writeStream \
                .outputMode("append") \
                .format("parquet") \
                .option("path", output_path) \
                .option("checkpointLocation", "../checkpoints/parquet_checkpoint/") \
                .trigger(processingTime="30 seconds") \
                .queryName("parquet_output") \
                .start()
            
            logger.info(f"Parquet output query started - writing to {output_path}")
            return query
            
        except Exception as e:
            logger.error(f"Error writing to Parquet: {e}")
            return None
    
    def start_streaming(self):
        """Start Spark streaming consumer"""
        logger.info("Starting Spark streaming consumer...")
        
        # Create Spark session
        if not self._create_spark_session():
            logger.error("Failed to create Spark session")
            return False
        
        try:
            # Create Kafka stream
            kafka_df = self._create_kafka_stream()
            if kafka_df is None:
                logger.error("Failed to create Kafka stream")
                return False
            
            # Parse messages
            parsed_df = self._parse_kafka_messages(kafka_df)
            if parsed_df is None:
                logger.error("Failed to parse Kafka messages")
                return False
            
            # Create aggregations
            aggregated_df = self._create_aggregations(parsed_df)
            if aggregated_df is None:
                logger.error("Failed to create aggregations")
                return False
            
            # Start console output
            console_query = self._write_to_console(parsed_df, "raw_data_console")
            if console_query is None:
                logger.error("Failed to start console output")
                return False
            
            # Start aggregation console output
            agg_console_query = self._write_to_console(aggregated_df, "aggregated_data_console")
            if agg_console_query is None:
                logger.error("Failed to start aggregation console output")
                return False
            
            # Start Parquet output
            parquet_query = self._write_to_parquet(parsed_df)
            if parquet_query is None:
                logger.error("Failed to start Parquet output")
                return False
            
            logger.info("All streaming queries started successfully")
            logger.info("Press Ctrl+C to stop streaming...")
            
            # Wait for termination
            try:
                console_query.awaitTermination()
                agg_console_query.awaitTermination()
                parquet_query.awaitTermination()
            except KeyboardInterrupt:
                logger.info("Streaming interrupted by user")
                console_query.stop()
                agg_console_query.stop()
                parquet_query.stop()
            
            return True
            
        except Exception as e:
            logger.error(f"Error during streaming: {e}")
            return False
        finally:
            self._close_spark_session()
    
    def _close_spark_session(self):
        """Close Spark session"""
        if self.spark:
            try:
                self.spark.stop()
                logger.info("Spark session closed successfully")
            except Exception as e:
                logger.error(f"Error closing Spark session: {e}")

def main():
    """Main function to run the Spark streaming consumer"""
    logger.info("=" * 60)
    logger.info("SPARK STREAMING CONSUMER - Real-Time Big Data Pipeline")
    logger.info("=" * 60)
    
    # Create consumer instance
    consumer = RetailSparkStreamingConsumer()
    
    # Start streaming
    success = consumer.start_streaming()
    
    if success:
        logger.info("✅ Spark streaming consumer completed successfully")
    else:
        logger.error("❌ Spark streaming consumer failed")
        sys.exit(1)

if __name__ == "__main__":
    main()
