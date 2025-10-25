#!/usr/bin/env python3
"""
Kafka Producer for Real-Time Big Data Analytics Pipeline
Streams retail transaction data from CSV to Kafka topic
"""

import json
import time
import logging
import pandas as pd
from datetime import datetime
from kafka import KafkaProducer
from kafka.errors import KafkaError
import yaml
import os
import sys

# Add project root to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('../logs/kafka_logs.txt'),
        logging.StreamHandler()
    ]
)

logger = logging.getLogger(__name__)

class RetailKafkaProducer:
    """Kafka Producer for retail transaction data streaming"""
    
    def __init__(self, config_path='../configs/kafka_config.json'):
        """Initialize Kafka producer with configuration"""
        self.config = self._load_config(config_path)
        self.producer = None
        self.data_path = '../data/online_retail_full_dataset.csv'
        
    def _load_config(self, config_path):
        """Load Kafka configuration from JSON file"""
        try:
            with open(config_path, 'r') as f:
                config = json.load(f)
            logger.info(f"Loaded Kafka configuration from {config_path}")
            return config
        except Exception as e:
            logger.error(f"Error loading config: {e}")
            # Default configuration
            return {
                "bootstrap_servers": "localhost:9092",
                "topic_name": "retail_transactions",
                "batch_interval": 5,
                "group_id": "spark-streaming-group"
            }
    
    def _create_producer(self):
        """Create Kafka producer instance"""
        try:
            producer_config = {
                'bootstrap_servers': self.config['bootstrap_servers'],
                'value_serializer': lambda v: json.dumps(v).encode('utf-8'),
                'key_serializer': lambda k: k.encode('utf-8') if k else None,
                'compression_type': self.config.get('compression_type', 'gzip'),
                'batch_size': self.config.get('batch_size', 16384),
                'linger_ms': self.config.get('linger_ms', 10),
                'retries': self.config.get('retries', 3),
                'retry_backoff_ms': self.config.get('retry_backoff_ms', 100),
                'request_timeout_ms': self.config.get('request_timeout_ms', 30000),
                'max_block_ms': self.config.get('max_block_ms', 60000),
                'buffer_memory': self.config.get('buffer_memory', 33554432),
                'max_request_size': self.config.get('max_request_size', 1048576)
            }
            
            self.producer = KafkaProducer(**producer_config)
            logger.info("Kafka producer created successfully")
            return True
            
        except Exception as e:
            logger.error(f"Error creating Kafka producer: {e}")
            return False
    
    def _load_data(self):
        """Load retail dataset from CSV"""
        try:
            logger.info(f"Loading data from {self.data_path}")
            df = pd.read_csv(self.data_path)
            logger.info(f"Loaded {len(df)} records from dataset")
            return df
        except Exception as e:
            logger.error(f"Error loading data: {e}")
            return None
    
    def _transform_record(self, row):
        """Transform CSV row to JSON message format"""
        try:
            # Create structured message
            message = {
                'CustomerID': str(row.get('CustomerID', '')),
                'Product': str(row.get('Product', '')),
                'Category': str(row.get('Category', '')),
                'Quantity': int(row.get('Quantity', 0)),
                'Price': float(row.get('Price', 0.0)),
                'Country': str(row.get('Country', '')),
                'InvoiceDate': str(row.get('InvoiceDate', '')),
                'PaymentMode': str(row.get('PaymentMode', '')),
                'Rating': float(row.get('Rating', 0.0)),
                'Status': str(row.get('Status', '')),
                'Timestamp': datetime.now().isoformat(),
                'MessageID': f"msg_{int(time.time() * 1000)}"
            }
            return message
        except Exception as e:
            logger.error(f"Error transforming record: {e}")
            return None
    
    def _send_message(self, message, key=None):
        """Send message to Kafka topic"""
        try:
            future = self.producer.send(
                self.config['topic_name'],
                value=message,
                key=key
            )
            # Wait for message to be sent
            record_metadata = future.get(timeout=10)
            logger.info(f"Message sent to partition {record_metadata.partition} at offset {record_metadata.offset}")
            return True
        except KafkaError as e:
            logger.error(f"Kafka error sending message: {e}")
            return False
        except Exception as e:
            logger.error(f"Error sending message: {e}")
            return False
    
    def start_streaming(self, delay_seconds=2, max_messages=None):
        """Start streaming data to Kafka"""
        logger.info("Starting Kafka producer streaming...")
        
        # Create producer
        if not self._create_producer():
            logger.error("Failed to create Kafka producer")
            return False
        
        # Load data
        df = self._load_data()
        if df is None:
            logger.error("Failed to load data")
            return False
        
        try:
            message_count = 0
            total_records = len(df)
            
            logger.info(f"Starting to stream {total_records} records...")
            logger.info(f"Delay between messages: {delay_seconds} seconds")
            
            for index, row in df.iterrows():
                # Transform record
                message = self._transform_record(row)
                if message is None:
                    continue
                
                # Create key for partitioning
                key = f"customer_{message['CustomerID']}"
                
                # Send message
                if self._send_message(message, key):
                    message_count += 1
                    logger.info(f"Sent message {message_count}/{total_records} - Customer: {message['CustomerID']}")
                else:
                    logger.warning(f"Failed to send message {message_count + 1}")
                
                # Check if we've reached max messages
                if max_messages and message_count >= max_messages:
                    logger.info(f"Reached maximum messages limit: {max_messages}")
                    break
                
                # Wait before sending next message
                time.sleep(delay_seconds)
            
            logger.info(f"Streaming completed. Total messages sent: {message_count}")
            return True
            
        except KeyboardInterrupt:
            logger.info("Streaming interrupted by user")
            return False
        except Exception as e:
            logger.error(f"Error during streaming: {e}")
            return False
        finally:
            self._close_producer()
    
    def _close_producer(self):
        """Close Kafka producer"""
        if self.producer:
            try:
                self.producer.flush()
                self.producer.close()
                logger.info("Kafka producer closed successfully")
            except Exception as e:
                logger.error(f"Error closing producer: {e}")

def main():
    """Main function to run the Kafka producer"""
    logger.info("=" * 50)
    logger.info("KAFKA PRODUCER - Real-Time Big Data Pipeline")
    logger.info("=" * 50)
    
    # Create producer instance
    producer = RetailKafkaProducer()
    
    # Start streaming
    success = producer.start_streaming(
        delay_seconds=2,  # 2 seconds between messages
        max_messages=100  # Limit for demo purposes (remove for full dataset)
    )
    
    if success:
        logger.info("✅ Kafka producer completed successfully")
    else:
        logger.error("❌ Kafka producer failed")
        sys.exit(1)

if __name__ == "__main__":
    main()
