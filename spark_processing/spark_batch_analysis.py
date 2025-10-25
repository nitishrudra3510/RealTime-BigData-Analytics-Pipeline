#!/usr/bin/env python3
"""
Spark Batch Analysis for Real-Time Big Data Analytics Pipeline
Performs comprehensive batch analysis on retail transaction data using Spark SQL
"""

import logging
import os
import sys
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
import yaml

# Add project root to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('../logs/spark_batch_logs.txt'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class RetailBatchAnalyzer:
    """Spark batch analyzer for retail transaction data"""
    
    def __init__(self, config_path='../configs/spark_config.yaml'):
        """Initialize batch analyzer"""
        self.config = self._load_config(config_path)
        self.spark = None
        self.data_path = '../data/online_retail_full_dataset.csv'
        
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
                    "appName": "RetailBatchAnalysis",
                    "memory": "4g"
                }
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
                .getOrCreate()
            
            # Set log level
            spark.sparkContext.setLogLevel("WARN")
            
            self.spark = spark
            logger.info("Spark session created successfully")
            return True
            
        except Exception as e:
            logger.error(f"Error creating Spark session: {e}")
            return False
    
    def _load_data(self):
        """Load retail dataset from CSV"""
        try:
            logger.info(f"Loading data from {self.data_path}")
            
            # Define schema for better performance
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
                StructField("Status", StringType(), True)
            ])
            
            df = self.spark.read \
                .option("header", "true") \
                .option("inferSchema", "false") \
                .schema(schema) \
                .csv(self.data_path)
            
            # Data cleaning
            df = df.filter(col("CustomerID").isNotNull()) \
                   .filter(col("Quantity") > 0) \
                   .filter(col("Price") > 0)
            
            # Add calculated columns
            df = df.withColumn("TotalAmount", col("Quantity") * col("Price")) \
                   .withColumn("InvoiceDate", to_date(col("InvoiceDate"), "yyyy-MM-dd")) \
                   .withColumn("Year", year(col("InvoiceDate"))) \
                   .withColumn("Month", month(col("InvoiceDate"))) \
                   .withColumn("Quarter", quarter(col("InvoiceDate")))
            
            logger.info(f"Loaded and cleaned {df.count()} records")
            return df
            
        except Exception as e:
            logger.error(f"Error loading data: {e}")
            return None
    
    def _create_temp_view(self, df):
        """Create temporary view for SQL queries"""
        try:
            df.createOrReplaceTempView("retail_transactions")
            logger.info("Created temporary view 'retail_transactions'")
            return True
        except Exception as e:
            logger.error(f"Error creating temporary view: {e}")
            return False
    
    def analyze_revenue_by_country(self):
        """Analyze total revenue by country"""
        try:
            logger.info("Analyzing revenue by country...")
            
            query = """
                SELECT 
                    Country,
                    COUNT(*) as TransactionCount,
                    SUM(TotalAmount) as TotalRevenue,
                    AVG(TotalAmount) as AvgTransactionValue,
                    SUM(Quantity) as TotalQuantity,
                    COUNT(DISTINCT CustomerID) as UniqueCustomers
                FROM retail_transactions 
                WHERE Country IS NOT NULL
                GROUP BY Country 
                ORDER BY TotalRevenue DESC
            """
            
            result = self.spark.sql(query)
            result.show(20, False)
            
            # Save results
            result.coalesce(1).write \
                .mode("overwrite") \
                .option("header", "true") \
                .csv("../results/country_revenue_analysis")
            
            logger.info("Revenue by country analysis completed")
            return result
            
        except Exception as e:
            logger.error(f"Error in revenue by country analysis: {e}")
            return None
    
    def analyze_top_products(self):
        """Analyze top 10 selling products"""
        try:
            logger.info("Analyzing top selling products...")
            
            query = """
                SELECT 
                    Product,
                    Category,
                    COUNT(*) as TransactionCount,
                    SUM(TotalAmount) as TotalRevenue,
                    SUM(Quantity) as TotalQuantity,
                    AVG(Rating) as AvgRating,
                    COUNT(DISTINCT CustomerID) as UniqueCustomers
                FROM retail_transactions 
                WHERE Product IS NOT NULL
                GROUP BY Product, Category 
                ORDER BY TotalRevenue DESC
                LIMIT 10
            """
            
            result = self.spark.sql(query)
            result.show(10, False)
            
            # Save results
            result.coalesce(1).write \
                .mode("overwrite") \
                .option("header", "true") \
                .csv("../results/top_products_analysis")
            
            logger.info("Top products analysis completed")
            return result
            
        except Exception as e:
            logger.error(f"Error in top products analysis: {e}")
            return None
    
    def analyze_monthly_trends(self):
        """Analyze monthly revenue trends"""
        try:
            logger.info("Analyzing monthly revenue trends...")
            
            query = """
                SELECT 
                    Year,
                    Month,
                    COUNT(*) as TransactionCount,
                    SUM(TotalAmount) as TotalRevenue,
                    AVG(TotalAmount) as AvgTransactionValue,
                    COUNT(DISTINCT CustomerID) as UniqueCustomers,
                    COUNT(DISTINCT Product) as UniqueProducts
                FROM retail_transactions 
                WHERE InvoiceDate IS NOT NULL
                GROUP BY Year, Month 
                ORDER BY Year, Month
            """
            
            result = self.spark.sql(query)
            result.show(20, False)
            
            # Save results
            result.coalesce(1).write \
                .mode("overwrite") \
                .option("header", "true") \
                .csv("../results/monthly_trends_analysis")
            
            logger.info("Monthly trends analysis completed")
            return result
            
        except Exception as e:
            logger.error(f"Error in monthly trends analysis: {e}")
            return None
    
    def analyze_customer_behavior(self):
        """Analyze customer behavior patterns"""
        try:
            logger.info("Analyzing customer behavior...")
            
            query = """
                SELECT 
                    CustomerID,
                    COUNT(*) as TransactionCount,
                    SUM(TotalAmount) as TotalSpent,
                    AVG(TotalAmount) as AvgTransactionValue,
                    COUNT(DISTINCT Product) as UniqueProducts,
                    COUNT(DISTINCT Category) as UniqueCategories,
                    AVG(Rating) as AvgRating,
                    MIN(InvoiceDate) as FirstPurchase,
                    MAX(InvoiceDate) as LastPurchase,
                    DATEDIFF(MAX(InvoiceDate), MIN(InvoiceDate)) as CustomerLifespan
                FROM retail_transactions 
                WHERE CustomerID IS NOT NULL
                GROUP BY CustomerID 
                ORDER BY TotalSpent DESC
            """
            
            result = self.spark.sql(query)
            result.show(20, False)
            
            # Save results
            result.coalesce(1).write \
                .mode("overwrite") \
                .option("header", "true") \
                .csv("../results/customer_behavior_analysis")
            
            logger.info("Customer behavior analysis completed")
            return result
            
        except Exception as e:
            logger.error(f"Error in customer behavior analysis: {e}")
            return None
    
    def analyze_category_performance(self):
        """Analyze category performance"""
        try:
            logger.info("Analyzing category performance...")
            
            query = """
                SELECT 
                    Category,
                    COUNT(*) as TransactionCount,
                    SUM(TotalAmount) as TotalRevenue,
                    AVG(TotalAmount) as AvgTransactionValue,
                    SUM(Quantity) as TotalQuantity,
                    AVG(Rating) as AvgRating,
                    COUNT(DISTINCT CustomerID) as UniqueCustomers,
                    COUNT(DISTINCT Product) as UniqueProducts
                FROM retail_transactions 
                WHERE Category IS NOT NULL
                GROUP BY Category 
                ORDER BY TotalRevenue DESC
            """
            
            result = self.spark.sql(query)
            result.show(20, False)
            
            # Save results
            result.coalesce(1).write \
                .mode("overwrite") \
                .option("header", "true") \
                .csv("../results/category_performance_analysis")
            
            logger.info("Category performance analysis completed")
            return result
            
        except Exception as e:
            logger.error(f"Error in category performance analysis: {e}")
            return None
    
    def generate_summary_report(self):
        """Generate comprehensive summary report"""
        try:
            logger.info("Generating summary report...")
            
            # Overall statistics
            summary_query = """
                SELECT 
                    COUNT(*) as TotalTransactions,
                    COUNT(DISTINCT CustomerID) as TotalCustomers,
                    COUNT(DISTINCT Product) as TotalProducts,
                    COUNT(DISTINCT Country) as TotalCountries,
                    SUM(TotalAmount) as TotalRevenue,
                    AVG(TotalAmount) as AvgTransactionValue,
                    AVG(Rating) as AvgRating,
                    MIN(InvoiceDate) as FirstTransaction,
                    MAX(InvoiceDate) as LastTransaction
                FROM retail_transactions
            """
            
            summary = self.spark.sql(summary_query)
            summary.show(1, False)
            
            # Save summary
            summary.coalesce(1).write \
                .mode("overwrite") \
                .option("header", "true") \
                .csv("../results/summary_report")
            
            logger.info("Summary report generated")
            return summary
            
        except Exception as e:
            logger.error(f"Error generating summary report: {e}")
            return None
    
    def run_complete_analysis(self):
        """Run complete batch analysis"""
        logger.info("Starting complete batch analysis...")
        
        # Create Spark session
        if not self._create_spark_session():
            logger.error("Failed to create Spark session")
            return False
        
        try:
            # Load data
            df = self._load_data()
            if df is None:
                logger.error("Failed to load data")
                return False
            
            # Create temporary view
            if not self._create_temp_view(df):
                logger.error("Failed to create temporary view")
                return False
            
            # Run all analyses
            logger.info("=" * 50)
            logger.info("RUNNING BATCH ANALYSIS")
            logger.info("=" * 50)
            
            # 1. Revenue by Country
            self.analyze_revenue_by_country()
            
            # 2. Top Products
            self.analyze_top_products()
            
            # 3. Monthly Trends
            self.analyze_monthly_trends()
            
            # 4. Customer Behavior
            self.analyze_customer_behavior()
            
            # 5. Category Performance
            self.analyze_category_performance()
            
            # 6. Summary Report
            self.generate_summary_report()
            
            logger.info("=" * 50)
            logger.info("BATCH ANALYSIS COMPLETED SUCCESSFULLY")
            logger.info("=" * 50)
            
            return True
            
        except Exception as e:
            logger.error(f"Error during batch analysis: {e}")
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
    """Main function to run batch analysis"""
    logger.info("=" * 60)
    logger.info("SPARK BATCH ANALYSIS - Real-Time Big Data Pipeline")
    logger.info("=" * 60)
    
    # Create analyzer instance
    analyzer = RetailBatchAnalyzer()
    
    # Run complete analysis
    success = analyzer.run_complete_analysis()
    
    if success:
        logger.info("✅ Batch analysis completed successfully")
    else:
        logger.error("❌ Batch analysis failed")
        sys.exit(1)

if __name__ == "__main__":
    main()
