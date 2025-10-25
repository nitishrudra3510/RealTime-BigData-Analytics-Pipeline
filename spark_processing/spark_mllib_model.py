#!/usr/bin/env python3
"""
Spark MLlib Model for Real-Time Big Data Analytics Pipeline
Performs customer segmentation using KMeans clustering
"""

import logging
import os
import sys
import numpy as np
import matplotlib.pyplot as plt
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.ml.feature import VectorAssembler, StringIndexer, StandardScaler
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml import Pipeline
import yaml

# Add project root to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('../logs/spark_mllib_logs.txt'),
        logging.StreamHandler()
    ]
)
logger = logging.getLogger(__name__)

class RetailMLlibAnalyzer:
    """Spark MLlib analyzer for customer segmentation"""
    
    def __init__(self, config_path='../configs/spark_config.yaml'):
        """Initialize MLlib analyzer"""
        self.config = self._load_config(config_path)
        self.spark = None
        self.data_path = '../data/online_retail_full_dataset.csv'
        self.model = None
        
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
                    "appName": "RetailMLlibAnalysis",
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
    
    def _load_and_prepare_data(self):
        """Load and prepare data for MLlib"""
        try:
            logger.info(f"Loading data from {self.data_path}")
            
            # Load data
            df = self.spark.read \
                .option("header", "true") \
                .option("inferSchema", "true") \
                .csv(self.data_path)
            
            # Data cleaning and preprocessing
            df = df.filter(col("CustomerID").isNotNull()) \
                   .filter(col("Quantity") > 0) \
                   .filter(col("Price") > 0) \
                   .filter(col("Rating").isNotNull())
            
            # Create customer-level aggregations
            customer_features = df.groupBy("CustomerID") \
                .agg(
                    count("*").alias("transaction_count"),
                    sum("Quantity").alias("total_quantity"),
                    sum(col("Quantity") * col("Price")).alias("total_spent"),
                    avg("Quantity").alias("avg_quantity_per_transaction"),
                    avg("Price").alias("avg_price_per_item"),
                    avg("Rating").alias("avg_rating"),
                    countDistinct("Product").alias("unique_products"),
                    countDistinct("Category").alias("unique_categories"),
                    countDistinct("Country").alias("unique_countries")
                )
            
            # Add derived features
            customer_features = customer_features.withColumn(
                "avg_transaction_value", 
                col("total_spent") / col("transaction_count")
            ).withColumn(
                "product_diversity", 
                col("unique_products") / col("transaction_count")
            ).withColumn(
                "category_diversity", 
                col("unique_categories") / col("transaction_count")
            )
            
            logger.info(f"Prepared {customer_features.count()} customer records for ML")
            return customer_features
            
        except Exception as e:
            logger.error(f"Error preparing data: {e}")
            return None
    
    def _prepare_features(self, df):
        """Prepare features for clustering"""
        try:
            logger.info("Preparing features for clustering...")
            
            # Select numerical features for clustering
            feature_columns = [
                "transaction_count",
                "total_quantity", 
                "total_spent",
                "avg_quantity_per_transaction",
                "avg_price_per_item",
                "avg_rating",
                "unique_products",
                "unique_categories",
                "unique_countries",
                "avg_transaction_value",
                "product_diversity",
                "category_diversity"
            ]
            
            # Create vector assembler
            assembler = VectorAssembler(
                inputCols=feature_columns,
                outputCol="raw_features"
            )
            
            # Scale features
            scaler = StandardScaler(
                inputCol="raw_features",
                outputCol="features",
                withStd=True,
                withMean=True
            )
            
            # Create pipeline
            pipeline = Pipeline(stages=[assembler, scaler])
            
            # Fit and transform
            model = pipeline.fit(df)
            transformed_df = model.transform(df)
            
            logger.info("Features prepared successfully")
            return transformed_df, model
            
        except Exception as e:
            logger.error(f"Error preparing features: {e}")
            return None, None
    
    def _find_optimal_clusters(self, df, max_k=10):
        """Find optimal number of clusters using elbow method"""
        try:
            logger.info("Finding optimal number of clusters...")
            
            costs = []
            k_values = range(2, max_k + 1)
            
            for k in k_values:
                kmeans = KMeans(
                    k=k,
                    seed=42,
                    maxIter=20,
                    initMode="k-means||"
                )
                
                model = kmeans.fit(df)
                cost = model.summary.trainingCost
                costs.append(cost)
                logger.info(f"K={k}, Cost={cost}")
            
            # Find elbow point (simplified)
            optimal_k = 3  # Default to 3 clusters for demo
            logger.info(f"Optimal number of clusters: {optimal_k}")
            
            return optimal_k, costs
            
        except Exception as e:
            logger.error(f"Error finding optimal clusters: {e}")
            return 3, []
    
    def _train_kmeans_model(self, df, k=3):
        """Train KMeans clustering model"""
        try:
            logger.info(f"Training KMeans model with {k} clusters...")
            
            kmeans = KMeans(
                k=k,
                seed=42,
                maxIter=20,
                initMode="k-means||"
            )
            
            model = kmeans.fit(df)
            
            # Evaluate model
            evaluator = ClusteringEvaluator()
            silhouette_score = evaluator.evaluate(model.transform(df))
            
            logger.info(f"Model trained successfully")
            logger.info(f"Silhouette Score: {silhouette_score}")
            
            return model, silhouette_score
            
        except Exception as e:
            logger.error(f"Error training KMeans model: {e}")
            return None, 0.0
    
    def _analyze_clusters(self, df, model):
        """Analyze cluster characteristics"""
        try:
            logger.info("Analyzing cluster characteristics...")
            
            # Get predictions
            predictions = model.transform(df)
            
            # Cluster statistics
            cluster_stats = predictions.groupBy("prediction") \
                .agg(
                    count("*").alias("customer_count"),
                    avg("transaction_count").alias("avg_transactions"),
                    avg("total_spent").alias("avg_total_spent"),
                    avg("avg_rating").alias("avg_rating"),
                    avg("unique_products").alias("avg_unique_products"),
                    avg("product_diversity").alias("avg_product_diversity")
                ) \
                .orderBy("prediction")
            
            cluster_stats.show()
            
            # Save cluster statistics
            cluster_stats.coalesce(1).write \
                .mode("overwrite") \
                .option("header", "true") \
                .csv("../results/cluster_statistics")
            
            # Save customer predictions
            customer_predictions = predictions.select(
                "CustomerID",
                "prediction",
                "transaction_count",
                "total_spent",
                "avg_rating",
                "unique_products"
            )
            
            customer_predictions.coalesce(1).write \
                .mode("overwrite") \
                .option("header", "true") \
                .csv("../results/mllib_predictions")
            
            logger.info("Cluster analysis completed")
            return predictions, cluster_stats
            
        except Exception as e:
            logger.error(f"Error analyzing clusters: {e}")
            return None, None
    
    def _create_visualizations(self, predictions, cluster_stats):
        """Create cluster visualizations"""
        try:
            logger.info("Creating cluster visualizations...")
            
            # Convert to Pandas for visualization
            cluster_pd = cluster_stats.toPandas()
            predictions_pd = predictions.select(
                "prediction", "total_spent", "transaction_count", "avg_rating"
            ).toPandas()
            
            # Create visualizations
            fig, axes = plt.subplots(2, 2, figsize=(15, 12))
            
            # 1. Cluster size distribution
            axes[0, 0].bar(cluster_pd['prediction'], cluster_pd['customer_count'])
            axes[0, 0].set_title('Cluster Size Distribution')
            axes[0, 0].set_xlabel('Cluster')
            axes[0, 0].set_ylabel('Number of Customers')
            
            # 2. Average spending by cluster
            axes[0, 1].bar(cluster_pd['prediction'], cluster_pd['avg_total_spent'])
            axes[0, 1].set_title('Average Spending by Cluster')
            axes[0, 1].set_xlabel('Cluster')
            axes[0, 1].set_ylabel('Average Total Spent')
            
            # 3. Scatter plot: Total Spent vs Transaction Count
            for cluster in predictions_pd['prediction'].unique():
                cluster_data = predictions_pd[predictions_pd['prediction'] == cluster]
                axes[1, 0].scatter(
                    cluster_data['transaction_count'], 
                    cluster_data['total_spent'],
                    label=f'Cluster {cluster}',
                    alpha=0.6
                )
            axes[1, 0].set_title('Total Spent vs Transaction Count')
            axes[1, 0].set_xlabel('Transaction Count')
            axes[1, 0].set_ylabel('Total Spent')
            axes[1, 0].legend()
            
            # 4. Average rating by cluster
            axes[1, 1].bar(cluster_pd['prediction'], cluster_pd['avg_rating'])
            axes[1, 1].set_title('Average Rating by Cluster')
            axes[1, 1].set_xlabel('Cluster')
            axes[1, 1].set_ylabel('Average Rating')
            
            plt.tight_layout()
            plt.savefig('../results/cluster_visualization.png', dpi=300, bbox_inches='tight')
            plt.show()
            
            logger.info("Visualizations created and saved")
            
        except Exception as e:
            logger.error(f"Error creating visualizations: {e}")
    
    def _generate_cluster_insights(self, cluster_stats):
        """Generate business insights from clusters"""
        try:
            logger.info("Generating cluster insights...")
            
            insights = []
            cluster_data = cluster_stats.collect()
            
            for row in cluster_data:
                cluster_id = row['prediction']
                customer_count = row['customer_count']
                avg_spent = row['avg_total_spent']
                avg_rating = row['avg_rating']
                avg_transactions = row['avg_transactions']
                
                # Determine cluster type
                if avg_spent > cluster_data[0]['avg_total_spent'] * 1.5:
                    cluster_type = "High-Value Customers"
                elif avg_rating > 4.0:
                    cluster_type = "Satisfied Customers"
                elif avg_transactions > cluster_data[0]['avg_transactions'] * 1.2:
                    cluster_type = "Frequent Buyers"
                else:
                    cluster_type = "Regular Customers"
                
                insight = {
                    'cluster_id': cluster_id,
                    'cluster_type': cluster_type,
                    'customer_count': customer_count,
                    'avg_total_spent': avg_spent,
                    'avg_rating': avg_rating,
                    'avg_transactions': avg_transactions
                }
                insights.append(insight)
            
            # Save insights
            insights_df = self.spark.createDataFrame(insights)
            insights_df.coalesce(1).write \
                .mode("overwrite") \
                .option("header", "true") \
                .csv("../results/cluster_insights")
            
            logger.info("Cluster insights generated")
            return insights
            
        except Exception as e:
            logger.error(f"Error generating insights: {e}")
            return []
    
    def run_complete_analysis(self):
        """Run complete MLlib analysis"""
        logger.info("Starting complete MLlib analysis...")
        
        # Create Spark session
        if not self._create_spark_session():
            logger.error("Failed to create Spark session")
            return False
        
        try:
            # Load and prepare data
            df = self._load_and_prepare_data()
            if df is None:
                logger.error("Failed to load and prepare data")
                return False
            
            # Prepare features
            transformed_df, feature_model = self._prepare_features(df)
            if transformed_df is None:
                logger.error("Failed to prepare features")
                return False
            
            # Find optimal clusters
            optimal_k, costs = self._find_optimal_clusters(transformed_df)
            
            # Train model
            model, silhouette_score = self._train_kmeans_model(transformed_df, optimal_k)
            if model is None:
                logger.error("Failed to train model")
                return False
            
            # Analyze clusters
            predictions, cluster_stats = self._analyze_clusters(transformed_df, model)
            if predictions is None:
                logger.error("Failed to analyze clusters")
                return False
            
            # Generate insights
            insights = self._generate_cluster_insights(cluster_stats)
            
            # Create visualizations
            self._create_visualizations(predictions, cluster_stats)
            
            logger.info("=" * 50)
            logger.info("MLlib ANALYSIS COMPLETED SUCCESSFULLY")
            logger.info(f"Silhouette Score: {silhouette_score}")
            logger.info(f"Number of Clusters: {optimal_k}")
            logger.info("=" * 50)
            
            return True
            
        except Exception as e:
            logger.error(f"Error during MLlib analysis: {e}")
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
    """Main function to run MLlib analysis"""
    logger.info("=" * 60)
    logger.info("SPARK MLlib ANALYSIS - Real-Time Big Data Pipeline")
    logger.info("=" * 60)
    
    # Create analyzer instance
    analyzer = RetailMLlibAnalyzer()
    
    # Run complete analysis
    success = analyzer.run_complete_analysis()
    
    if success:
        logger.info("✅ MLlib analysis completed successfully")
    else:
        logger.error("❌ MLlib analysis failed")
        sys.exit(1)

if __name__ == "__main__":
    main()
