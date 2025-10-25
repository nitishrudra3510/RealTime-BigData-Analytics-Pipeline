# 🚀 Real-Time Big Data Analytics Pipeline

[![Made with ❤️ using Apache Spark & Kafka](https://img.shields.io/badge/Made%20with%20❤️%20using-Apache%20Spark%20%26%20Kafka-red.svg)](https://spark.apache.org/)

## 📋 Project Overview

This project demonstrates a complete end-to-end **Big Data Analytics Pipeline** using modern technologies like **Apache Spark**, **Apache Kafka**, **MLlib**, and **GraphX**. The pipeline processes real-time retail transaction data to provide insights, customer segmentation, and influence analysis.

## 🛠️ Technologies Used

- **Apache Spark** - Distributed computing and data processing
- **Apache Kafka** - Real-time data streaming
- **PySpark** - Python API for Spark
- **Spark SQL** - Structured data processing
- **Spark MLlib** - Machine learning library
- **Spark GraphX** - Graph processing
- **Python** - Programming language
- **Jupyter Notebooks** - Data exploration and visualization
- **Matplotlib/Seaborn** - Data visualization

## 📊 Dataset Description

**Dataset**: `online_retail_full_dataset.csv`

This dataset contains online retail transaction data with the following key features:
- **CustomerID**: Unique customer identifier
- **Product**: Product name/description
- **Category**: Product category
- **Quantity**: Number of items purchased
- **Price**: Unit price of the product
- **Country**: Country of purchase
- **InvoiceDate**: Transaction timestamp
- **PaymentMode**: Payment method used
- **Rating**: Customer rating (1-5)
- **Status**: Transaction status

## 🏗️ Architecture Workflow

```
📊 Data Source (CSV) 
    ↓
🔄 Kafka Producer (Real-time Streaming)
    ↓
📡 Kafka Topic (retail_transactions)
    ↓
⚡ Spark Streaming Consumer
    ↓
🔍 Spark SQL (Batch Analysis)
    ↓
🤖 MLlib (Customer Clustering)
    ↓
📈 GraphX (Influence Analysis)
    ↓
📋 Results & Visualizations
```

## 📁 Project Structure

```
RealTime_BigData_Analytics_Pipeline/
│
├── data/                           # Dataset storage
│   └── online_retail_full_dataset.csv
│
├── kafka_streaming/                # Real-time streaming components
│   ├── kafka_producer.py          # Kafka producer for data streaming
│   └── kafka_consumer_spark.py    # Spark streaming consumer
│
├── spark_processing/               # Batch processing and ML
│   ├── spark_batch_analysis.py    # SQL-based batch analysis
│   ├── spark_mllib_model.py       # MLlib clustering model
│   └── spark_graphx_analysis.scala # GraphX influence analysis
│
├── notebooks/                      # Data exploration and visualization
│   ├── data_exploration.ipynb     # EDA and data cleaning
│   └── visualization.ipynb        # Results visualization
│
├── configs/                        # Configuration files
│   ├── kafka_config.json          # Kafka settings
│   └── spark_config.yaml          # Spark configuration
│
├── logs/                          # Application logs
│   ├── kafka_logs.txt            # Kafka producer logs
│   └── spark_streaming_logs.txt  # Spark streaming logs
│
├── results/                       # Analysis outputs
│   ├── batch_analysis_results.csv
│   ├── mllib_predictions.csv
│   ├── graphx_output.csv
│   └── stream_output/            # Streaming results (Parquet)
│
├── reports/                       # Documentation and presentations
│   ├── RealTime_BigData_Analytics_Report.pdf
│   ├── PPT_Presentation.pptx
│   └── pipeline_diagram.png
│
├── README.md                      # Project documentation
├── requirements.txt               # Python dependencies
├── run_pipeline.sh               # Automation script
└── verify_pipeline.py            # Pipeline verification
```

## 🚀 Quick Start Guide

### Prerequisites

1. **Python 3.8+** with pip (required)
2. **Java 8 or 11** (optional for demo)
3. **Apache Spark** (3.0+) (optional for demo)
4. **Apache Kafka** (2.8+) (optional for demo)
5. **Jupyter Notebook** (optional, for exploration)

### 🌐 Web Dashboard (Recommended)
```bash
# Start the interactive web dashboard
python run_dashboard.py

# Open your browser to: http://localhost:8000/web_dashboard.html
```

### 📊 Demo Mode (No Spark/Kafka Required)
```bash
# Run the complete pipeline demo
python simple_demo.py

# View results in the results/ directory
```

### Installation Steps

1. **Clone and Setup**
   ```bash
   git clone <repository-url>
   cd RealTime_BigData_Analytics_Pipeline
   pip install -r requirements.txt
   ```

2. **Start Kafka Services**
   ```bash
   # Start Zookeeper
   bin/zookeeper-server-start.sh config/zookeeper.properties
   
   # Start Kafka Server
   bin/kafka-server-start.sh config/server.properties
   
   # Create topic
   bin/kafka-topics.sh --create --topic retail_transactions --bootstrap-server localhost:9092
   ```

3. **Run the Complete Pipeline**
   ```bash
   chmod +x run_pipeline.sh
   ./run_pipeline.sh
   ```

### Individual Component Execution

#### 1. Kafka Producer
```bash
python kafka_streaming/kafka_producer.py
```

#### 2. Spark Streaming Consumer
```bash
spark-submit kafka_streaming/kafka_consumer_spark.py
```

#### 3. Batch Analysis
```bash
spark-submit spark_processing/spark_batch_analysis.py
```

#### 4. MLlib Clustering
```bash
spark-submit spark_processing/spark_mllib_model.py
```

#### 5. GraphX Analysis
```bash
spark-submit --class GraphXAnalysis spark_processing/spark_graphx_analysis.scala
```

## 📊 Analysis Components

### 1. **Real-time Streaming** (Kafka + Spark Streaming)
- Streams retail transactions in real-time
- Processes JSON messages with structured schema
- Saves micro-batches as Parquet files

### 2. **Batch Analysis** (Spark SQL)
- **Revenue Analysis**: Total revenue by country
- **Product Analysis**: Top 10 selling products
- **Trend Analysis**: Monthly revenue patterns
- **Customer Insights**: Purchase behavior analysis

### 3. **Machine Learning** (MLlib)
- **Customer Segmentation**: KMeans clustering
- **Feature Engineering**: Quantity, Price, Rating, Category encoding
- **Model Evaluation**: Cluster analysis and visualization

### 4. **Graph Analysis** (GraphX)
- **Customer Influence**: PageRank algorithm
- **Network Analysis**: Customer-Category relationships
- **Influence Scoring**: Top influential customers

## 📈 Expected Results

### Batch Analysis Results
- Country-wise revenue breakdown
- Top performing products
- Monthly sales trends
- Customer purchase patterns

### MLlib Predictions
- Customer clusters (3-5 groups)
- Cluster characteristics
- Segmentation insights

### GraphX Output
- Customer influence scores
- Network centrality measures
- Top influential customers

## 🔧 Configuration

### Kafka Configuration (`configs/kafka_config.json`)
```json
{
  "bootstrap_servers": "localhost:9092",
  "topic_name": "retail_transactions",
  "batch_interval": 5,
  "group_id": "spark-streaming-group"
}
```

### Spark Configuration (`configs/spark_config.yaml`)
```yaml
spark:
  master: "local[*]"
  appName: "RealTimeBigDataPipeline"
  memory: "4g"
  shuffle_partitions: 8
```

## 📝 Logging

- **Kafka Logs**: `logs/kafka_logs.txt`
- **Spark Streaming Logs**: `logs/spark_streaming_logs.txt`
- **Application Logs**: Console output with timestamps

## 🎯 Future Scope

1. **Real-time Dashboard**: Web-based monitoring interface
2. **Advanced ML Models**: Deep learning with Spark MLlib
3. **Cloud Deployment**: AWS EMR or Azure HDInsight
4. **Stream Processing**: Apache Flink integration
5. **Data Lake**: Integration with HDFS or S3
6. **Monitoring**: Prometheus and Grafana integration
7. **Security**: Kerberos authentication and encryption

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests if applicable
5. Submit a pull request

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 👥 Authors

- **Data Engineering Team** - *Initial work* - [GitHub](https://github.com/your-username)

## 🙏 Acknowledgments

- Apache Spark Community
- Apache Kafka Community
- Open source contributors
- Big Data enthusiasts worldwide

---

**Made with ❤️ using Apache Spark & Kafka**

*For questions or support, please open an issue or contact the development team.*
