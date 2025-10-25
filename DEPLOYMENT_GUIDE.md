# 🚀 Real-Time Big Data Analytics Pipeline - Deployment Guide

## 📋 Table of Contents
1. [Prerequisites](#prerequisites)
2. [Local Development Setup](#local-development-setup)
3. [Production Deployment](#production-deployment)
4. [Docker Deployment](#docker-deployment)
5. [Cloud Deployment](#cloud-deployment)
6. [Monitoring & Maintenance](#monitoring--maintenance)
7. [Troubleshooting](#troubleshooting)

## 🔧 Prerequisites

### System Requirements
- **OS**: Linux (Ubuntu 20.04+), macOS, or Windows 10+
- **RAM**: Minimum 8GB, Recommended 16GB+
- **Storage**: 50GB+ free space
- **CPU**: 4+ cores recommended

### Software Dependencies
- **Java**: OpenJDK 8 or 11
- **Python**: 3.8+
- **Apache Spark**: 3.3.0+
- **Apache Kafka**: 2.8.0+
- **Docker**: 20.10+ (optional)
- **Git**: 2.30+

## 🏠 Local Development Setup

### 1. Clone the Repository
```bash
git clone <repository-url>
cd RealTime_BigData_Analytics_Pipeline
```

### 2. Install Python Dependencies
```bash
pip install -r requirements.txt
```

### 3. Install Java (if not already installed)
```bash
# Ubuntu/Debian
sudo apt update
sudo apt install openjdk-11-jdk

# macOS
brew install openjdk@11

# Windows
# Download from Oracle or use Chocolatey
choco install openjdk11
```

### 4. Install Apache Spark
```bash
# Download Spark
wget https://archive.apache.org/dist/spark/spark-3.3.0/spark-3.3.0-bin-hadoop3.tgz
tar -xzf spark-3.3.0-bin-hadoop3.tgz
sudo mv spark-3.3.0-bin-hadoop3 /opt/spark
export SPARK_HOME=/opt/spark
export PATH=$PATH:$SPARK_HOME/bin:$SPARK_HOME/sbin
```

### 5. Install Apache Kafka
```bash
# Download Kafka
wget https://archive.apache.org/dist/kafka/2.8.0/kafka_2.13-2.8.0.tgz
tar -xzf kafka_2.13-2.8.0.tgz
sudo mv kafka_2.13-2.8.0 /opt/kafka
export KAFKA_HOME=/opt/kafka
export PATH=$PATH:$KAFKA_HOME/bin
```

### 6. Start Services
```bash
# Start Zookeeper
$KAFKA_HOME/bin/zookeeper-server-start.sh $KAFKA_HOME/config/zookeeper.properties &

# Start Kafka
$KAFKA_HOME/bin/kafka-server-start.sh $KAFKA_HOME/config/server.properties &

# Create topic
$KAFKA_HOME/bin/kafka-topics.sh --create --topic retail_transactions --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

### 7. Run the Pipeline
```bash
# Run the complete pipeline
./run_pipeline.sh

# Or run individual components
python kafka_streaming/kafka_producer.py &
python kafka_streaming/kafka_consumer_spark.py &
python spark_processing/spark_batch_analysis.py
```

## 🏭 Production Deployment

### 1. Environment Configuration

#### Spark Configuration (`configs/spark_config.yaml`)
```yaml
spark:
  master: "spark://master-node:7077"  # or "yarn" for YARN cluster
  appName: "RealTimeBigDataPipeline"
  memory: "8g"
  shuffle_partitions: 16
  sql.adaptive.enabled: true
  sql.adaptive.coalescePartitions.enabled: true
  sql.adaptive.skewJoin.enabled: true
  streaming.kafka.maxRatePerPartition: 1000
```

#### Kafka Configuration (`configs/kafka_config.json`)
```json
{
  "bootstrap_servers": "kafka-cluster:9092",
  "topic_name": "retail_transactions",
  "batch_interval": 5,
  "group_id": "spark-streaming-group",
  "security_protocol": "PLAINTEXT",
  "sasl_mechanism": "PLAIN",
  "sasl_username": "kafka_user",
  "sasl_password": "kafka_password"
}
```

### 2. Cluster Setup

#### Master Node Configuration
```bash
# /opt/spark/conf/spark-env.sh
export SPARK_MASTER_HOST=master-node
export SPARK_MASTER_PORT=7077
export SPARK_MASTER_WEBUI_PORT=8080
export SPARK_WORKER_CORES=4
export SPARK_WORKER_MEMORY=8g
```

#### Worker Node Configuration
```bash
# /opt/spark/conf/spark-env.sh
export SPARK_WORKER_CORES=4
export SPARK_WORKER_MEMORY=8g
export SPARK_WORKER_PORT=7078
```

### 3. Start Spark Cluster
```bash
# On master node
$SPARK_HOME/sbin/start-master.sh

# On worker nodes
$SPARK_HOME/sbin/start-worker.sh spark://master-node:7077
```

### 4. Deploy Application
```bash
# Submit Spark jobs
spark-submit --master spark://master-node:7077 \
  --class org.apache.spark.sql.kafka010.KafkaSourceProvider \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0 \
  kafka_streaming/kafka_consumer_spark.py

spark-submit --master spark://master-node:7077 \
  spark_processing/spark_batch_analysis.py

spark-submit --master spark://master-node:7077 \
  spark_processing/spark_mllib_model.py
```

## 🐳 Docker Deployment

### 1. Create Dockerfile
```dockerfile
FROM openjdk:11-jre-slim

# Install Python and dependencies
RUN apt-get update && apt-get install -y \
    python3 \
    python3-pip \
    wget \
    && rm -rf /var/lib/apt/lists/*

# Install Spark
RUN wget https://archive.apache.org/dist/spark/spark-3.3.0/spark-3.3.0-bin-hadoop3.tgz && \
    tar -xzf spark-3.3.0-bin-hadoop3.tgz && \
    mv spark-3.3.0-bin-hadoop3 /opt/spark

# Install Kafka
RUN wget https://archive.apache.org/dist/kafka/2.8.0/kafka_2.13-2.8.0.tgz && \
    tar -xzf kafka_2.13-2.8.0.tgz && \
    mv kafka_2.13-2.8.0 /opt/kafka

# Set environment variables
ENV SPARK_HOME=/opt/spark
ENV KAFKA_HOME=/opt/kafka
ENV PATH=$PATH:$SPARK_HOME/bin:$KAFKA_HOME/bin

# Copy application code
COPY . /app
WORKDIR /app

# Install Python dependencies
RUN pip3 install -r requirements.txt

# Expose ports
EXPOSE 8080 9092 2181

# Start services
CMD ["/app/start_services.sh"]
```

### 2. Create docker-compose.yml
```yaml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    ports:
      - "2181:2181"

  kafka:
    image: confluentinc/cp-kafka:latest
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1

  spark-master:
    build: .
    ports:
      - "8080:8080"
      - "7077:7077"
    environment:
      - SPARK_MODE=master
    command: /opt/spark/sbin/start-master.sh

  spark-worker:
    build: .
    depends_on:
      - spark-master
    environment:
      - SPARK_MASTER_URL=spark://spark-master:7077
    command: /opt/spark/sbin/start-worker.sh spark://spark-master:7077

  pipeline:
    build: .
    depends_on:
      - kafka
      - spark-master
    command: python run_pipeline.sh
    volumes:
      - ./data:/app/data
      - ./results:/app/results
```

### 3. Deploy with Docker
```bash
# Build and start services
docker-compose up -d

# Check status
docker-compose ps

# View logs
docker-compose logs -f pipeline
```

## ☁️ Cloud Deployment

### AWS EMR Deployment

#### 1. Create EMR Cluster
```bash
aws emr create-cluster \
  --name "BigDataAnalyticsPipeline" \
  --release-label emr-6.4.0 \
  --instance-type m5.xlarge \
  --instance-count 3 \
  --applications Name=Spark Name=Kafka \
  --ec2-attributes KeyName=your-key-pair \
  --log-uri s3://your-bucket/logs/
```

#### 2. Submit Jobs
```bash
aws emr add-steps \
  --cluster-id j-XXXXXXXXX \
  --steps Type=Spark,Name="BatchAnalysis",ActionOnFailure=CONTINUE,Args=[--class,org.apache.spark.sql.kafka010.KafkaSourceProvider,--master,yarn,--deploy-mode,cluster,s3://your-bucket/spark_batch_analysis.py]
```

### Azure HDInsight Deployment

#### 1. Create HDInsight Cluster
```bash
az hdinsight create \
  --resource-group myResourceGroup \
  --name myHDInsightCluster \
  --type spark \
  --location eastus \
  --cluster-tier standard \
  --cluster-size-in-worker-nodes 3 \
  --worker-node-size Standard_D3_v2 \
  --head-node-size Standard_D3_v2
```

#### 2. Submit Jobs
```bash
az hdinsight application create \
  --resource-group myResourceGroup \
  --cluster-name myHDInsightCluster \
  --name BigDataPipeline \
  --script-uri https://your-storage.blob.core.windows.net/scripts/run_pipeline.sh
```

### Google Cloud Dataproc Deployment

#### 1. Create Dataproc Cluster
```bash
gcloud dataproc clusters create bigdata-pipeline \
  --region=us-central1 \
  --zone=us-central1-a \
  --master-machine-type=n1-standard-4 \
  --worker-machine-type=n1-standard-4 \
  --num-workers=3 \
  --image-version=2.0-debian10
```

#### 2. Submit Jobs
```bash
gcloud dataproc jobs submit spark \
  --cluster=bigdata-pipeline \
  --region=us-central1 \
  --jar=gs://your-bucket/spark_batch_analysis.py
```

## 📊 Monitoring & Maintenance

### 1. Health Checks
```bash
# Check Spark cluster status
curl http://master-node:8080

# Check Kafka cluster status
$KAFKA_HOME/bin/kafka-topics.sh --list --bootstrap-server localhost:9092

# Check application logs
tail -f logs/spark_streaming_logs.txt
tail -f logs/kafka_logs.txt
```

### 2. Performance Monitoring
```bash
# Monitor Spark UI
open http://master-node:8080

# Monitor Kafka Manager
open http://kafka-manager:9000

# Check resource usage
htop
iostat -x 1
```

### 3. Log Management
```bash
# Rotate logs
logrotate /etc/logrotate.d/bigdata-pipeline

# Archive old logs
find logs/ -name "*.log" -mtime +30 -exec gzip {} \;
```

### 4. Backup Strategy
```bash
# Backup results
tar -czf results_backup_$(date +%Y%m%d).tar.gz results/

# Backup configuration
cp -r configs/ configs_backup_$(date +%Y%m%d)/
```

## 🔧 Troubleshooting

### Common Issues

#### 1. Spark Job Failures
```bash
# Check Spark logs
tail -f $SPARK_HOME/logs/spark-*.out

# Check application logs
tail -f logs/spark_streaming_logs.txt

# Restart Spark cluster
$SPARK_HOME/sbin/stop-all.sh
$SPARK_HOME/sbin/start-all.sh
```

#### 2. Kafka Connection Issues
```bash
# Check Kafka status
$KAFKA_HOME/bin/kafka-topics.sh --list --bootstrap-server localhost:9092

# Restart Kafka
$KAFKA_HOME/bin/kafka-server-stop.sh
$KAFKA_HOME/bin/kafka-server-start.sh $KAFKA_HOME/config/server.properties &
```

#### 3. Memory Issues
```bash
# Increase Spark memory
export SPARK_DRIVER_MEMORY=4g
export SPARK_EXECUTOR_MEMORY=4g

# Check memory usage
free -h
df -h
```

#### 4. Network Issues
```bash
# Check network connectivity
ping master-node
telnet master-node 7077
telnet master-node 9092

# Check firewall rules
sudo ufw status
sudo iptables -L
```

### Performance Optimization

#### 1. Spark Optimization
```python
# Optimize Spark configuration
spark.conf.set("spark.sql.adaptive.enabled", "true")
spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
spark.conf.set("spark.sql.adaptive.skewJoin.enabled", "true")
spark.conf.set("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
```

#### 2. Kafka Optimization
```properties
# Optimize Kafka configuration
num.network.threads=8
num.io.threads=16
socket.send.buffer.bytes=102400
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600
```

#### 3. JVM Optimization
```bash
# Optimize JVM settings
export SPARK_DRIVER_OPTS="-Xmx4g -XX:+UseG1GC -XX:+UseStringDeduplication"
export SPARK_EXECUTOR_OPTS="-Xmx4g -XX:+UseG1GC -XX:+UseStringDeduplication"
```

## 📞 Support

For technical support and questions:
- **Documentation**: Check this guide and README.md
- **Issues**: Create an issue in the repository
- **Email**: support@bigdata-pipeline.com
- **Slack**: #bigdata-pipeline-support

## 📝 License

This project is licensed under the MIT License - see the LICENSE file for details.

---

**Last Updated**: December 2024  
**Version**: 1.0.0  
**Maintainer**: Big Data Analytics Team
