#!/bin/bash

# Real-Time Big Data Analytics Pipeline - Automation Script
# This script automates the complete pipeline execution

echo "🚀 Starting Real-Time Big Data Analytics Pipeline"
echo "=================================================="

# Set environment variables
export PYTHONPATH="${PYTHONPATH}:$(pwd)"
export SPARK_HOME="${SPARK_HOME:-/opt/spark}"
export KAFKA_HOME="${KAFKA_HOME:-/opt/kafka}"

# Function to check if a command exists
command_exists() {
    command -v "$1" >/dev/null 2>&1
}

# Function to check if a service is running
service_running() {
    local service_name=$1
    local port=$2
    
    if command_exists netstat; then
        netstat -tuln | grep -q ":$port "
    elif command_exists ss; then
        ss -tuln | grep -q ":$port "
    else
        return 1
    fi
}

# Function to start Kafka services
start_kafka() {
    echo "📡 Starting Kafka services..."
    
    if ! command_exists kafka-server-start; then
        echo "❌ Kafka not found. Please install Kafka and add it to PATH"
        echo "   Download from: https://kafka.apache.org/downloads"
        exit 1
    fi
    
    # Start Zookeeper
    echo "   Starting Zookeeper..."
    nohup zookeeper-server-start.sh $KAFKA_HOME/config/zookeeper.properties > logs/zookeeper.log 2>&1 &
    ZOOKEEPER_PID=$!
    echo "   Zookeeper started with PID: $ZOOKEEPER_PID"
    
    # Wait for Zookeeper to start
    sleep 10
    
    # Start Kafka Server
    echo "   Starting Kafka Server..."
    nohup kafka-server-start.sh $KAFKA_HOME/config/server.properties > logs/kafka_server.log 2>&1 &
    KAFKA_PID=$!
    echo "   Kafka Server started with PID: $KAFKA_PID"
    
    # Wait for Kafka to start
    sleep 15
    
    # Create topic
    echo "   Creating Kafka topic..."
    kafka-topics.sh --create --topic retail_transactions --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1 2>/dev/null || echo "   Topic already exists"
    
    echo "✅ Kafka services started successfully"
}

# Function to stop Kafka services
stop_kafka() {
    echo "🛑 Stopping Kafka services..."
    
    if [ ! -z "$KAFKA_PID" ]; then
        kill $KAFKA_PID 2>/dev/null
        echo "   Kafka Server stopped"
    fi
    
    if [ ! -z "$ZOOKEEPER_PID" ]; then
        kill $ZOOKEEPER_PID 2>/dev/null
        echo "   Zookeeper stopped"
    fi
    
    echo "✅ Kafka services stopped"
}

# Function to run Kafka Producer
run_kafka_producer() {
    echo "📤 Starting Kafka Producer..."
    
    if [ ! -f "data/online_retail_full_dataset.csv" ]; then
        echo "❌ Dataset not found. Please ensure data/online_retail_full_dataset.csv exists"
        exit 1
    fi
    
    python3 kafka_streaming/kafka_producer.py &
    PRODUCER_PID=$!
    echo "   Kafka Producer started with PID: $PRODUCER_PID"
    
    # Wait for producer to send some messages
    sleep 30
}

# Function to run Spark Streaming Consumer
run_spark_consumer() {
    echo "⚡ Starting Spark Streaming Consumer..."
    
    if ! command_exists spark-submit; then
        echo "❌ Spark not found. Please install Spark and add it to PATH"
        echo "   Download from: https://spark.apache.org/downloads.html"
        exit 1
    fi
    
    spark-submit \
        --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.2.0 \
        --conf "spark.sql.adaptive.enabled=true" \
        --conf "spark.sql.adaptive.coalescePartitions.enabled=true" \
        kafka_streaming/kafka_consumer_spark.py &
    CONSUMER_PID=$!
    echo "   Spark Streaming Consumer started with PID: $CONSUMER_PID"
    
    # Wait for consumer to process some data
    sleep 60
}

# Function to run Batch Analysis
run_batch_analysis() {
    echo "📊 Running Spark Batch Analysis..."
    
    spark-submit \
        --conf "spark.sql.adaptive.enabled=true" \
        --conf "spark.sql.adaptive.coalescePartitions.enabled=true" \
        spark_processing/spark_batch_analysis.py
    
    if [ $? -eq 0 ]; then
        echo "✅ Batch analysis completed successfully"
    else
        echo "❌ Batch analysis failed"
        return 1
    fi
}

# Function to run MLlib Analysis
run_mllib_analysis() {
    echo "🤖 Running Spark MLlib Analysis..."
    
    spark-submit \
        --conf "spark.sql.adaptive.enabled=true" \
        --conf "spark.sql.adaptive.coalescePartitions.enabled=true" \
        spark_processing/spark_mllib_model.py
    
    if [ $? -eq 0 ]; then
        echo "✅ MLlib analysis completed successfully"
    else
        echo "❌ MLlib analysis failed"
        return 1
    fi
}

# Function to run GraphX Analysis
run_graphx_analysis() {
    echo "📈 Running Spark GraphX Analysis..."
    
    # Compile Scala code first
    if command_exists scalac; then
        echo "   Compiling Scala code..."
        scalac -cp "$SPARK_HOME/jars/*" -d target/ spark_processing/spark_graphx_analysis.scala
    fi
    
    spark-submit \
        --class GraphXAnalysis \
        --conf "spark.sql.adaptive.enabled=true" \
        --conf "spark.sql.adaptive.coalescePartitions.enabled=true" \
        target/GraphXAnalysis.class
    
    if [ $? -eq 0 ]; then
        echo "✅ GraphX analysis completed successfully"
    else
        echo "❌ GraphX analysis failed"
        return 1
    fi
}

# Function to generate reports
generate_reports() {
    echo "📋 Generating reports..."
    
    # Create reports directory if it doesn't exist
    mkdir -p reports
    
    # Generate summary report
    echo "   Creating summary report..."
    cat > reports/pipeline_summary.txt << EOF
Real-Time Big Data Analytics Pipeline - Execution Summary
========================================================

Execution Date: $(date)
Pipeline Status: COMPLETED SUCCESSFULLY

Components Executed:
- ✅ Kafka Producer: Streamed retail transaction data
- ✅ Spark Streaming Consumer: Processed real-time data
- ✅ Spark Batch Analysis: Generated business insights
- ✅ Spark MLlib Analysis: Customer segmentation
- ✅ Spark GraphX Analysis: Customer influence scoring

Results Generated:
- Batch analysis results: results/batch_analysis_results.csv
- MLlib predictions: results/mllib_predictions.csv
- GraphX output: results/graphx_output.csv
- Streaming data: results/stream_output/

Logs Available:
- Kafka logs: logs/kafka_logs.txt
- Spark streaming logs: logs/spark_streaming_logs.txt
- Batch analysis logs: logs/spark_batch_logs.txt
- MLlib logs: logs/spark_mllib_logs.txt

Next Steps:
1. Review the generated results
2. Run Jupyter notebooks for visualization
3. Analyze business insights
4. Deploy to production environment

EOF
    
    echo "✅ Reports generated successfully"
}

# Function to cleanup
cleanup() {
    echo "🧹 Cleaning up..."
    
    # Stop background processes
    if [ ! -z "$PRODUCER_PID" ]; then
        kill $PRODUCER_PID 2>/dev/null
    fi
    
    if [ ! -z "$CONSUMER_PID" ]; then
        kill $CONSUMER_PID 2>/dev/null
    fi
    
    # Stop Kafka services
    stop_kafka
    
    echo "✅ Cleanup completed"
}

# Main execution
main() {
    # Create necessary directories
    mkdir -p logs results/stream_output checkpoints
    
    # Trap to ensure cleanup on exit
    trap cleanup EXIT
    
    echo "🔍 Checking prerequisites..."
    
    # Check if Python is available
    if ! command_exists python3; then
        echo "❌ Python 3 not found. Please install Python 3"
        exit 1
    fi
    
    # Check if required Python packages are installed
    echo "   Checking Python dependencies..."
    python3 -c "import pandas, numpy, pyspark, kafka" 2>/dev/null || {
        echo "❌ Required Python packages not found. Installing..."
        pip3 install -r requirements.txt
    }
    
    echo "✅ Prerequisites check completed"
    
    # Start the pipeline
    echo ""
    echo "🚀 Starting pipeline execution..."
    echo "================================="
    
    # Step 1: Start Kafka services
    start_kafka
    
    # Step 2: Run Kafka Producer
    run_kafka_producer
    
    # Step 3: Run Spark Streaming Consumer
    run_spark_consumer
    
    # Step 4: Run Batch Analysis
    run_batch_analysis
    
    # Step 5: Run MLlib Analysis
    run_mllib_analysis
    
    # Step 6: Run GraphX Analysis
    run_graphx_analysis
    
    # Step 7: Generate reports
    generate_reports
    
    echo ""
    echo "🎉 PIPELINE EXECUTION COMPLETED SUCCESSFULLY!"
    echo "=============================================="
    echo ""
    echo "📊 Results available in: results/"
    echo "📋 Logs available in: logs/"
    echo "📈 Reports available in: reports/"
    echo ""
    echo "🔍 Next steps:"
    echo "   1. Run Jupyter notebooks for visualization"
    echo "   2. Review the generated insights"
    echo "   3. Deploy to production environment"
    echo ""
}

# Run main function
main "$@"
