#!/usr/bin/env python3
"""
Real-Time Big Data Analytics Pipeline - Monitoring Script
Monitors pipeline health, performance, and generates alerts
"""

import json
import csv
import os
import time
import psutil
import requests
from datetime import datetime, timedelta
from pathlib import Path
import logging

class PipelineMonitor:
    def __init__(self, config_file='configs/monitoring_config.json'):
        """Initialize the pipeline monitor"""
        self.config = self.load_config(config_file)
        self.setup_logging()
        self.health_status = {
            'pipeline_status': 'UNKNOWN',
            'last_update': None,
            'errors': [],
            'warnings': [],
            'metrics': {}
        }
    
    def load_config(self, config_file):
        """Load monitoring configuration"""
        default_config = {
            "monitoring": {
                "check_interval": 30,
                "alert_thresholds": {
                    "cpu_usage": 80,
                    "memory_usage": 85,
                    "disk_usage": 90,
                    "error_rate": 5
                },
                "services": {
                    "spark_master": "http://localhost:8080",
                    "kafka": "localhost:9092",
                    "zookeeper": "localhost:2181"
                },
                "log_files": [
                    "logs/spark_streaming_logs.txt",
                    "logs/kafka_logs.txt"
                ],
                "result_files": [
                    "results/batch_analysis_results.csv",
                    "results/mllib_predictions.csv",
                    "results/graphx_output.csv"
                ]
            }
        }
        
        if os.path.exists(config_file):
            with open(config_file, 'r') as f:
                return json.load(f)
        else:
            # Create default config file
            os.makedirs(os.path.dirname(config_file), exist_ok=True)
            with open(config_file, 'w') as f:
                json.dump(default_config, f, indent=2)
            return default_config
    
    def setup_logging(self):
        """Setup logging configuration"""
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(levelname)s - %(message)s',
            handlers=[
                logging.FileHandler('logs/monitoring.log'),
                logging.StreamHandler()
            ]
        )
        self.logger = logging.getLogger(__name__)
    
    def check_system_resources(self):
        """Check system resource usage"""
        try:
            cpu_percent = psutil.cpu_percent(interval=1)
            memory = psutil.virtual_memory()
            disk = psutil.disk_usage('/')
            
            metrics = {
                'cpu_usage': cpu_percent,
                'memory_usage': memory.percent,
                'memory_available': memory.available / (1024**3),  # GB
                'disk_usage': disk.percent,
                'disk_free': disk.free / (1024**3),  # GB
                'timestamp': datetime.now().isoformat()
            }
            
            # Check thresholds
            thresholds = self.config['monitoring']['alert_thresholds']
            if cpu_percent > thresholds['cpu_usage']:
                self.health_status['warnings'].append(f"High CPU usage: {cpu_percent:.1f}%")
            
            if memory.percent > thresholds['memory_usage']:
                self.health_status['warnings'].append(f"High memory usage: {memory.percent:.1f}%")
            
            if disk.percent > thresholds['disk_usage']:
                self.health_status['warnings'].append(f"High disk usage: {disk.percent:.1f}%")
            
            self.health_status['metrics']['system'] = metrics
            return metrics
            
        except Exception as e:
            self.logger.error(f"Error checking system resources: {e}")
            return None
    
    def check_spark_cluster(self):
        """Check Spark cluster health"""
        try:
            spark_url = self.config['monitoring']['services']['spark_master']
            response = requests.get(f"{spark_url}/api/v1/applications", timeout=10)
            
            if response.status_code == 200:
                apps = response.json()
                active_apps = [app for app in apps if app['status'] == 'RUNNING']
                
                metrics = {
                    'status': 'HEALTHY',
                    'active_applications': len(active_apps),
                    'total_applications': len(apps),
                    'timestamp': datetime.now().isoformat()
                }
                
                self.health_status['metrics']['spark'] = metrics
                return metrics
            else:
                self.health_status['warnings'].append(f"Spark cluster not responding: {response.status_code}")
                return None
                
        except Exception as e:
            self.health_status['warnings'].append(f"Spark cluster check failed: {e}")
            return None
    
    def check_kafka_cluster(self):
        """Check Kafka cluster health"""
        try:
            from kafka import KafkaProducer
            producer = KafkaProducer(
                bootstrap_servers=[self.config['monitoring']['services']['kafka']],
                request_timeout_ms=5000
            )
            
            # Test connection
            future = producer.send('health_check', b'test')
            future.get(timeout=5)
            producer.close()
            
            metrics = {
                'status': 'HEALTHY',
                'timestamp': datetime.now().isoformat()
            }
            
            self.health_status['metrics']['kafka'] = metrics
            return metrics
            
        except Exception as e:
            self.health_status['warnings'].append(f"Kafka cluster check failed: {e}")
            return None
    
    def check_log_files(self):
        """Check log files for errors"""
        error_count = 0
        warning_count = 0
        
        for log_file in self.config['monitoring']['log_files']:
            if os.path.exists(log_file):
                try:
                    with open(log_file, 'r') as f:
                        lines = f.readlines()
                        
                    # Check last 100 lines for errors
                    recent_lines = lines[-100:] if len(lines) > 100 else lines
                    
                    for line in recent_lines:
                        if 'ERROR' in line.upper():
                            error_count += 1
                        elif 'WARN' in line.upper():
                            warning_count += 1
                            
                except Exception as e:
                    self.logger.warning(f"Could not read log file {log_file}: {e}")
        
        metrics = {
            'error_count': error_count,
            'warning_count': warning_count,
            'timestamp': datetime.now().isoformat()
        }
        
        # Check error rate threshold
        if error_count > 0:
            error_rate = (error_count / 100) * 100  # Assuming 100 lines checked
            if error_rate > self.config['monitoring']['alert_thresholds']['error_rate']:
                self.health_status['warnings'].append(f"High error rate in logs: {error_rate:.1f}%")
        
        self.health_status['metrics']['logs'] = metrics
        return metrics
    
    def check_result_files(self):
        """Check if result files are being generated and updated"""
        stale_files = []
        missing_files = []
        
        for result_file in self.config['monitoring']['result_files']:
            if os.path.exists(result_file):
                # Check if file was updated in the last hour
                file_time = datetime.fromtimestamp(os.path.getmtime(result_file))
                if datetime.now() - file_time > timedelta(hours=1):
                    stale_files.append(result_file)
            else:
                missing_files.append(result_file)
        
        if stale_files:
            self.health_status['warnings'].append(f"Stale result files: {', '.join(stale_files)}")
        
        if missing_files:
            self.health_status['errors'].append(f"Missing result files: {', '.join(missing_files)}")
        
        metrics = {
            'stale_files': len(stale_files),
            'missing_files': len(missing_files),
            'timestamp': datetime.now().isoformat()
        }
        
        self.health_status['metrics']['results'] = metrics
        return metrics
    
    def check_data_quality(self):
        """Check data quality metrics"""
        try:
            # Load summary statistics
            if os.path.exists('results/summary_statistics.json'):
                with open('results/summary_statistics.json', 'r') as f:
                    summary = json.load(f)
                
                data_quality_score = summary.get('data_quality_score', 0)
                
                metrics = {
                    'data_quality_score': data_quality_score,
                    'total_transactions': summary.get('total_transactions', 0),
                    'total_revenue': summary.get('total_revenue', 0),
                    'timestamp': datetime.now().isoformat()
                }
                
                if data_quality_score < 90:
                    self.health_status['warnings'].append(f"Low data quality score: {data_quality_score}%")
                
                self.health_status['metrics']['data_quality'] = metrics
                return metrics
            else:
                self.health_status['warnings'].append("Summary statistics file not found")
                return None
                
        except Exception as e:
            self.logger.error(f"Error checking data quality: {e}")
            return None
    
    def generate_health_report(self):
        """Generate comprehensive health report"""
        self.health_status['last_update'] = datetime.now().isoformat()
        
        # Determine overall pipeline status
        if self.health_status['errors']:
            self.health_status['pipeline_status'] = 'ERROR'
        elif self.health_status['warnings']:
            self.health_status['pipeline_status'] = 'WARNING'
        else:
            self.health_status['pipeline_status'] = 'HEALTHY'
        
        # Save health report
        with open('results/health_report.json', 'w') as f:
            json.dump(self.health_status, f, indent=2)
        
        return self.health_status
    
    def send_alerts(self):
        """Send alerts for critical issues"""
        if self.health_status['errors']:
            self.logger.critical(f"CRITICAL ALERTS: {self.health_status['errors']}")
            # Here you could integrate with email, Slack, or other alerting systems
        
        if self.health_status['warnings']:
            self.logger.warning(f"WARNINGS: {self.health_status['warnings']}")
    
    def run_monitoring_cycle(self):
        """Run a complete monitoring cycle"""
        self.logger.info("Starting monitoring cycle...")
        
        # Clear previous status
        self.health_status['errors'] = []
        self.health_status['warnings'] = []
        
        # Run all checks
        self.check_system_resources()
        self.check_spark_cluster()
        self.check_kafka_cluster()
        self.check_log_files()
        self.check_result_files()
        self.check_data_quality()
        
        # Generate report and send alerts
        health_report = self.generate_health_report()
        self.send_alerts()
        
        # Log status
        self.logger.info(f"Pipeline status: {health_report['pipeline_status']}")
        if health_report['warnings']:
            self.logger.warning(f"Warnings: {len(health_report['warnings'])}")
        if health_report['errors']:
            self.logger.error(f"Errors: {len(health_report['errors'])}")
        
        return health_report
    
    def start_continuous_monitoring(self):
        """Start continuous monitoring"""
        self.logger.info("Starting continuous monitoring...")
        
        try:
            while True:
                self.run_monitoring_cycle()
                time.sleep(self.config['monitoring']['check_interval'])
                
        except KeyboardInterrupt:
            self.logger.info("Monitoring stopped by user")
        except Exception as e:
            self.logger.error(f"Monitoring error: {e}")

def main():
    """Main function"""
    print("🔍 Real-Time Big Data Analytics Pipeline Monitor")
    print("=" * 60)
    
    # Create logs directory
    os.makedirs('logs', exist_ok=True)
    os.makedirs('results', exist_ok=True)
    
    # Initialize monitor
    monitor = PipelineMonitor()
    
    # Run single monitoring cycle
    health_report = monitor.run_monitoring_cycle()
    
    # Print summary
    print(f"\n📊 Pipeline Status: {health_report['pipeline_status']}")
    print(f"⏰ Last Update: {health_report['last_update']}")
    
    if health_report['warnings']:
        print(f"\n⚠️  Warnings ({len(health_report['warnings'])}):")
        for warning in health_report['warnings']:
            print(f"   • {warning}")
    
    if health_report['errors']:
        print(f"\n❌ Errors ({len(health_report['errors'])}):")
        for error in health_report['errors']:
            print(f"   • {error}")
    
    # Print metrics summary
    print(f"\n📈 Key Metrics:")
    if 'system' in health_report['metrics']:
        sys_metrics = health_report['metrics']['system']
        print(f"   • CPU Usage: {sys_metrics['cpu_usage']:.1f}%")
        print(f"   • Memory Usage: {sys_metrics['memory_usage']:.1f}%")
        print(f"   • Disk Usage: {sys_metrics['disk_usage']:.1f}%")
    
    if 'data_quality' in health_report['metrics']:
        dq_metrics = health_report['metrics']['data_quality']
        print(f"   • Data Quality Score: {dq_metrics['data_quality_score']}%")
        print(f"   • Total Transactions: {dq_metrics['total_transactions']:,}")
        print(f"   • Total Revenue: ${dq_metrics['total_revenue']:,.2f}")
    
    print(f"\n📋 Health report saved to: results/health_report.json")
    print(f"📝 Monitoring logs: logs/monitoring.log")

if __name__ == "__main__":
    main()
