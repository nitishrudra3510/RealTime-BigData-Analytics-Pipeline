#!/usr/bin/env python3
"""
Pipeline Verification Script
Verifies that all components of the Real-Time Big Data Analytics Pipeline are properly set up
"""

import os
import sys
import json
import yaml
import pandas as pd
from pathlib import Path

def print_header(title):
    """Print a formatted header"""
    print("\n" + "=" * 60)
    print(f" {title}")
    print("=" * 60)

def print_status(item, status, details=""):
    """Print status with emoji"""
    status_emoji = "✅" if status else "❌"
    print(f"{status_emoji} {item}")
    if details:
        print(f"   {details}")

def check_directory_structure():
    """Check if all required directories exist"""
    print_header("DIRECTORY STRUCTURE VERIFICATION")
    
    required_dirs = [
        "data",
        "kafka_streaming", 
        "spark_processing",
        "notebooks",
        "configs",
        "logs",
        "results",
        "reports"
    ]
    
    all_good = True
    for dir_name in required_dirs:
        exists = os.path.exists(dir_name)
        print_status(f"Directory: {dir_name}", exists)
        if not exists:
            all_good = False
    
    return all_good

def check_data_files():
    """Check if required data files exist"""
    print_header("DATA FILES VERIFICATION")
    
    data_files = [
        "data/online_retail_full_dataset.csv"
    ]
    
    all_good = True
    for file_path in data_files:
        exists = os.path.exists(file_path)
        size = os.path.getsize(file_path) if exists else 0
        print_status(f"File: {file_path}", exists, f"Size: {size:,} bytes" if exists else "Missing")
        if not exists:
            all_good = False
    
    return all_good

def check_config_files():
    """Check if configuration files exist and are valid"""
    print_header("CONFIGURATION FILES VERIFICATION")
    
    config_files = [
        ("configs/kafka_config.json", "JSON"),
        ("configs/spark_config.yaml", "YAML")
    ]
    
    all_good = True
    for file_path, file_type in config_files:
        exists = os.path.exists(file_path)
        print_status(f"Config: {file_path}", exists)
        
        if exists:
            try:
                with open(file_path, 'r') as f:
                    if file_type == "JSON":
                        json.load(f)
                    elif file_type == "YAML":
                        yaml.safe_load(f)
                print_status(f"  Valid {file_type}", True)
            except Exception as e:
                print_status(f"  Valid {file_type}", False, str(e))
                all_good = False
        else:
            all_good = False
    
    return all_good

def check_python_scripts():
    """Check if Python scripts exist and are valid"""
    print_header("PYTHON SCRIPTS VERIFICATION")
    
    python_scripts = [
        "kafka_streaming/kafka_producer.py",
        "kafka_streaming/kafka_consumer_spark.py",
        "spark_processing/spark_batch_analysis.py",
        "spark_processing/spark_mllib_model.py"
    ]
    
    all_good = True
    for script_path in python_scripts:
        exists = os.path.exists(script_path)
        print_status(f"Script: {script_path}", exists)
        
        if exists:
            try:
                with open(script_path, 'r') as f:
                    content = f.read()
                    # Basic syntax check
                    compile(content, script_path, 'exec')
                print_status(f"  Valid Python syntax", True)
            except Exception as e:
                print_status(f"  Valid Python syntax", False, str(e))
                all_good = False
        else:
            all_good = False
    
    return all_good

def check_scala_scripts():
    """Check if Scala scripts exist"""
    print_header("SCALA SCRIPTS VERIFICATION")
    
    scala_scripts = [
        "spark_processing/spark_graphx_analysis.scala"
    ]
    
    all_good = True
    for script_path in scala_scripts:
        exists = os.path.exists(script_path)
        print_status(f"Script: {script_path}", exists)
        if not exists:
            all_good = False
    
    return all_good

def check_notebooks():
    """Check if Jupyter notebooks exist"""
    print_header("JUPYTER NOTEBOOKS VERIFICATION")
    
    notebooks = [
        "notebooks/data_exploration.ipynb",
        "notebooks/visualization.ipynb"
    ]
    
    all_good = True
    for notebook_path in notebooks:
        exists = os.path.exists(notebook_path)
        print_status(f"Notebook: {notebook_path}", exists)
        if not exists:
            all_good = False
    
    return all_good

def check_log_files():
    """Check if log files exist"""
    print_header("LOG FILES VERIFICATION")
    
    log_files = [
        "logs/kafka_logs.txt",
        "logs/spark_streaming_logs.txt"
    ]
    
    all_good = True
    for log_path in log_files:
        exists = os.path.exists(log_path)
        size = os.path.getsize(log_path) if exists else 0
        print_status(f"Log: {log_path}", exists, f"Size: {size:,} bytes" if exists else "Missing")
        if not exists:
            all_good = False
    
    return all_good

def check_result_files():
    """Check if result files exist"""
    print_header("RESULT FILES VERIFICATION")
    
    result_files = [
        "results/batch_analysis_results.csv",
        "results/mllib_predictions.csv",
        "results/graphx_output.csv"
    ]
    
    all_good = True
    for result_path in result_files:
        exists = os.path.exists(result_path)
        size = os.path.getsize(result_path) if exists else 0
        print_status(f"Result: {result_path}", exists, f"Size: {size:,} bytes" if exists else "Missing")
        if not exists:
            all_good = False
    
    return all_good

def check_requirements():
    """Check if requirements.txt exists"""
    print_header("DEPENDENCIES VERIFICATION")
    
    requirements_file = "requirements.txt"
    exists = os.path.exists(requirements_file)
    print_status(f"File: {requirements_file}", exists)
    
    if exists:
        try:
            with open(requirements_file, 'r') as f:
                requirements = f.read().strip().split('\n')
            print_status(f"  Dependencies listed", True, f"Count: {len(requirements)}")
        except Exception as e:
            print_status(f"  Dependencies listed", False, str(e))
            exists = False
    
    return exists

def check_automation_scripts():
    """Check if automation scripts exist"""
    print_header("AUTOMATION SCRIPTS VERIFICATION")
    
    scripts = [
        "run_pipeline.sh",
        "verify_pipeline.py"
    ]
    
    all_good = True
    for script_path in scripts:
        exists = os.path.exists(script_path)
        print_status(f"Script: {script_path}", exists)
        if not exists:
            all_good = False
    
    return all_good

def check_documentation():
    """Check if documentation exists"""
    print_header("DOCUMENTATION VERIFICATION")
    
    doc_files = [
        "README.md"
    ]
    
    all_good = True
    for doc_path in doc_files:
        exists = os.path.exists(doc_path)
        size = os.path.getsize(doc_path) if exists else 0
        print_status(f"Documentation: {doc_path}", exists, f"Size: {size:,} bytes" if exists else "Missing")
        if not exists:
            all_good = False
    
    return all_good

def generate_summary_report(results):
    """Generate a summary report"""
    print_header("PIPELINE VERIFICATION SUMMARY")
    
    total_checks = len(results)
    passed_checks = sum(1 for result in results.values() if result)
    failed_checks = total_checks - passed_checks
    
    print(f"Total Checks: {total_checks}")
    print(f"Passed: {passed_checks} ✅")
    print(f"Failed: {failed_checks} ❌")
    print(f"Success Rate: {(passed_checks/total_checks)*100:.1f}%")
    
    print("\nDetailed Results:")
    for check_name, result in results.items():
        status = "✅ PASS" if result else "❌ FAIL"
        print(f"  {check_name}: {status}")
    
    if failed_checks == 0:
        print("\n🎉 ALL CHECKS PASSED! Pipeline is ready for execution.")
        return True
    else:
        print(f"\n⚠️  {failed_checks} checks failed. Please fix the issues before running the pipeline.")
        return False

def main():
    """Main verification function"""
    print("🔍 Real-Time Big Data Analytics Pipeline - Verification Script")
    print("=" * 70)
    
    # Run all checks
    results = {
        "Directory Structure": check_directory_structure(),
        "Data Files": check_data_files(),
        "Configuration Files": check_config_files(),
        "Python Scripts": check_python_scripts(),
        "Scala Scripts": check_scala_scripts(),
        "Jupyter Notebooks": check_notebooks(),
        "Log Files": check_log_files(),
        "Result Files": check_result_files(),
        "Dependencies": check_requirements(),
        "Automation Scripts": check_automation_scripts(),
        "Documentation": check_documentation()
    }
    
    # Generate summary
    success = generate_summary_report(results)
    
    # Exit with appropriate code
    sys.exit(0 if success else 1)

if __name__ == "__main__":
    main()
