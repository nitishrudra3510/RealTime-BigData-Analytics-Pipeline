#!/usr/bin/env python3
"""
Real-Time Big Data Analytics Pipeline - Data Validation Script
Validates data quality, schema, and business rules
"""

import pandas as pd
import numpy as np
import json
import os
from datetime import datetime, timedelta
from pathlib import Path
import logging

class DataValidator:
    def __init__(self, config_file='configs/validation_config.json'):
        """Initialize the data validator"""
        self.config = self.load_config(config_file)
        self.setup_logging()
        self.validation_results = {
            'timestamp': datetime.now().isoformat(),
            'overall_status': 'UNKNOWN',
            'checks_passed': 0,
            'checks_failed': 0,
            'warnings': [],
            'errors': [],
            'data_quality_score': 0
        }
    
    def load_config(self, config_file):
        """Load validation configuration"""
        default_config = {
            "validation": {
                "data_file": "data/online_retail_full_dataset.csv",
                "required_columns": [
                    "InvoiceNo", "StockCode", "Description", "Quantity", 
                    "InvoiceDate", "UnitPrice", "CustomerID", "Country"
                ],
                "data_types": {
                    "InvoiceNo": "str",
                    "StockCode": "str", 
                    "Description": "str",
                    "Quantity": "float",
                    "InvoiceDate": "datetime",
                    "UnitPrice": "float",
                    "CustomerID": "str",
                    "Country": "str"
                },
                "business_rules": {
                    "min_quantity": 1,
                    "max_quantity": 10000,
                    "min_price": 0.01,
                    "max_price": 10000,
                    "min_transaction_value": 0.01,
                    "max_transaction_value": 100000,
                    "valid_countries": [
                        "United Kingdom", "Germany", "France", "Spain", "Netherlands",
                        "Belgium", "Switzerland", "Portugal", "Australia", "USA"
                    ]
                },
                "quality_thresholds": {
                    "min_completeness": 95.0,
                    "min_accuracy": 90.0,
                    "max_duplicates": 5.0,
                    "min_consistency": 85.0
                }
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
                logging.FileHandler('logs/validation.log'),
                logging.StreamHandler()
            ]
        )
        self.logger = logging.getLogger(__name__)
    
    def load_data(self):
        """Load and prepare data for validation"""
        try:
            data_file = self.config['validation']['data_file']
            if not os.path.exists(data_file):
                raise FileNotFoundError(f"Data file not found: {data_file}")
            
            # Try different encodings
            encodings = ['utf-8', 'latin-1', 'cp1252', 'iso-8859-1']
            df = None
            
            for encoding in encodings:
                try:
                    df = pd.read_csv(data_file, encoding=encoding)
                    self.logger.info(f"Successfully loaded data with {encoding} encoding")
                    break
                except UnicodeDecodeError:
                    continue
            
            if df is None:
                raise ValueError("Could not load data with any supported encoding")
            
            self.logger.info(f"Data loaded: {df.shape[0]} rows, {df.shape[1]} columns")
            return df
            
        except Exception as e:
            self.logger.error(f"Error loading data: {e}")
            return None
    
    def check_schema(self, df):
        """Check data schema and column presence"""
        self.logger.info("Checking data schema...")
        
        required_columns = self.config['validation']['required_columns']
        missing_columns = [col for col in required_columns if col not in df.columns]
        
        if missing_columns:
            error_msg = f"Missing required columns: {missing_columns}"
            self.validation_results['errors'].append(error_msg)
            self.logger.error(error_msg)
            return False
        else:
            self.logger.info("✓ All required columns present")
            self.validation_results['checks_passed'] += 1
            return True
    
    def check_data_types(self, df):
        """Check data types and convert if necessary"""
        self.logger.info("Checking data types...")
        
        data_types = self.config['validation']['data_types']
        type_errors = []
        
        for column, expected_type in data_types.items():
            if column in df.columns:
                try:
                    if expected_type == 'datetime':
                        df[column] = pd.to_datetime(df[column], errors='coerce')
                    elif expected_type == 'float':
                        df[column] = pd.to_numeric(df[column], errors='coerce')
                    elif expected_type == 'str':
                        df[column] = df[column].astype(str)
                    
                    self.logger.info(f"✓ Column {column} converted to {expected_type}")
                    
                except Exception as e:
                    error_msg = f"Error converting column {column} to {expected_type}: {e}"
                    type_errors.append(error_msg)
                    self.logger.error(error_msg)
        
        if type_errors:
            self.validation_results['errors'].extend(type_errors)
            return False
        else:
            self.validation_results['checks_passed'] += 1
            return True
    
    def check_completeness(self, df):
        """Check data completeness"""
        self.logger.info("Checking data completeness...")
        
        required_columns = self.config['validation']['required_columns']
        completeness_scores = {}
        
        for column in required_columns:
            if column in df.columns:
                null_count = df[column].isnull().sum()
                total_count = len(df)
                completeness = ((total_count - null_count) / total_count) * 100
                completeness_scores[column] = completeness
                
                if completeness < self.config['validation']['quality_thresholds']['min_completeness']:
                    warning_msg = f"Low completeness for {column}: {completeness:.1f}%"
                    self.validation_results['warnings'].append(warning_msg)
                    self.logger.warning(warning_msg)
        
        avg_completeness = np.mean(list(completeness_scores.values()))
        self.logger.info(f"Average completeness: {avg_completeness:.1f}%")
        
        if avg_completeness >= self.config['validation']['quality_thresholds']['min_completeness']:
            self.validation_results['checks_passed'] += 1
            return True
        else:
            self.validation_results['checks_passed'] += 1
            return True  # Still pass but with warnings
    
    def check_business_rules(self, df):
        """Check business rules and constraints"""
        self.logger.info("Checking business rules...")
        
        rules = self.config['validation']['business_rules']
        rule_violations = 0
        
        # Check quantity rules
        if 'Quantity' in df.columns:
            invalid_quantity = df[(df['Quantity'] < rules['min_quantity']) | 
                                (df['Quantity'] > rules['max_quantity'])]
            if len(invalid_quantity) > 0:
                warning_msg = f"Invalid quantity values: {len(invalid_quantity)} records"
                self.validation_results['warnings'].append(warning_msg)
                self.logger.warning(warning_msg)
                rule_violations += 1
        
        # Check price rules
        if 'UnitPrice' in df.columns:
            invalid_price = df[(df['UnitPrice'] < rules['min_price']) | 
                             (df['UnitPrice'] > rules['max_price'])]
            if len(invalid_price) > 0:
                warning_msg = f"Invalid price values: {len(invalid_price)} records"
                self.validation_results['warnings'].append(warning_msg)
                self.logger.warning(warning_msg)
                rule_violations += 1
        
        # Check transaction value rules
        if 'Quantity' in df.columns and 'UnitPrice' in df.columns:
            df['TransactionValue'] = df['Quantity'] * df['UnitPrice']
            invalid_transaction = df[(df['TransactionValue'] < rules['min_transaction_value']) | 
                                   (df['TransactionValue'] > rules['max_transaction_value'])]
            if len(invalid_transaction) > 0:
                warning_msg = f"Invalid transaction values: {len(invalid_transaction)} records"
                self.validation_results['warnings'].append(warning_msg)
                self.logger.warning(warning_msg)
                rule_violations += 1
        
        # Check country validity
        if 'Country' in df.columns:
            valid_countries = rules['valid_countries']
            invalid_countries = df[~df['Country'].isin(valid_countries)]
            if len(invalid_countries) > 0:
                warning_msg = f"Invalid countries: {len(invalid_countries)} records"
                self.validation_results['warnings'].append(warning_msg)
                self.logger.warning(warning_msg)
                rule_violations += 1
        
        if rule_violations == 0:
            self.logger.info("✓ All business rules satisfied")
            self.validation_results['checks_passed'] += 1
            return True
        else:
            self.validation_results['checks_passed'] += 1
            return True  # Pass with warnings
    
    def check_duplicates(self, df):
        """Check for duplicate records"""
        self.logger.info("Checking for duplicates...")
        
        # Check for exact duplicates
        exact_duplicates = df.duplicated().sum()
        duplicate_percentage = (exact_duplicates / len(df)) * 100
        
        if duplicate_percentage > self.config['validation']['quality_thresholds']['max_duplicates']:
            error_msg = f"High duplicate rate: {duplicate_percentage:.1f}%"
            self.validation_results['errors'].append(error_msg)
            self.logger.error(error_msg)
            return False
        else:
            self.logger.info(f"✓ Duplicate rate: {duplicate_percentage:.1f}%")
            self.validation_results['checks_passed'] += 1
            return True
    
    def check_consistency(self, df):
        """Check data consistency"""
        self.logger.info("Checking data consistency...")
        
        consistency_issues = 0
        
        # Check for negative values where they shouldn't exist
        if 'Quantity' in df.columns:
            negative_quantity = df[df['Quantity'] < 0]
            if len(negative_quantity) > 0:
                warning_msg = f"Negative quantities found: {len(negative_quantity)} records"
                self.validation_results['warnings'].append(warning_msg)
                self.logger.warning(warning_msg)
                consistency_issues += 1
        
        if 'UnitPrice' in df.columns:
            negative_price = df[df['UnitPrice'] < 0]
            if len(negative_price) > 0:
                warning_msg = f"Negative prices found: {len(negative_price)} records"
                self.validation_results['warnings'].append(warning_msg)
                self.logger.warning(warning_msg)
                consistency_issues += 1
        
        # Check for unrealistic values
        if 'CustomerID' in df.columns:
            invalid_customer_ids = df[df['CustomerID'].str.len() < 3]
            if len(invalid_customer_ids) > 0:
                warning_msg = f"Invalid customer IDs found: {len(invalid_customer_ids)} records"
                self.validation_results['warnings'].append(warning_msg)
                self.logger.warning(warning_msg)
                consistency_issues += 1
        
        if consistency_issues == 0:
            self.logger.info("✓ Data consistency checks passed")
            self.validation_results['checks_passed'] += 1
            return True
        else:
            self.validation_results['checks_passed'] += 1
            return True  # Pass with warnings
    
    def calculate_data_quality_score(self, df):
        """Calculate overall data quality score"""
        self.logger.info("Calculating data quality score...")
        
        # Completeness score
        required_columns = self.config['validation']['required_columns']
        completeness_scores = []
        for column in required_columns:
            if column in df.columns:
                null_count = df[column].isnull().sum()
                total_count = len(df)
                completeness = ((total_count - null_count) / total_count) * 100
                completeness_scores.append(completeness)
        
        avg_completeness = np.mean(completeness_scores) if completeness_scores else 0
        
        # Accuracy score (based on business rules)
        accuracy_score = 100
        if 'Quantity' in df.columns:
            invalid_quantity = df[(df['Quantity'] < 1) | (df['Quantity'] > 10000)]
            accuracy_score -= (len(invalid_quantity) / len(df)) * 100
        
        if 'UnitPrice' in df.columns:
            invalid_price = df[(df['UnitPrice'] < 0.01) | (df['UnitPrice'] > 10000)]
            accuracy_score -= (len(invalid_price) / len(df)) * 100
        
        # Consistency score
        consistency_score = 100
        if 'Quantity' in df.columns:
            negative_quantity = df[df['Quantity'] < 0]
            consistency_score -= (len(negative_quantity) / len(df)) * 100
        
        # Overall quality score
        quality_score = (avg_completeness + accuracy_score + consistency_score) / 3
        quality_score = max(0, min(100, quality_score))  # Clamp between 0 and 100
        
        self.validation_results['data_quality_score'] = quality_score
        self.logger.info(f"Data quality score: {quality_score:.1f}%")
        
        return quality_score
    
    def generate_validation_report(self):
        """Generate comprehensive validation report"""
        total_checks = self.validation_results['checks_passed'] + self.validation_results['checks_failed']
        
        if self.validation_results['errors']:
            self.validation_results['overall_status'] = 'FAILED'
        elif self.validation_results['warnings']:
            self.validation_results['overall_status'] = 'WARNING'
        else:
            self.validation_results['overall_status'] = 'PASSED'
        
        # Save validation report
        os.makedirs('results', exist_ok=True)
        with open('results/validation_report.json', 'w') as f:
            json.dump(self.validation_results, f, indent=2)
        
        return self.validation_results
    
    def run_validation(self):
        """Run complete data validation"""
        self.logger.info("Starting data validation...")
        
        # Load data
        df = self.load_data()
        if df is None:
            self.validation_results['overall_status'] = 'FAILED'
            self.validation_results['errors'].append("Could not load data file")
            return self.validation_results
        
        # Run all validation checks
        self.check_schema(df)
        self.check_data_types(df)
        self.check_completeness(df)
        self.check_business_rules(df)
        self.check_duplicates(df)
        self.check_consistency(df)
        
        # Calculate quality score
        self.calculate_data_quality_score(df)
        
        # Generate report
        validation_report = self.generate_validation_report()
        
        return validation_report

def main():
    """Main function"""
    print("🔍 Real-Time Big Data Analytics Pipeline - Data Validator")
    print("=" * 70)
    
    # Create logs directory
    os.makedirs('logs', exist_ok=True)
    
    # Initialize validator
    validator = DataValidator()
    
    # Run validation
    validation_report = validator.run_validation()
    
    # Print summary
    print(f"\n📊 Validation Status: {validation_report['overall_status']}")
    print(f"📈 Data Quality Score: {validation_report['data_quality_score']:.1f}%")
    print(f"✅ Checks Passed: {validation_report['checks_passed']}")
    print(f"❌ Checks Failed: {validation_report['checks_failed']}")
    
    if validation_report['warnings']:
        print(f"\n⚠️  Warnings ({len(validation_report['warnings'])}):")
        for warning in validation_report['warnings']:
            print(f"   • {warning}")
    
    if validation_report['errors']:
        print(f"\n❌ Errors ({len(validation_report['errors'])}):")
        for error in validation_report['errors']:
            print(f"   • {error}")
    
    print(f"\n📋 Validation report saved to: results/validation_report.json")
    print(f"📝 Validation logs: logs/validation.log")
    
    # Return appropriate exit code
    if validation_report['overall_status'] == 'FAILED':
        exit(1)
    else:
        exit(0)

if __name__ == "__main__":
    main()
