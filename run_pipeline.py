#!/usr/bin/env python3
"""
Script chính để chạy Data Warehouse Pipeline
Sử dụng: python run_pipeline.py [options]
"""

import sys
import os
import argparse
import logging
from datetime import datetime
from pathlib import Path

# Add src to path
sys.path.append('src')

from orchestrator.pipeline_orchestrator import DataWarehousePipeline

def setup_directories():
    """Tạo các thư mục cần thiết"""
    directories = [
        "data/raw",
        "data/processed", 
        "data/backups",
        "logs",
        "config"
    ]
    
    for directory in directories:
        Path(directory).mkdir(parents=True, exist_ok=True)

def create_sample_data():
    """Tạo sample data để test"""
    import pandas as pd
    
    print("📝 Creating sample data for testing...")
    
    # Sample customers
    customers_data = {
        'customer_id': [1, 2, 3, 4, 5],
        'customer_name': ['Nguyen Van A', 'Tran Thi B', 'Le Van C', 'Pham Thi D', 'Hoang Van E'],
        'email': ['a@email.com', 'b@email.com', 'c@email.com', 'd@email.com', 'e@email.com'],
        'phone': ['0901234567', '0912345678', '0923456789', '0934567890', '0945678901'],
        'address': ['123 ABC St', '456 DEF St', '789 GHI St', '012 JKL St', '345 MNO St'],
        'city': ['Ho Chi Minh', 'Ha Noi', 'Da Nang', 'Can Tho', 'Hai Phong'],
        'country': ['Vietnam', 'Vietnam', 'Vietnam', 'Vietnam', 'Vietnam'],
        'customer_segment': ['Premium', 'Standard', 'Premium', 'Standard', 'Basic'],
        'registration_date': ['2023-01-15', '2023-02-20', '2023-03-10', '2023-04-05', '2023-05-12']
    }
    
    # Sample products
    products_data = {
        'product_id': [101, 102, 103, 104, 105],
        'product_name': ['Laptop Dell', 'iPhone 14', 'Samsung TV', 'Nike Shoes', 'Adidas Shirt'],
        'category': ['Electronics', 'Electronics', 'Electronics', 'Fashion', 'Fashion'],
        'subcategory': ['Computer', 'Phone', 'TV', 'Shoes', 'Clothing'],
        'brand': ['Dell', 'Apple', 'Samsung', 'Nike', 'Adidas'],
        'price': [15000000, 25000000, 12000000, 2500000, 800000],
        'cost': [12000000, 20000000, 9000000, 1500000, 400000],
        'description': ['Laptop gaming', 'Smartphone cao cấp', 'Smart TV 55 inch', 'Giày thể thao', 'Áo thun thể thao'],
        'status': ['Active', 'Active', 'Active', 'Active', 'Active']
    }
    
    # Sample orders
    orders_data = {
        'order_id': [1001, 1002, 1003, 1004, 1005],
        'customer_id': [1, 2, 3, 1, 4],
        'order_date': ['2024-01-15', '2024-01-16', '2024-01-17', '2024-01-18', '2024-01-19'],
        'ship_date': ['2024-01-17', '2024-01-18', '2024-01-19', '2024-01-20', '2024-01-21'],
        'status': ['Completed', 'Completed', 'Shipped', 'Completed', 'Processing']
    }
    
    # Sample order items
    order_items_data = {
        'order_item_id': [1, 2, 3, 4, 5, 6],
        'order_id': [1001, 1001, 1002, 1003, 1004, 1005],
        'customer_id': [1, 1, 2, 3, 1, 4],
        'product_id': [101, 105, 102, 103, 104, 105],
        'quantity': [1, 2, 1, 1, 1, 3],
        'unit_price': [15000000, 800000, 25000000, 12000000, 2500000, 800000],
        'discount_amount': [500000, 0, 1000000, 500000, 100000, 50000],
        'tax_amount': [1450000, 160000, 2400000, 1150000, 240000, 225000],
        'order_date': ['2024-01-15', '2024-01-15', '2024-01-16', '2024-01-17', '2024-01-18', '2024-01-19'],
        'ship_date': ['2024-01-17', '2024-01-17', '2024-01-18', '2024-01-19', '2024-01-20', '2024-01-21']
    }
    
    # Save to CSV
    pd.DataFrame(customers_data).to_csv('data/raw/customers.csv', index=False)
    pd.DataFrame(products_data).to_csv('data/raw/products.csv', index=False)
    pd.DataFrame(orders_data).to_csv('data/raw/orders.csv', index=False)
    pd.DataFrame(order_items_data).to_csv('data/raw/order_items.csv', index=False)
    
    print("✅ Sample data created successfully!")

def main():
    """Main function"""
    parser = argparse.ArgumentParser(description='CRM Data Warehouse Pipeline')
    parser.add_argument('--create-sample', action='store_true', 
                       help='Tạo sample data để test')
    parser.add_argument('--config', default='config/pipeline_config.json',
                       help='Path to pipeline config file')
    parser.add_argument('--verbose', '-v', action='store_true',
                       help='Enable verbose logging')
    
    args = parser.parse_args()
    
    # Setup logging level
    if args.verbose:
        logging.getLogger().setLevel(logging.DEBUG)
    
    print("🚀 CRM Data Warehouse Pipeline")
    print("=" * 50)
    
    # Setup directories
    setup_directories()
    
    # Create sample data if requested
    if args.create_sample:
        create_sample_data()
        print()
    
    # Run pipeline
    try:
        print(f"📋 Using config: {args.config}")
        pipeline = DataWarehousePipeline(config_path=args.config)
        
        print("🔄 Starting pipeline execution...")
        success = pipeline.run_full_pipeline()
        
        if success:
            print("\n🎉 Pipeline completed successfully!")
            print("\n📊 Results:")
            print(f"  - Staging tables: {len(pipeline.staging_manager.list_staging_tables())}")
            print(f"  - Dimensions: {len(pipeline.dimension_builder.list_dimensions())}")
            print(f"  - Facts: {len(pipeline.fact_builder.list_facts())}")
            
            # Show sample data from fact table
            fact_sales = pipeline.fact_builder.get_fact('fact_sales')
            if fact_sales is not None and not fact_sales.empty:
                print(f"  - Fact Sales records: {len(fact_sales)}")
                print("\n📈 Sample from fact_sales:")
                print(fact_sales.head().to_string(index=False))
            
            return 0
        else:
            print("\n💥 Pipeline failed! Check logs for details.")
            return 1
            
    except KeyboardInterrupt:
        print("\n⏹️  Pipeline interrupted by user")
        return 1
    except Exception as e:
        print(f"\n❌ Pipeline error: {str(e)}")
        return 1

if __name__ == "__main__":
    exit(main())