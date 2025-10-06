#!/usr/bin/env python3
"""
Demo script để showcase các tính năng của CRM Data Warehouse
"""

import sys
import os
import pandas as pd
import sqlite3
from pathlib import Path

# Add src to path
sys.path.append('src')

from orchestrator.pipeline_orchestrator import DataWarehousePipeline

def show_data_overview():
    """Hiển thị tổng quan về dữ liệu"""
    print("📊 DATA WAREHOUSE OVERVIEW")
    print("=" * 50)
    
    # Connect to databases
    staging_db = "data/staging.db"
    warehouse_db = "data/warehouse.db"
    
    if not Path(staging_db).exists() or not Path(warehouse_db).exists():
        print("❌ Databases not found. Please run the pipeline first:")
        print("   python3 run_pipeline.py --create-sample")
        return
    
    # Show staging tables
    print("\n🗃️  STAGING TABLES:")
    with sqlite3.connect(staging_db) as conn:
        cursor = conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'stg_%'")
        staging_tables = [row[0] for row in cursor.fetchall()]
        
        for table in staging_tables:
            count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            print(f"   • {table}: {count:,} records")
    
    # Show dimensions
    print("\n📐 DIMENSION TABLES:")
    with sqlite3.connect(warehouse_db) as conn:
        cursor = conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'dim_%'")
        dim_tables = [row[0] for row in cursor.fetchall()]
        
        for table in dim_tables:
            count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            print(f"   • {table}: {count:,} records")
    
    # Show facts
    print("\n📈 FACT TABLES:")
    with sqlite3.connect(warehouse_db) as conn:
        cursor = conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name LIKE 'fact_%'")
        fact_tables = [row[0] for row in cursor.fetchall()]
        
        for table in fact_tables:
            count = conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
            print(f"   • {table}: {count:,} records")

def show_sample_analytics():
    """Hiển thị các analytics mẫu"""
    print("\n\n🔍 SAMPLE ANALYTICS")
    print("=" * 50)
    
    warehouse_db = "data/warehouse.db"
    
    with sqlite3.connect(warehouse_db) as conn:
        # Customer Analysis
        print("\n👥 TOP CUSTOMERS BY REVENUE:")
        query = """
        SELECT 
            dc.customer_name,
            SUM(fs.gross_amount) as total_revenue,
            COUNT(*) as total_orders,
            AVG(fs.gross_amount) as avg_order_value
        FROM fact_sales fs
        JOIN dim_customer dc ON fs.customer_key = dc.surrogate_key
        GROUP BY dc.customer_name, fs.customer_key
        ORDER BY total_revenue DESC
        LIMIT 5
        """
        
        df = pd.read_sql_query(query, conn)
        if not df.empty:
            df['total_revenue'] = df['total_revenue'].apply(lambda x: f"{x:,.0f} VND")
            df['avg_order_value'] = df['avg_order_value'].apply(lambda x: f"{x:,.0f} VND")
            print(df.to_string(index=False))
        
        # Product Analysis
        print("\n\n📦 TOP PRODUCTS BY SALES:")
        query = """
        SELECT 
            dp.product_name,
            dp.category,
            SUM(fs.quantity) as units_sold,
            SUM(fs.gross_amount) as revenue
        FROM fact_sales fs
        JOIN dim_product dp ON fs.product_key = dp.surrogate_key
        GROUP BY dp.product_name, dp.category, fs.product_key
        ORDER BY revenue DESC
        LIMIT 5
        """
        
        df = pd.read_sql_query(query, conn)
        if not df.empty:
            df['revenue'] = df['revenue'].apply(lambda x: f"{x:,.0f} VND")
            print(df.to_string(index=False))
        
        # Monthly Trends
        print("\n\n📅 MONTHLY SALES TRENDS:")
        query = """
        SELECT 
            year,
            month,
            COUNT(*) as total_orders,
            SUM(quantity) as total_units,
            SUM(gross_amount) as total_revenue
        FROM fact_sales
        GROUP BY year, month
        ORDER BY year, month
        """
        
        df = pd.read_sql_query(query, conn)
        if not df.empty:
            df['total_revenue'] = df['total_revenue'].apply(lambda x: f"{x:,.0f} VND")
            print(df.to_string(index=False))

def show_data_quality_report():
    """Hiển thị báo cáo chất lượng dữ liệu"""
    print("\n\n✅ DATA QUALITY REPORT")
    print("=" * 50)
    
    warehouse_db = "data/warehouse.db"
    
    with sqlite3.connect(warehouse_db) as conn:
        # Check fact_sales data quality
        print("\n📊 FACT_SALES QUALITY METRICS:")
        
        # Row count
        count = conn.execute("SELECT COUNT(*) FROM fact_sales").fetchone()[0]
        print(f"   • Total Records: {count:,}")
        
        # Null checks
        null_checks = conn.execute("""
            SELECT 
                SUM(CASE WHEN customer_key IS NULL THEN 1 ELSE 0 END) as null_customers,
                SUM(CASE WHEN product_key IS NULL THEN 1 ELSE 0 END) as null_products,
                SUM(CASE WHEN quantity IS NULL OR quantity <= 0 THEN 1 ELSE 0 END) as invalid_quantity,
                SUM(CASE WHEN gross_amount IS NULL OR gross_amount <= 0 THEN 1 ELSE 0 END) as invalid_amount
            FROM fact_sales
        """).fetchone()
        
        print(f"   • Null Customer Keys: {null_checks[0]}")
        print(f"   • Null Product Keys: {null_checks[1]}")
        print(f"   • Invalid Quantities: {null_checks[2]}")
        print(f"   • Invalid Amounts: {null_checks[3]}")
        
        # Revenue summary
        revenue_stats = conn.execute("""
            SELECT 
                MIN(gross_amount) as min_revenue,
                MAX(gross_amount) as max_revenue,
                AVG(gross_amount) as avg_revenue,
                SUM(gross_amount) as total_revenue
            FROM fact_sales
        """).fetchone()
        
        print(f"   • Min Order Value: {revenue_stats[0]:,.0f} VND")
        print(f"   • Max Order Value: {revenue_stats[1]:,.0f} VND")
        print(f"   • Avg Order Value: {revenue_stats[2]:,.0f} VND")
        print(f"   • Total Revenue: {revenue_stats[3]:,.0f} VND")

def show_pipeline_logs():
    """Hiển thị logs gần nhất"""
    print("\n\n📋 RECENT PIPELINE LOGS")
    print("=" * 50)
    
    log_files = list(Path("logs").glob("pipeline_execution_*.json"))
    if not log_files:
        print("❌ No execution logs found")
        return
    
    # Get latest log file
    latest_log = max(log_files, key=os.path.getctime)
    
    import json
    with open(latest_log, 'r', encoding='utf-8') as f:
        log_data = json.load(f)
    
    print(f"\n📄 Latest execution: {latest_log.name}")
    
    summary = log_data.get('summary', {})
    print(f"   • Status: {summary.get('pipeline_status', 'Unknown')}")
    print(f"   • Total Steps: {summary.get('total_steps', 0)}")
    print(f"   • Successful: {summary.get('successful_steps', 0)}")
    print(f"   • Failed: {summary.get('failed_steps', 0)}")
    print(f"   • Duration: {summary.get('total_duration_seconds', 0):.2f} seconds")
    print(f"   • Rows Processed: {summary.get('total_rows_processed', 0):,}")
    
    # Show step details
    print("\n📝 Step Details:")
    for step in log_data.get('execution_log', []):
        status_icon = "✅" if step['status'] == 'SUCCESS' else "❌" if step['status'] == 'FAILED' else "⚠️"
        print(f"   {status_icon} {step['step']}: {step['message']} ({step['duration_seconds']:.2f}s)")

def main():
    """Main demo function"""
    print("🎯 CRM DATA WAREHOUSE DEMO")
    print("🔥 Hệ thống tự động hóa Data Warehouse cho CRM")
    
    # Check if pipeline has been run
    if not Path("data/warehouse.db").exists():
        print("\n⚠️  Pipeline chưa được chạy. Đang chạy pipeline với sample data...")
        pipeline = DataWarehousePipeline()
        
        # Create sample data
        os.system("python3 run_pipeline.py --create-sample > /dev/null 2>&1")
        print("✅ Pipeline completed!")
    
    # Show various reports
    show_data_overview()
    show_sample_analytics()
    show_data_quality_report()
    show_pipeline_logs()
    
    print("\n\n🚀 NEXT STEPS:")
    print("=" * 50)
    print("1. 📝 Customize configs in config/ directory")
    print("2. 📊 Add your own data files to data/raw/")
    print("3. ⏰ Setup scheduling with: python3 schedule_pipeline.py")
    print("4. 🔍 Build analytics dashboards using the fact tables")
    print("5. 📈 Extend with more dimensions and facts as needed")
    
    print("\n💡 TIP: Use SQL tools to query data/warehouse.db for advanced analytics!")

if __name__ == "__main__":
    main()