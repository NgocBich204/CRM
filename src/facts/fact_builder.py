"""
Fact tables builder for CRM ETL system
"""
import pandas as pd
from typing import Dict, List, Optional, Any
from datetime import datetime
from src.utils.database_connector import DatabaseConnector
from src.utils.logger import get_etl_logger

class FactBuilder:
    """Class to build and manage fact tables"""
    
    def __init__(self, config_path: str = "config/database.yaml"):
        self.logger = get_etl_logger("facts")
        self.db_connector = DatabaseConnector(config_path)
        self.fact_prefix = "fact_"
    
    def create_sales_fact(self) -> bool:
        """Create sales fact table"""
        try:
            self.logger.info("Creating sales fact table")
            
            create_sql = """
            CREATE TABLE IF NOT EXISTS fact_sales (
                sales_key SERIAL PRIMARY KEY,
                
                -- Foreign keys to dimensions
                customer_key INTEGER REFERENCES dim_customer(customer_key),
                product_key INTEGER REFERENCES dim_product(product_key),
                order_date_key INTEGER REFERENCES dim_date(date_key),
                ship_date_key INTEGER REFERENCES dim_date(date_key),
                
                -- Business keys
                order_id VARCHAR(50),
                order_line_id VARCHAR(50),
                transaction_id VARCHAR(50),
                
                -- Measures
                quantity INTEGER,
                unit_price DECIMAL(10,2),
                discount_amount DECIMAL(10,2) DEFAULT 0,
                tax_amount DECIMAL(10,2) DEFAULT 0,
                total_amount DECIMAL(12,2),
                cost_amount DECIMAL(12,2),
                profit_amount DECIMAL(12,2),
                
                -- Additional attributes
                sales_channel VARCHAR(50),
                promotion_code VARCHAR(20),
                payment_method VARCHAR(30),
                shipping_method VARCHAR(30),
                order_status VARCHAR(20),
                
                -- ETL metadata
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                etl_batch_id VARCHAR(50),
                
                UNIQUE(order_id, order_line_id)
            );
            
            -- Create indexes for performance
            CREATE INDEX IF NOT EXISTS idx_fact_sales_customer ON fact_sales(customer_key);
            CREATE INDEX IF NOT EXISTS idx_fact_sales_product ON fact_sales(product_key);
            CREATE INDEX IF NOT EXISTS idx_fact_sales_order_date ON fact_sales(order_date_key);
            CREATE INDEX IF NOT EXISTS idx_fact_sales_order_id ON fact_sales(order_id);
            CREATE INDEX IF NOT EXISTS idx_fact_sales_batch ON fact_sales(etl_batch_id);
            """
            
            return self.db_connector.execute_non_query(create_sql)
            
        except Exception as e:
            self.logger.error(f"Error creating sales fact table: {e}")
            return False
    
    def create_customer_behavior_fact(self) -> bool:
        """Create customer behavior fact table"""
        try:
            self.logger.info("Creating customer behavior fact table")
            
            create_sql = """
            CREATE TABLE IF NOT EXISTS fact_customer_behavior (
                behavior_key SERIAL PRIMARY KEY,
                
                -- Foreign keys to dimensions
                customer_key INTEGER REFERENCES dim_customer(customer_key),
                behavior_date_key INTEGER REFERENCES dim_date(date_key),
                
                -- Business keys
                session_id VARCHAR(100),
                customer_id VARCHAR(50),
                
                -- Behavior measures
                page_views INTEGER DEFAULT 0,
                session_duration_minutes INTEGER DEFAULT 0,
                products_viewed INTEGER DEFAULT 0,
                products_added_to_cart INTEGER DEFAULT 0,
                products_purchased INTEGER DEFAULT 0,
                cart_abandonment_flag BOOLEAN DEFAULT FALSE,
                
                -- Engagement metrics
                email_opens INTEGER DEFAULT 0,
                email_clicks INTEGER DEFAULT 0,
                social_media_interactions INTEGER DEFAULT 0,
                support_tickets INTEGER DEFAULT 0,
                
                -- Revenue metrics
                session_revenue DECIMAL(10,2) DEFAULT 0,
                lifetime_value_change DECIMAL(10,2) DEFAULT 0,
                
                -- Additional attributes
                traffic_source VARCHAR(50),
                device_type VARCHAR(30),
                browser VARCHAR(30),
                operating_system VARCHAR(30),
                location_country VARCHAR(50),
                location_city VARCHAR(100),
                
                -- ETL metadata
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                etl_batch_id VARCHAR(50),
                
                UNIQUE(session_id, customer_id, behavior_date_key)
            );
            
            -- Create indexes
            CREATE INDEX IF NOT EXISTS idx_fact_behavior_customer ON fact_customer_behavior(customer_key);
            CREATE INDEX IF NOT EXISTS idx_fact_behavior_date ON fact_customer_behavior(behavior_date_key);
            CREATE INDEX IF NOT EXISTS idx_fact_behavior_session ON fact_customer_behavior(session_id);
            CREATE INDEX IF NOT EXISTS idx_fact_behavior_batch ON fact_customer_behavior(etl_batch_id);
            """
            
            return self.db_connector.execute_non_query(create_sql)
            
        except Exception as e:
            self.logger.error(f"Error creating customer behavior fact table: {e}")
            return False
    
    def create_inventory_fact(self) -> bool:
        """Create inventory fact table for product stock tracking"""
        try:
            self.logger.info("Creating inventory fact table")
            
            create_sql = """
            CREATE TABLE IF NOT EXISTS fact_inventory (
                inventory_key SERIAL PRIMARY KEY,
                
                -- Foreign keys to dimensions
                product_key INTEGER REFERENCES dim_product(product_key),
                snapshot_date_key INTEGER REFERENCES dim_date(date_key),
                
                -- Business keys
                product_id VARCHAR(50),
                warehouse_id VARCHAR(20),
                
                -- Inventory measures
                opening_stock INTEGER DEFAULT 0,
                stock_received INTEGER DEFAULT 0,
                stock_sold INTEGER DEFAULT 0,
                stock_adjusted INTEGER DEFAULT 0,
                closing_stock INTEGER DEFAULT 0,
                
                -- Value measures
                unit_cost DECIMAL(10,2),
                total_inventory_value DECIMAL(12,2),
                
                -- Additional attributes
                reorder_level INTEGER DEFAULT 0,
                max_stock_level INTEGER DEFAULT 0,
                stock_status VARCHAR(20), -- In Stock, Low Stock, Out of Stock
                
                -- ETL metadata
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                etl_batch_id VARCHAR(50),
                
                UNIQUE(product_id, warehouse_id, snapshot_date_key)
            );
            
            -- Create indexes
            CREATE INDEX IF NOT EXISTS idx_fact_inventory_product ON fact_inventory(product_key);
            CREATE INDEX IF NOT EXISTS idx_fact_inventory_date ON fact_inventory(snapshot_date_key);
            CREATE INDEX IF NOT EXISTS idx_fact_inventory_warehouse ON fact_inventory(warehouse_id);
            CREATE INDEX IF NOT EXISTS idx_fact_inventory_batch ON fact_inventory(etl_batch_id);
            """
            
            return self.db_connector.execute_non_query(create_sql)
            
        except Exception as e:
            self.logger.error(f"Error creating inventory fact table: {e}")
            return False
    
    def load_sales_fact(self, batch_id: str) -> bool:
        """Load sales fact table from staging data"""
        try:
            self.logger.info("Loading sales fact table from staging data")
            
            load_sql = """
            INSERT INTO fact_sales (
                customer_key, product_key, order_date_key, ship_date_key,
                order_id, order_line_id, transaction_id,
                quantity, unit_price, discount_amount, tax_amount, 
                total_amount, cost_amount, profit_amount,
                sales_channel, promotion_code, payment_method, 
                shipping_method, order_status, etl_batch_id
            )
            SELECT 
                dc.customer_key,
                dp.product_key,
                dd_order.date_key as order_date_key,
                dd_ship.date_key as ship_date_key,
                st.order_id,
                st.order_line_id,
                st.transaction_id,
                st.quantity::INTEGER,
                st.unit_price::DECIMAL,
                COALESCE(st.discount_amount::DECIMAL, 0),
                COALESCE(st.tax_amount::DECIMAL, 0),
                st.total_amount::DECIMAL,
                COALESCE(st.cost_amount::DECIMAL, 0),
                (st.total_amount::DECIMAL - COALESCE(st.cost_amount::DECIMAL, 0)) as profit_amount,
                st.sales_channel,
                st.promotion_code,
                st.payment_method,
                st.shipping_method,
                st.order_status,
                %s
            FROM stg_transaction_data st
            LEFT JOIN dim_customer dc ON dc.customer_id = st.customer_id AND dc.is_current = TRUE
            LEFT JOIN dim_product dp ON dp.product_id = st.product_id AND dp.is_current = TRUE
            LEFT JOIN dim_date dd_order ON dd_order.full_date = st.order_date::DATE
            LEFT JOIN dim_date dd_ship ON dd_ship.full_date = st.ship_date::DATE
            WHERE NOT EXISTS (
                SELECT 1 FROM fact_sales fs 
                WHERE fs.order_id = st.order_id 
                AND fs.order_line_id = st.order_line_id
            )
            AND dc.customer_key IS NOT NULL
            AND dp.product_key IS NOT NULL
            AND dd_order.date_key IS NOT NULL;
            """
            
            return self.db_connector.execute_non_query(load_sql, {'batch_id': batch_id})
            
        except Exception as e:
            self.logger.error(f"Error loading sales fact: {e}")
            return False
    
    def load_customer_behavior_fact(self, batch_id: str) -> bool:
        """Load customer behavior fact from staging data"""
        try:
            self.logger.info("Loading customer behavior fact from staging data")
            
            # First, aggregate behavior data by customer and date
            aggregate_sql = """
            CREATE TEMP TABLE temp_behavior_agg AS
            SELECT 
                customer_id,
                behavior_date::DATE as behavior_date,
                session_id,
                SUM(COALESCE(page_views, 0)) as page_views,
                MAX(COALESCE(session_duration_minutes, 0)) as session_duration_minutes,
                SUM(COALESCE(products_viewed, 0)) as products_viewed,
                SUM(COALESCE(products_added_to_cart, 0)) as products_added_to_cart,
                SUM(COALESCE(products_purchased, 0)) as products_purchased,
                BOOL_OR(COALESCE(cart_abandonment_flag, FALSE)) as cart_abandonment_flag,
                SUM(COALESCE(email_opens, 0)) as email_opens,
                SUM(COALESCE(email_clicks, 0)) as email_clicks,
                SUM(COALESCE(social_media_interactions, 0)) as social_media_interactions,
                SUM(COALESCE(support_tickets, 0)) as support_tickets,
                SUM(COALESCE(session_revenue, 0)) as session_revenue,
                traffic_source,
                device_type,
                browser,
                operating_system,
                location_country,
                location_city
            FROM stg_customer_behavior
            GROUP BY customer_id, behavior_date::DATE, session_id,
                     traffic_source, device_type, browser, operating_system,
                     location_country, location_city;
            """
            
            if not self.db_connector.execute_non_query(aggregate_sql):
                return False
            
            # Load aggregated data into fact table
            load_sql = """
            INSERT INTO fact_customer_behavior (
                customer_key, behavior_date_key, session_id, customer_id,
                page_views, session_duration_minutes, products_viewed,
                products_added_to_cart, products_purchased, cart_abandonment_flag,
                email_opens, email_clicks, social_media_interactions, support_tickets,
                session_revenue, traffic_source, device_type, browser,
                operating_system, location_country, location_city, etl_batch_id
            )
            SELECT 
                dc.customer_key,
                dd.date_key,
                tba.session_id,
                tba.customer_id,
                tba.page_views,
                tba.session_duration_minutes,
                tba.products_viewed,
                tba.products_added_to_cart,
                tba.products_purchased,
                tba.cart_abandonment_flag,
                tba.email_opens,
                tba.email_clicks,
                tba.social_media_interactions,
                tba.support_tickets,
                tba.session_revenue,
                tba.traffic_source,
                tba.device_type,
                tba.browser,
                tba.operating_system,
                tba.location_country,
                tba.location_city,
                %s
            FROM temp_behavior_agg tba
            LEFT JOIN dim_customer dc ON dc.customer_id = tba.customer_id AND dc.is_current = TRUE
            LEFT JOIN dim_date dd ON dd.full_date = tba.behavior_date
            WHERE NOT EXISTS (
                SELECT 1 FROM fact_customer_behavior fcb 
                WHERE fcb.session_id = tba.session_id 
                AND fcb.customer_id = tba.customer_id
                AND fcb.behavior_date_key = dd.date_key
            )
            AND dc.customer_key IS NOT NULL
            AND dd.date_key IS NOT NULL;
            
            DROP TABLE temp_behavior_agg;
            """
            
            return self.db_connector.execute_non_query(load_sql, {'batch_id': batch_id})
            
        except Exception as e:
            self.logger.error(f"Error loading customer behavior fact: {e}")
            return False
    
    def create_all_facts(self) -> bool:
        """Create all fact tables"""
        try:
            self.logger.info("Creating all fact tables")
            
            success = True
            success &= self.create_sales_fact()
            success &= self.create_customer_behavior_fact()
            success &= self.create_inventory_fact()
            
            if success:
                self.logger.info("All fact tables created successfully")
            else:
                self.logger.error("Some fact tables failed to create")
            
            return success
            
        except Exception as e:
            self.logger.error(f"Error creating fact tables: {e}")
            return False
    
    def load_all_facts(self, batch_id: str) -> bool:
        """Load all fact tables from staging data"""
        try:
            self.logger.info("Loading all fact tables")
            
            success = True
            success &= self.load_sales_fact(batch_id)
            success &= self.load_customer_behavior_fact(batch_id)
            
            if success:
                self.logger.info("All fact tables loaded successfully")
            else:
                self.logger.error("Some fact tables failed to load")
            
            return success
            
        except Exception as e:
            self.logger.error(f"Error loading fact tables: {e}")
            return False
    
    def get_fact_stats(self) -> Dict[str, Any]:
        """Get statistics for all fact tables"""
        try:
            stats = {}
            
            fact_tables = ['fact_sales', 'fact_customer_behavior', 'fact_inventory']
            
            for fact_table in fact_tables:
                if self.db_connector.table_exists(fact_table):
                    stats_sql = f"""
                    SELECT 
                        COUNT(*) as total_records,
                        MIN(created_at) as first_load,
                        MAX(updated_at) as last_update,
                        COUNT(DISTINCT etl_batch_id) as batch_count
                    FROM {fact_table}
                    """
                    
                    result = self.db_connector.execute_query(stats_sql)
                    
                    if result is not None and not result.empty:
                        stats[fact_table] = {
                            'total_records': result.iloc[0]['total_records'],
                            'first_load': result.iloc[0]['first_load'],
                            'last_update': result.iloc[0]['last_update'],
                            'batch_count': result.iloc[0]['batch_count']
                        }
                        
                        # Get additional metrics for sales fact
                        if fact_table == 'fact_sales':
                            metrics_sql = """
                            SELECT 
                                SUM(total_amount) as total_revenue,
                                AVG(total_amount) as avg_order_value,
                                SUM(quantity) as total_quantity,
                                COUNT(DISTINCT customer_key) as unique_customers,
                                COUNT(DISTINCT product_key) as unique_products
                            FROM fact_sales
                            """
                            
                            metrics_result = self.db_connector.execute_query(metrics_sql)
                            if metrics_result is not None and not metrics_result.empty:
                                stats[fact_table].update({
                                    'total_revenue': metrics_result.iloc[0]['total_revenue'],
                                    'avg_order_value': metrics_result.iloc[0]['avg_order_value'],
                                    'total_quantity': metrics_result.iloc[0]['total_quantity'],
                                    'unique_customers': metrics_result.iloc[0]['unique_customers'],
                                    'unique_products': metrics_result.iloc[0]['unique_products']
                                })
                else:
                    stats[fact_table] = {'error': 'Table does not exist'}
            
            return stats
            
        except Exception as e:
            self.logger.error(f"Error getting fact stats: {e}")
            return {'error': str(e)}
    
    def refresh_fact_aggregates(self) -> bool:
        """Refresh materialized views or summary tables for reporting"""
        try:
            self.logger.info("Refreshing fact table aggregates")
            
            # Create monthly sales summary
            monthly_sales_sql = """
            CREATE OR REPLACE VIEW v_monthly_sales AS
            SELECT 
                dd.year,
                dd.month_number,
                dd.month_name,
                COUNT(*) as order_count,
                SUM(fs.quantity) as total_quantity,
                SUM(fs.total_amount) as total_revenue,
                AVG(fs.total_amount) as avg_order_value,
                COUNT(DISTINCT fs.customer_key) as unique_customers,
                COUNT(DISTINCT fs.product_key) as unique_products
            FROM fact_sales fs
            JOIN dim_date dd ON fs.order_date_key = dd.date_key
            GROUP BY dd.year, dd.month_number, dd.month_name
            ORDER BY dd.year, dd.month_number;
            """
            
            # Create customer summary
            customer_summary_sql = """
            CREATE OR REPLACE VIEW v_customer_summary AS
            SELECT 
                dc.customer_id,
                dc.customer_name,
                dc.customer_segment,
                COUNT(fs.sales_key) as total_orders,
                SUM(fs.quantity) as total_quantity,
                SUM(fs.total_amount) as total_spent,
                AVG(fs.total_amount) as avg_order_value,
                MIN(dd.full_date) as first_order_date,
                MAX(dd.full_date) as last_order_date
            FROM dim_customer dc
            LEFT JOIN fact_sales fs ON dc.customer_key = fs.customer_key
            LEFT JOIN dim_date dd ON fs.order_date_key = dd.date_key
            WHERE dc.is_current = TRUE
            GROUP BY dc.customer_key, dc.customer_id, dc.customer_name, dc.customer_segment;
            """
            
            success = True
            success &= self.db_connector.execute_non_query(monthly_sales_sql)
            success &= self.db_connector.execute_non_query(customer_summary_sql)
            
            if success:
                self.logger.info("Fact aggregates refreshed successfully")
            
            return success
            
        except Exception as e:
            self.logger.error(f"Error refreshing fact aggregates: {e}")
            return False