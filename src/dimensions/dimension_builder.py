"""
Dimension tables builder for CRM ETL system
"""
import pandas as pd
from typing import Dict, List, Optional, Any, Tuple
from datetime import datetime, date
from src.utils.database_connector import DatabaseConnector
from src.utils.logger import get_etl_logger

class DimensionBuilder:
    """Class to build and manage dimension tables"""
    
    def __init__(self, config_path: str = "config/database.yaml"):
        self.logger = get_etl_logger("dimensions")
        self.db_connector = DatabaseConnector(config_path)
        self.dim_prefix = "dim_"
    
    def create_customer_dimension(self) -> bool:
        """Create customer dimension table"""
        try:
            self.logger.info("Creating customer dimension table")
            
            create_sql = """
            CREATE TABLE IF NOT EXISTS dim_customer (
                customer_key SERIAL PRIMARY KEY,
                customer_id VARCHAR(50) UNIQUE NOT NULL,
                customer_name VARCHAR(200),
                email VARCHAR(100),
                phone VARCHAR(20),
                address TEXT,
                city VARCHAR(100),
                state VARCHAR(100),
                country VARCHAR(100),
                postal_code VARCHAR(20),
                customer_segment VARCHAR(50),
                registration_date DATE,
                customer_status VARCHAR(20) DEFAULT 'Active',
                lifetime_value DECIMAL(15,2) DEFAULT 0,
                total_orders INTEGER DEFAULT 0,
                
                -- SCD Type 2 fields
                effective_date DATE NOT NULL DEFAULT CURRENT_DATE,
                end_date DATE DEFAULT '9999-12-31',
                is_current BOOLEAN DEFAULT TRUE,
                
                -- ETL metadata
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                etl_batch_id VARCHAR(50)
            );
            
            CREATE INDEX IF NOT EXISTS idx_dim_customer_id ON dim_customer(customer_id);
            CREATE INDEX IF NOT EXISTS idx_dim_customer_current ON dim_customer(is_current);
            """
            
            return self.db_connector.execute_non_query(create_sql)
            
        except Exception as e:
            self.logger.error(f"Error creating customer dimension: {e}")
            return False
    
    def create_product_dimension(self) -> bool:
        """Create product dimension table"""
        try:
            self.logger.info("Creating product dimension table")
            
            create_sql = """
            CREATE TABLE IF NOT EXISTS dim_product (
                product_key SERIAL PRIMARY KEY,
                product_id VARCHAR(50) UNIQUE NOT NULL,
                product_name VARCHAR(200),
                product_description TEXT,
                category VARCHAR(100),
                subcategory VARCHAR(100),
                brand VARCHAR(100),
                supplier VARCHAR(100),
                unit_price DECIMAL(10,2),
                cost_price DECIMAL(10,2),
                weight DECIMAL(8,3),
                dimensions VARCHAR(50),
                color VARCHAR(50),
                size VARCHAR(20),
                product_status VARCHAR(20) DEFAULT 'Active',
                
                -- SCD Type 2 fields
                effective_date DATE NOT NULL DEFAULT CURRENT_DATE,
                end_date DATE DEFAULT '9999-12-31',
                is_current BOOLEAN DEFAULT TRUE,
                
                -- ETL metadata
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                etl_batch_id VARCHAR(50)
            );
            
            CREATE INDEX IF NOT EXISTS idx_dim_product_id ON dim_product(product_id);
            CREATE INDEX IF NOT EXISTS idx_dim_product_current ON dim_product(is_current);
            CREATE INDEX IF NOT EXISTS idx_dim_product_category ON dim_product(category);
            """
            
            return self.db_connector.execute_non_query(create_sql)
            
        except Exception as e:
            self.logger.error(f"Error creating product dimension: {e}")
            return False
    
    def create_date_dimension(self, start_year: int = 2020, end_year: int = 2030) -> bool:
        """Create date dimension table with pre-populated dates"""
        try:
            self.logger.info("Creating date dimension table")
            
            # Create table structure
            create_sql = """
            CREATE TABLE IF NOT EXISTS dim_date (
                date_key INTEGER PRIMARY KEY,
                full_date DATE UNIQUE NOT NULL,
                day_of_week INTEGER,
                day_name VARCHAR(10),
                day_of_month INTEGER,
                day_of_year INTEGER,
                week_of_year INTEGER,
                month_number INTEGER,
                month_name VARCHAR(10),
                month_abbrev VARCHAR(3),
                quarter INTEGER,
                quarter_name VARCHAR(2),
                year INTEGER,
                is_weekend BOOLEAN,
                is_holiday BOOLEAN DEFAULT FALSE,
                fiscal_year INTEGER,
                fiscal_quarter INTEGER,
                
                -- ETL metadata
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
                etl_batch_id VARCHAR(50)
            );
            
            CREATE INDEX IF NOT EXISTS idx_dim_date_full_date ON dim_date(full_date);
            CREATE INDEX IF NOT EXISTS idx_dim_date_year_month ON dim_date(year, month_number);
            """
            
            if not self.db_connector.execute_non_query(create_sql):
                return False
            
            # Check if data already exists
            count_sql = "SELECT COUNT(*) as count FROM dim_date"
            result = self.db_connector.execute_query(count_sql)
            
            if result is not None and result.iloc[0]['count'] > 0:
                self.logger.info("Date dimension already populated")
                return True
            
            # Generate date data
            self.logger.info(f"Populating date dimension from {start_year} to {end_year}")
            date_data = self._generate_date_data(start_year, end_year)
            
            # Insert data
            return self.db_connector.insert_dataframe(date_data, 'dim_date', if_exists='append')
            
        except Exception as e:
            self.logger.error(f"Error creating date dimension: {e}")
            return False
    
    def _generate_date_data(self, start_year: int, end_year: int) -> pd.DataFrame:
        """Generate date dimension data"""
        
        date_range = pd.date_range(
            start=f'{start_year}-01-01',
            end=f'{end_year}-12-31',
            freq='D'
        )
        
        date_data = []
        
        for single_date in date_range:
            date_key = int(single_date.strftime('%Y%m%d'))
            
            # Fiscal year (assuming April to March)
            if single_date.month >= 4:
                fiscal_year = single_date.year + 1
                fiscal_quarter = ((single_date.month - 4) // 3) + 1
            else:
                fiscal_year = single_date.year
                fiscal_quarter = ((single_date.month + 8) // 3) + 1
            
            date_record = {
                'date_key': date_key,
                'full_date': single_date.date(),
                'day_of_week': single_date.weekday() + 1,  # 1=Monday, 7=Sunday
                'day_name': single_date.strftime('%A'),
                'day_of_month': single_date.day,
                'day_of_year': single_date.timetuple().tm_yday,
                'week_of_year': single_date.isocalendar()[1],
                'month_number': single_date.month,
                'month_name': single_date.strftime('%B'),
                'month_abbrev': single_date.strftime('%b'),
                'quarter': (single_date.month - 1) // 3 + 1,
                'quarter_name': f'Q{(single_date.month - 1) // 3 + 1}',
                'year': single_date.year,
                'is_weekend': single_date.weekday() >= 5,  # Saturday=5, Sunday=6
                'fiscal_year': fiscal_year,
                'fiscal_quarter': fiscal_quarter,
                'created_at': datetime.now(),
                'etl_batch_id': datetime.now().strftime("%Y%m%d_%H%M%S")
            }
            
            date_data.append(date_record)
        
        return pd.DataFrame(date_data)
    
    def load_customer_dimension(self, batch_id: str) -> bool:
        """Load customer dimension from staging data"""
        try:
            self.logger.info("Loading customer dimension from staging data")
            
            # SCD Type 2 implementation for customer dimension
            scd_sql = """
            -- Insert new customers
            INSERT INTO dim_customer (
                customer_id, customer_name, email, phone, address, 
                city, state, country, postal_code, customer_segment,
                registration_date, effective_date, etl_batch_id
            )
            SELECT DISTINCT
                customer_id,
                customer_name,
                email,
                phone,
                address,
                city,
                state,
                country,
                postal_code,
                customer_segment,
                registration_date::DATE,
                CURRENT_DATE,
                %s
            FROM stg_customer_data s
            WHERE NOT EXISTS (
                SELECT 1 FROM dim_customer d 
                WHERE d.customer_id = s.customer_id
            );
            
            -- Update existing customers (SCD Type 2)
            -- First, expire current records that have changes
            UPDATE dim_customer 
            SET end_date = CURRENT_DATE - INTERVAL '1 day',
                is_current = FALSE,
                updated_at = CURRENT_TIMESTAMP
            WHERE customer_id IN (
                SELECT DISTINCT s.customer_id
                FROM stg_customer_data s
                INNER JOIN dim_customer d ON d.customer_id = s.customer_id
                WHERE d.is_current = TRUE
                AND (
                    COALESCE(d.customer_name, '') != COALESCE(s.customer_name, '') OR
                    COALESCE(d.email, '') != COALESCE(s.email, '') OR
                    COALESCE(d.phone, '') != COALESCE(s.phone, '') OR
                    COALESCE(d.address, '') != COALESCE(s.address, '') OR
                    COALESCE(d.city, '') != COALESCE(s.city, '') OR
                    COALESCE(d.state, '') != COALESCE(s.state, '') OR
                    COALESCE(d.country, '') != COALESCE(s.country, '') OR
                    COALESCE(d.postal_code, '') != COALESCE(s.postal_code, '') OR
                    COALESCE(d.customer_segment, '') != COALESCE(s.customer_segment, '')
                )
            ) AND is_current = TRUE;
            
            -- Insert new versions for changed records
            INSERT INTO dim_customer (
                customer_id, customer_name, email, phone, address,
                city, state, country, postal_code, customer_segment,
                registration_date, effective_date, etl_batch_id
            )
            SELECT DISTINCT
                s.customer_id,
                s.customer_name,
                s.email,
                s.phone,
                s.address,
                s.city,
                s.state,
                s.country,
                s.postal_code,
                s.customer_segment,
                s.registration_date::DATE,
                CURRENT_DATE,
                %s
            FROM stg_customer_data s
            INNER JOIN dim_customer d ON d.customer_id = s.customer_id
            WHERE d.is_current = FALSE 
            AND d.end_date = CURRENT_DATE - INTERVAL '1 day';
            """
            
            return self.db_connector.execute_non_query(scd_sql, {'batch_id': batch_id})
            
        except Exception as e:
            self.logger.error(f"Error loading customer dimension: {e}")
            return False
    
    def load_product_dimension(self, batch_id: str) -> bool:
        """Load product dimension from staging data"""
        try:
            self.logger.info("Loading product dimension from staging data")
            
            scd_sql = """
            -- Insert new products
            INSERT INTO dim_product (
                product_id, product_name, product_description, category,
                subcategory, brand, supplier, unit_price, cost_price,
                weight, dimensions, color, size, effective_date, etl_batch_id
            )
            SELECT DISTINCT
                product_id,
                product_name,
                product_description,
                category,
                subcategory,
                brand,
                supplier,
                unit_price::DECIMAL,
                cost_price::DECIMAL,
                weight::DECIMAL,
                dimensions,
                color,
                size,
                CURRENT_DATE,
                %s
            FROM stg_product_data s
            WHERE NOT EXISTS (
                SELECT 1 FROM dim_product d 
                WHERE d.product_id = s.product_id
            );
            
            -- Update existing products (SCD Type 2)
            UPDATE dim_product 
            SET end_date = CURRENT_DATE - INTERVAL '1 day',
                is_current = FALSE,
                updated_at = CURRENT_TIMESTAMP
            WHERE product_id IN (
                SELECT DISTINCT s.product_id
                FROM stg_product_data s
                INNER JOIN dim_product d ON d.product_id = s.product_id
                WHERE d.is_current = TRUE
                AND (
                    COALESCE(d.product_name, '') != COALESCE(s.product_name, '') OR
                    COALESCE(d.category, '') != COALESCE(s.category, '') OR
                    COALESCE(d.unit_price, 0) != COALESCE(s.unit_price::DECIMAL, 0) OR
                    COALESCE(d.cost_price, 0) != COALESCE(s.cost_price::DECIMAL, 0)
                )
            ) AND is_current = TRUE;
            
            -- Insert new versions
            INSERT INTO dim_product (
                product_id, product_name, product_description, category,
                subcategory, brand, supplier, unit_price, cost_price,
                weight, dimensions, color, size, effective_date, etl_batch_id
            )
            SELECT DISTINCT
                s.product_id,
                s.product_name,
                s.product_description,
                s.category,
                s.subcategory,
                s.brand,
                s.supplier,
                s.unit_price::DECIMAL,
                s.cost_price::DECIMAL,
                s.weight::DECIMAL,
                s.dimensions,
                s.color,
                s.size,
                CURRENT_DATE,
                %s
            FROM stg_product_data s
            INNER JOIN dim_product d ON d.product_id = s.product_id
            WHERE d.is_current = FALSE 
            AND d.end_date = CURRENT_DATE - INTERVAL '1 day';
            """
            
            return self.db_connector.execute_non_query(scd_sql, {'batch_id': batch_id})
            
        except Exception as e:
            self.logger.error(f"Error loading product dimension: {e}")
            return False
    
    def create_all_dimensions(self) -> bool:
        """Create all dimension tables"""
        try:
            self.logger.info("Creating all dimension tables")
            
            success = True
            success &= self.create_customer_dimension()
            success &= self.create_product_dimension()
            success &= self.create_date_dimension()
            
            if success:
                self.logger.info("All dimension tables created successfully")
            else:
                self.logger.error("Some dimension tables failed to create")
            
            return success
            
        except Exception as e:
            self.logger.error(f"Error creating dimensions: {e}")
            return False
    
    def load_all_dimensions(self, batch_id: str) -> bool:
        """Load all dimension tables from staging data"""
        try:
            self.logger.info("Loading all dimension tables")
            
            success = True
            success &= self.load_customer_dimension(batch_id)
            success &= self.load_product_dimension(batch_id)
            
            if success:
                self.logger.info("All dimension tables loaded successfully")
            else:
                self.logger.error("Some dimension tables failed to load")
            
            return success
            
        except Exception as e:
            self.logger.error(f"Error loading dimensions: {e}")
            return False
    
    def get_dimension_stats(self) -> Dict[str, Any]:
        """Get statistics for all dimension tables"""
        try:
            stats = {}
            
            dimensions = ['dim_customer', 'dim_product', 'dim_date']
            
            for dim_table in dimensions:
                if self.db_connector.table_exists(dim_table):
                    stats_sql = f"""
                    SELECT 
                        COUNT(*) as total_records,
                        COUNT(CASE WHEN is_current = TRUE THEN 1 END) as current_records,
                        MIN(created_at) as first_load,
                        MAX(updated_at) as last_update
                    FROM {dim_table}
                    """
                    
                    result = self.db_connector.execute_query(stats_sql)
                    
                    if result is not None and not result.empty:
                        stats[dim_table] = {
                            'total_records': result.iloc[0]['total_records'],
                            'current_records': result.iloc[0]['current_records'],
                            'first_load': result.iloc[0]['first_load'],
                            'last_update': result.iloc[0]['last_update']
                        }
                else:
                    stats[dim_table] = {'error': 'Table does not exist'}
            
            return stats
            
        except Exception as e:
            self.logger.error(f"Error getting dimension stats: {e}")
            return {'error': str(e)}