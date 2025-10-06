"""
Module tự động tạo dimension tables từ staging data
"""

import pandas as pd
import sqlite3
import logging
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from datetime import datetime
import json
import hashlib

class DimensionBuilder:
    """Class tự động tạo dimension tables"""
    
    def __init__(self, staging_db_path: str = "data/staging.db", 
                 warehouse_db_path: str = "data/warehouse.db",
                 config_path: str = "config/dimensions_config.json"):
        self.staging_db_path = staging_db_path
        self.warehouse_db_path = warehouse_db_path
        self.config_path = config_path
        self.logger = self._setup_logger()
        self.dimensions_config = self._load_dimensions_config()
        self._ensure_warehouse_db_exists()
    
    def _setup_logger(self) -> logging.Logger:
        """Thiết lập logging"""
        logger = logging.getLogger(__name__)
        logger.setLevel(logging.INFO)
        
        if not logger.handlers:
            handler = logging.FileHandler('logs/dimensions.log')
            formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            handler.setFormatter(formatter)
            logger.addHandler(handler)
        
        return logger
    
    def _load_dimensions_config(self) -> Dict:
        """Load cấu hình dimensions"""
        try:
            with open(self.config_path, 'r', encoding='utf-8') as f:
                return json.load(f)
        except FileNotFoundError:
            self.logger.warning(f"Dimensions config {self.config_path} not found. Using default.")
            return self._create_default_dimensions_config()
    
    def _create_default_dimensions_config(self) -> Dict:
        """Tạo cấu hình dimensions mặc định"""
        return {
            "dimensions": {
                "dim_customer": {
                    "source_table": "stg_customers",
                    "business_key": "customer_id",
                    "attributes": [
                        "customer_name", "email", "phone", "address", 
                        "city", "country", "customer_segment"
                    ],
                    "scd_type": 2  # Slowly Changing Dimension Type 2
                },
                "dim_product": {
                    "source_table": "stg_products",
                    "business_key": "product_id", 
                    "attributes": [
                        "product_name", "category", "subcategory",
                        "brand", "price", "cost", "description"
                    ],
                    "scd_type": 2
                },
                "dim_date": {
                    "type": "generated",
                    "start_date": "2020-01-01",
                    "end_date": "2030-12-31"
                },
                "dim_geography": {
                    "source_table": "stg_customers",
                    "business_key": ["city", "country"],
                    "attributes": ["city", "country", "region"],
                    "scd_type": 1
                }
            }
        }
    
    def _ensure_warehouse_db_exists(self):
        """Đảm bảo warehouse database tồn tại"""
        Path(self.warehouse_db_path).parent.mkdir(parents=True, exist_ok=True)
        
        with sqlite3.connect(self.warehouse_db_path) as conn:
            # Tạo bảng metadata cho dimensions
            conn.execute("""
                CREATE TABLE IF NOT EXISTS dim_metadata (
                    dimension_name TEXT PRIMARY KEY,
                    last_updated TIMESTAMP,
                    row_count INTEGER,
                    scd_type INTEGER,
                    status TEXT
                )
            """)
    
    def generate_surrogate_key(self, business_key: str, timestamp: str = None) -> int:
        """Tạo surrogate key từ business key"""
        key_string = f"{business_key}_{timestamp or datetime.now().isoformat()}"
        hash_object = hashlib.md5(key_string.encode())
        return int(hash_object.hexdigest()[:8], 16)
    
    def create_dim_date(self, start_date: str, end_date: str) -> pd.DataFrame:
        """Tạo dimension date"""
        date_range = pd.date_range(start=start_date, end=end_date, freq='D')
        
        dim_date = pd.DataFrame({
            'date_key': [int(d.strftime('%Y%m%d')) for d in date_range],
            'date': date_range,
            'year': date_range.year,
            'quarter': date_range.quarter,
            'month': date_range.month,
            'month_name': date_range.strftime('%B'),
            'day': date_range.day,
            'day_of_week': date_range.dayofweek + 1,
            'day_name': date_range.strftime('%A'),
            'week_of_year': date_range.isocalendar().week,
            'is_weekend': date_range.dayofweek >= 5,
            'is_holiday': False  # Có thể customize thêm
        })
        
        return dim_date
    
    def create_scd_type1_dimension(self, source_df: pd.DataFrame, config: Dict) -> pd.DataFrame:
        """Tạo SCD Type 1 dimension (overwrite)"""
        business_key = config["business_key"]
        attributes = config["attributes"]
        
        # Chọn columns cần thiết
        if isinstance(business_key, list):
            key_columns = business_key
        else:
            key_columns = [business_key]
        
        selected_columns = key_columns + [col for col in attributes if col in source_df.columns and col not in key_columns]
        dim_df = source_df[selected_columns].drop_duplicates()
        
        # Tạo surrogate key
        if isinstance(business_key, list):
            business_key_combined = dim_df[business_key].apply(
                lambda x: '_'.join(x.astype(str)), axis=1
            )
        else:
            business_key_combined = dim_df[business_key].astype(str)
        
        dim_df['surrogate_key'] = business_key_combined.apply(self.generate_surrogate_key)
        
        # Thêm metadata columns
        dim_df['created_at'] = datetime.now()
        dim_df['updated_at'] = datetime.now()
        dim_df['is_active'] = True
        
        return dim_df
    
    def create_scd_type2_dimension(self, source_df: pd.DataFrame, config: Dict, 
                                  existing_dim: Optional[pd.DataFrame] = None) -> pd.DataFrame:
        """Tạo SCD Type 2 dimension (track history)"""
        business_key = config["business_key"]
        attributes = config["attributes"]
        
        # Chọn columns cần thiết
        if isinstance(business_key, list):
            key_columns = business_key
        else:
            key_columns = [business_key]
        
        selected_columns = key_columns + [col for col in attributes if col in source_df.columns and col not in key_columns]
        new_data = source_df[selected_columns].drop_duplicates()
        
        if existing_dim is None or existing_dim.empty:
            # Lần đầu tạo dimension
            if isinstance(business_key, list):
                business_key_combined = new_data[business_key].apply(
                    lambda x: '_'.join(x.astype(str)), axis=1
                )
            else:
                business_key_combined = new_data[business_key].astype(str)
            
            new_data['surrogate_key'] = business_key_combined.apply(self.generate_surrogate_key)
            new_data['effective_date'] = datetime.now()
            new_data['end_date'] = pd.to_datetime('2099-12-31')  # Changed from 2999 to 2099
            new_data['is_current'] = True
            new_data['created_at'] = datetime.now()
            new_data['updated_at'] = datetime.now()
            
            return new_data
        else:
            # Update existing dimension với SCD Type 2
            # Logic phức tạp hơn để track changes
            # Đây là version đơn giản
            current_time = datetime.now()
            
            # Tìm records đã thay đổi
            # (Implementation chi tiết sẽ phức tạp hơn)
            
            if isinstance(business_key, list):
                business_key_combined = new_data[business_key].apply(
                    lambda x: '_'.join(x.astype(str)), axis=1
                )
            else:
                business_key_combined = new_data[business_key].astype(str)
            
            new_data['surrogate_key'] = business_key_combined.apply(
                lambda x: self.generate_surrogate_key(x, current_time.isoformat())
            )
            new_data['effective_date'] = current_time
            new_data['end_date'] = pd.to_datetime('2099-12-31')  # Changed from 2999 to 2099
            new_data['is_current'] = True
            new_data['created_at'] = current_time
            new_data['updated_at'] = current_time
            
            return new_data
    
    def build_dimension(self, dimension_name: str) -> bool:
        """Build một dimension table"""
        if dimension_name not in self.dimensions_config["dimensions"]:
            self.logger.error(f"Dimension {dimension_name} not found in config")
            return False
        
        config = self.dimensions_config["dimensions"][dimension_name]
        
        try:
            if config.get("type") == "generated":
                # Generated dimension (như dim_date)
                if dimension_name == "dim_date":
                    dim_df = self.create_dim_date(
                        config["start_date"], 
                        config["end_date"]
                    )
                else:
                    self.logger.error(f"Unknown generated dimension: {dimension_name}")
                    return False
            else:
                # Source-based dimension
                source_table = config["source_table"]
                
                # Đọc data từ staging
                with sqlite3.connect(self.staging_db_path) as conn:
                    source_df = pd.read_sql_query(f"SELECT * FROM {source_table}", conn)
                
                # Kiểm tra existing dimension
                existing_dim = None
                try:
                    with sqlite3.connect(self.warehouse_db_path) as conn:
                        existing_dim = pd.read_sql_query(f"SELECT * FROM {dimension_name}", conn)
                except:
                    pass  # Table doesn't exist yet
                
                # Build dimension based on SCD type
                scd_type = config.get("scd_type", 1)
                if scd_type == 1:
                    dim_df = self.create_scd_type1_dimension(source_df, config)
                elif scd_type == 2:
                    dim_df = self.create_scd_type2_dimension(source_df, config, existing_dim)
                else:
                    self.logger.error(f"Unsupported SCD type: {scd_type}")
                    return False
            
            # Lưu dimension vào warehouse
            with sqlite3.connect(self.warehouse_db_path) as conn:
                dim_df.to_sql(dimension_name, conn, index=False, if_exists='replace')
                
                # Update metadata
                conn.execute("""
                    INSERT OR REPLACE INTO dim_metadata 
                    (dimension_name, last_updated, row_count, scd_type, status)
                    VALUES (?, ?, ?, ?, ?)
                """, (dimension_name, datetime.now(), len(dim_df), 
                     config.get("scd_type", 1), 'completed'))
            
            self.logger.info(f"Successfully built dimension {dimension_name} with {len(dim_df)} rows")
            return True
            
        except Exception as e:
            self.logger.error(f"Error building dimension {dimension_name}: {str(e)}")
            return False
    
    def build_all_dimensions(self) -> bool:
        """Build tất cả dimensions"""
        success = True
        
        for dimension_name in self.dimensions_config["dimensions"].keys():
            if not self.build_dimension(dimension_name):
                success = False
        
        return success
    
    def get_dimension(self, dimension_name: str) -> Optional[pd.DataFrame]:
        """Lấy dimension table"""
        try:
            with sqlite3.connect(self.warehouse_db_path) as conn:
                df = pd.read_sql_query(f"SELECT * FROM {dimension_name}", conn)
                return df
        except Exception as e:
            self.logger.error(f"Error reading dimension {dimension_name}: {str(e)}")
            return None
    
    def list_dimensions(self) -> List[str]:
        """Liệt kê tất cả dimensions"""
        try:
            with sqlite3.connect(self.warehouse_db_path) as conn:
                cursor = conn.execute("""
                    SELECT name FROM sqlite_master 
                    WHERE type='table' AND name LIKE 'dim_%'
                """)
                return [row[0] for row in cursor.fetchall()]
        except Exception as e:
            self.logger.error(f"Error listing dimensions: {str(e)}")
            return []