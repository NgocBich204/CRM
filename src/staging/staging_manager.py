"""
Module quản lý staging tables - bảng tạm để xử lý dữ liệu
"""

import pandas as pd
import sqlite3
import logging
from pathlib import Path
from typing import Dict, List, Optional
from datetime import datetime
import json

class StagingManager:
    """Class quản lý staging tables"""
    
    def __init__(self, db_path: str = "data/staging.db", config_path: str = "config/staging_config.json"):
        self.db_path = db_path
        self.config_path = config_path
        self.logger = self._setup_logger()
        self.staging_config = self._load_staging_config()
        self._ensure_db_exists()
    
    def _setup_logger(self) -> logging.Logger:
        """Thiết lập logging"""
        logger = logging.getLogger(__name__)
        logger.setLevel(logging.INFO)
        
        if not logger.handlers:
            handler = logging.FileHandler('logs/staging.log')
            formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            handler.setFormatter(formatter)
            logger.addHandler(handler)
        
        return logger
    
    def _load_staging_config(self) -> Dict:
        """Load cấu hình staging"""
        try:
            with open(self.config_path, 'r', encoding='utf-8') as f:
                return json.load(f)
        except FileNotFoundError:
            self.logger.warning(f"Staging config {self.config_path} not found. Using default.")
            return self._create_default_staging_config()
    
    def _create_default_staging_config(self) -> Dict:
        """Tạo cấu hình staging mặc định"""
        return {
            "staging_tables": {
                "stg_customers": {
                    "source": "customers",
                    "transformations": [
                        "add_audit_columns",
                        "standardize_phone",
                        "standardize_email"
                    ]
                },
                "stg_orders": {
                    "source": "orders", 
                    "transformations": [
                        "add_audit_columns",
                        "parse_dates",
                        "calculate_totals"
                    ]
                },
                "stg_products": {
                    "source": "products",
                    "transformations": [
                        "add_audit_columns",
                        "standardize_categories"
                    ]
                }
            }
        }
    
    def _ensure_db_exists(self):
        """Đảm bảo database tồn tại"""
        Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        
        with sqlite3.connect(self.db_path) as conn:
            # Tạo bảng metadata để track staging process
            conn.execute("""
                CREATE TABLE IF NOT EXISTS staging_metadata (
                    table_name TEXT PRIMARY KEY,
                    last_updated TIMESTAMP,
                    row_count INTEGER,
                    source_file TEXT,
                    status TEXT
                )
            """)
    
    def create_staging_table(self, table_name: str, df: pd.DataFrame) -> bool:
        """Tạo staging table từ DataFrame"""
        try:
            with sqlite3.connect(self.db_path) as conn:
                # Drop table if exists
                conn.execute(f"DROP TABLE IF EXISTS {table_name}")
                
                # Create table with data
                df.to_sql(table_name, conn, index=False, if_exists='replace')
                
                # Update metadata
                conn.execute("""
                    INSERT OR REPLACE INTO staging_metadata 
                    (table_name, last_updated, row_count, source_file, status)
                    VALUES (?, ?, ?, ?, ?)
                """, (table_name, datetime.now(), len(df), 
                     df.attrs.get('source_name', 'unknown'), 'created'))
                
                self.logger.info(f"Created staging table {table_name} with {len(df)} rows")
                return True
                
        except Exception as e:
            self.logger.error(f"Error creating staging table {table_name}: {str(e)}")
            return False
    
    def add_audit_columns(self, df: pd.DataFrame) -> pd.DataFrame:
        """Thêm audit columns"""
        df_with_audit = df.copy()
        df_with_audit['created_at'] = datetime.now()
        df_with_audit['updated_at'] = datetime.now()
        df_with_audit['is_active'] = True
        df_with_audit['batch_id'] = datetime.now().strftime('%Y%m%d_%H%M%S')
        return df_with_audit
    
    def standardize_phone(self, df: pd.DataFrame) -> pd.DataFrame:
        """Chuẩn hóa số điện thoại"""
        df_clean = df.copy()
        phone_columns = [col for col in df.columns if 'phone' in col.lower()]
        
        for col in phone_columns:
            if col in df.columns:
                # Loại bỏ ký tự không phải số
                df_clean[col] = df_clean[col].astype(str).str.replace(r'[^\d]', '', regex=True)
                # Thêm mã vùng nếu cần
                df_clean[col] = df_clean[col].apply(lambda x: f"84{x[1:]}" if x.startswith('0') and len(x) == 10 else x)
        
        return df_clean
    
    def standardize_email(self, df: pd.DataFrame) -> pd.DataFrame:
        """Chuẩn hóa email"""
        df_clean = df.copy()
        email_columns = [col for col in df.columns if 'email' in col.lower()]
        
        for col in email_columns:
            if col in df.columns:
                df_clean[col] = df_clean[col].astype(str).str.lower().str.strip()
        
        return df_clean
    
    def parse_dates(self, df: pd.DataFrame) -> pd.DataFrame:
        """Parse date columns"""
        df_clean = df.copy()
        date_columns = [col for col in df.columns if any(keyword in col.lower() 
                       for keyword in ['date', 'time', 'created', 'updated'])]
        
        for col in date_columns:
            if col in df.columns:
                try:
                    df_clean[col] = pd.to_datetime(df_clean[col], errors='coerce')
                except:
                    self.logger.warning(f"Could not parse dates in column {col}")
        
        return df_clean
    
    def calculate_totals(self, df: pd.DataFrame) -> pd.DataFrame:
        """Tính toán các totals cho orders"""
        df_calc = df.copy()
        
        # Tính total nếu có quantity và price
        if 'quantity' in df.columns and 'price' in df.columns:
            df_calc['line_total'] = pd.to_numeric(df_calc['quantity'], errors='coerce') * \
                                   pd.to_numeric(df_calc['price'], errors='coerce')
        
        return df_calc
    
    def standardize_categories(self, df: pd.DataFrame) -> pd.DataFrame:
        """Chuẩn hóa categories"""
        df_clean = df.copy()
        category_columns = [col for col in df.columns if 'category' in col.lower()]
        
        for col in category_columns:
            if col in df.columns:
                df_clean[col] = df_clean[col].astype(str).str.title().str.strip()
        
        return df_clean
    
    def apply_transformations(self, df: pd.DataFrame, transformations: List[str]) -> pd.DataFrame:
        """Áp dụng các transformations"""
        df_transformed = df.copy()
        
        for transformation in transformations:
            if hasattr(self, transformation):
                transform_func = getattr(self, transformation)
                df_transformed = transform_func(df_transformed)
                self.logger.info(f"Applied transformation: {transformation}")
            else:
                self.logger.warning(f"Transformation {transformation} not found")
        
        return df_transformed
    
    def process_to_staging(self, data_dict: Dict[str, pd.DataFrame]) -> bool:
        """Xử lý tất cả data vào staging tables"""
        success = True
        
        for source_name, df in data_dict.items():
            # Tìm staging table config
            staging_table_name = f"stg_{source_name}"
            
            if staging_table_name in self.staging_config["staging_tables"]:
                config = self.staging_config["staging_tables"][staging_table_name]
                transformations = config.get("transformations", [])
                
                # Apply transformations
                df_transformed = self.apply_transformations(df, transformations)
                
                # Create staging table
                if not self.create_staging_table(staging_table_name, df_transformed):
                    success = False
            else:
                self.logger.warning(f"No staging config found for {source_name}")
        
        return success
    
    def get_staging_table(self, table_name: str) -> Optional[pd.DataFrame]:
        """Lấy dữ liệu từ staging table"""
        try:
            with sqlite3.connect(self.db_path) as conn:
                df = pd.read_sql_query(f"SELECT * FROM {table_name}", conn)
                return df
        except Exception as e:
            self.logger.error(f"Error reading staging table {table_name}: {str(e)}")
            return None
    
    def list_staging_tables(self) -> List[str]:
        """Liệt kê tất cả staging tables"""
        try:
            with sqlite3.connect(self.db_path) as conn:
                cursor = conn.execute("""
                    SELECT name FROM sqlite_master 
                    WHERE type='table' AND name LIKE 'stg_%'
                """)
                return [row[0] for row in cursor.fetchall()]
        except Exception as e:
            self.logger.error(f"Error listing staging tables: {str(e)}")
            return []