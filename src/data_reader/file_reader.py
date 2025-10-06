"""
Module đọc và xử lý dữ liệu từ các file nguồn
Hỗ trợ CSV, Excel, JSON, Parquet
"""

import pandas as pd
import json
import logging
from pathlib import Path
from typing import Dict, List, Optional, Union
from datetime import datetime

class DataFileReader:
    """Class để đọc và xử lý dữ liệu từ các file nguồn"""
    
    def __init__(self, config_path: str = "config/data_sources.json"):
        self.config_path = config_path
        self.logger = self._setup_logger()
        self.data_sources = self._load_config()
    
    def _setup_logger(self) -> logging.Logger:
        """Thiết lập logging"""
        logger = logging.getLogger(__name__)
        logger.setLevel(logging.INFO)
        
        if not logger.handlers:
            handler = logging.FileHandler('logs/data_reader.log')
            formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            handler.setFormatter(formatter)
            logger.addHandler(handler)
        
        return logger
    
    def _load_config(self) -> Dict:
        """Load cấu hình data sources"""
        try:
            with open(self.config_path, 'r', encoding='utf-8') as f:
                return json.load(f)
        except FileNotFoundError:
            self.logger.warning(f"Config file {self.config_path} not found. Using default config.")
            return self._create_default_config()
    
    def _create_default_config(self) -> Dict:
        """Tạo cấu hình mặc định"""
        return {
            "data_sources": {
                "customers": {
                    "file_path": "data/raw/customers.csv",
                    "file_type": "csv",
                    "encoding": "utf-8",
                    "delimiter": ",",
                    "primary_key": "customer_id"
                },
                "orders": {
                    "file_path": "data/raw/orders.csv", 
                    "file_type": "csv",
                    "encoding": "utf-8",
                    "delimiter": ",",
                    "primary_key": "order_id"
                },
                "products": {
                    "file_path": "data/raw/products.csv",
                    "file_type": "csv", 
                    "encoding": "utf-8",
                    "delimiter": ",",
                    "primary_key": "product_id"
                }
            }
        }
    
    def read_file(self, source_name: str) -> Optional[pd.DataFrame]:
        """Đọc file dữ liệu theo tên source"""
        if source_name not in self.data_sources["data_sources"]:
            self.logger.error(f"Data source '{source_name}' not found in config")
            return None
        
        source_config = self.data_sources["data_sources"][source_name]
        file_path = source_config["file_path"]
        file_type = source_config["file_type"].lower()
        
        try:
            if not Path(file_path).exists():
                self.logger.error(f"File {file_path} does not exist")
                return None
            
            self.logger.info(f"Reading {file_type} file: {file_path}")
            
            if file_type == "csv":
                df = pd.read_csv(
                    file_path,
                    encoding=source_config.get("encoding", "utf-8"),
                    delimiter=source_config.get("delimiter", ",")
                )
            elif file_type == "excel":
                df = pd.read_excel(file_path)
            elif file_type == "json":
                df = pd.read_json(file_path)
            elif file_type == "parquet":
                df = pd.read_parquet(file_path)
            else:
                self.logger.error(f"Unsupported file type: {file_type}")
                return None
            
            # Thêm metadata
            df.attrs['source_name'] = source_name
            df.attrs['loaded_at'] = datetime.now()
            df.attrs['primary_key'] = source_config.get("primary_key")
            
            self.logger.info(f"Successfully loaded {len(df)} rows from {source_name}")
            return df
            
        except Exception as e:
            self.logger.error(f"Error reading file {file_path}: {str(e)}")
            return None
    
    def read_all_sources(self) -> Dict[str, pd.DataFrame]:
        """Đọc tất cả data sources"""
        data = {}
        for source_name in self.data_sources["data_sources"].keys():
            df = self.read_file(source_name)
            if df is not None:
                data[source_name] = df
        
        self.logger.info(f"Loaded {len(data)} data sources successfully")
        return data
    
    def validate_data(self, df: pd.DataFrame, source_name: str) -> bool:
        """Validate dữ liệu cơ bản"""
        if df.empty:
            self.logger.warning(f"Data source {source_name} is empty")
            return False
        
        # Kiểm tra primary key
        primary_key = df.attrs.get('primary_key')
        if primary_key and primary_key in df.columns:
            duplicates = df[primary_key].duplicated().sum()
            if duplicates > 0:
                self.logger.warning(f"Found {duplicates} duplicate primary keys in {source_name}")
        
        # Kiểm tra null values
        null_counts = df.isnull().sum()
        if null_counts.sum() > 0:
            self.logger.info(f"Null values found in {source_name}:")
            for col, count in null_counts[null_counts > 0].items():
                self.logger.info(f"  {col}: {count} nulls")
        
        return True
    
    def clean_data(self, df: pd.DataFrame, source_name: str) -> pd.DataFrame:
        """Làm sạch dữ liệu cơ bản"""
        df_cleaned = df.copy()
        
        # Loại bỏ khoảng trắng thừa trong string columns
        string_columns = df_cleaned.select_dtypes(include=['object']).columns
        for col in string_columns:
            df_cleaned[col] = df_cleaned[col].astype(str).str.strip()
        
        # Chuẩn hóa tên cột
        df_cleaned.columns = df_cleaned.columns.str.lower().str.replace(' ', '_')
        
        self.logger.info(f"Cleaned data for {source_name}")
        return df_cleaned