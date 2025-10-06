"""
Module tự động tạo fact tables từ staging data và dimensions
"""

import pandas as pd
import sqlite3
import logging
from pathlib import Path
from typing import Dict, List, Optional, Tuple
from datetime import datetime
import json

class FactBuilder:
    """Class tự động tạo fact tables"""
    
    def __init__(self, staging_db_path: str = "data/staging.db", 
                 warehouse_db_path: str = "data/warehouse.db",
                 config_path: str = "config/facts_config.json"):
        self.staging_db_path = staging_db_path
        self.warehouse_db_path = warehouse_db_path
        self.config_path = config_path
        self.logger = self._setup_logger()
        self.facts_config = self._load_facts_config()
    
    def _setup_logger(self) -> logging.Logger:
        """Thiết lập logging"""
        logger = logging.getLogger(__name__)
        logger.setLevel(logging.INFO)
        
        if not logger.handlers:
            handler = logging.FileHandler('logs/facts.log')
            formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            handler.setFormatter(formatter)
            logger.addHandler(handler)
        
        return logger
    
    def _load_facts_config(self) -> Dict:
        """Load cấu hình facts"""
        try:
            with open(self.config_path, 'r', encoding='utf-8') as f:
                return json.load(f)
        except FileNotFoundError:
            self.logger.warning(f"Facts config {self.config_path} not found. Using default.")
            return self._create_default_facts_config()
    
    def _create_default_facts_config(self) -> Dict:
        """Tạo cấu hình facts mặc định"""
        return {
            "facts": {
                "fact_sales": {
                    "source_table": "stg_orders",
                    "grain": "order_line",  # Mức độ chi tiết
                    "dimensions": {
                        "customer_key": {
                            "dimension": "dim_customer",
                            "business_key": "customer_id",
                            "lookup_column": "customer_id"
                        },
                        "product_key": {
                            "dimension": "dim_product", 
                            "business_key": "product_id",
                            "lookup_column": "product_id"
                        },
                        "date_key": {
                            "dimension": "dim_date",
                            "business_key": "date_key",
                            "lookup_column": "order_date",
                            "date_format": "%Y%m%d"
                        }
                    },
                    "measures": [
                        "quantity", "unit_price", "line_total", 
                        "discount_amount", "tax_amount"
                    ],
                    "calculated_measures": {
                        "net_amount": "line_total - discount_amount",
                        "gross_amount": "net_amount + tax_amount"
                    }
                },
                "fact_customer_summary": {
                    "type": "aggregate",
                    "source_table": "fact_sales",
                    "grain": "customer_monthly",
                    "group_by": ["customer_key", "year", "month"],
                    "measures": {
                        "total_orders": "COUNT(*)",
                        "total_quantity": "SUM(quantity)",
                        "total_amount": "SUM(gross_amount)",
                        "avg_order_value": "AVG(gross_amount)"
                    }
                }
            }
        }
    
    def lookup_dimension_key(self, source_df: pd.DataFrame, dimension_config: Dict, 
                           dimension_df: pd.DataFrame) -> pd.Series:
        """Lookup dimension key từ business key"""
        lookup_column = dimension_config["lookup_column"]
        business_key = dimension_config["business_key"]
        
        if lookup_column not in source_df.columns:
            self.logger.warning(f"Lookup column {lookup_column} not found in source data")
            return pd.Series([None] * len(source_df))
        
        # Xử lý date key đặc biệt
        if dimension_config.get("date_format"):
            date_format = dimension_config["date_format"]
            lookup_values = pd.to_datetime(source_df[lookup_column]).dt.strftime(date_format).astype(int)
        else:
            lookup_values = source_df[lookup_column]
        
        # Tạo mapping dictionary
        if business_key in dimension_df.columns and 'surrogate_key' in dimension_df.columns:
            mapping = dict(zip(dimension_df[business_key], dimension_df['surrogate_key']))
        elif business_key in dimension_df.columns:
            # Fallback cho dim_date hoặc dimensions khác không có surrogate_key
            mapping = dict(zip(dimension_df[business_key], dimension_df[business_key]))
        else:
            # Fallback cho dim_date với date_key
            mapping = dict(zip(dimension_df.iloc[:, 0], dimension_df.iloc[:, 0]))  # date_key -> date_key
        
        # Lookup keys
        dimension_keys = lookup_values.map(mapping)
        
        # Log missing keys
        missing_count = dimension_keys.isnull().sum()
        if missing_count > 0:
            self.logger.warning(f"Found {missing_count} missing dimension keys for {dimension_config['dimension']}")
        
        return dimension_keys
    
    def calculate_measures(self, df: pd.DataFrame, calculated_measures: Dict) -> pd.DataFrame:
        """Tính toán các measures"""
        df_calc = df.copy()
        
        for measure_name, formula in calculated_measures.items():
            try:
                # Đơn giản hóa - chỉ support basic operations
                if " - " in formula:
                    parts = formula.split(" - ")
                    df_calc[measure_name] = df_calc[parts[0].strip()] - df_calc[parts[1].strip()]
                elif " + " in formula:
                    parts = formula.split(" + ")
                    df_calc[measure_name] = df_calc[parts[0].strip()] + df_calc[parts[1].strip()]
                elif " * " in formula:
                    parts = formula.split(" * ")
                    df_calc[measure_name] = df_calc[parts[0].strip()] * df_calc[parts[1].strip()]
                elif " / " in formula:
                    parts = formula.split(" / ")
                    df_calc[measure_name] = df_calc[parts[0].strip()] / df_calc[parts[1].strip()]
                else:
                    self.logger.warning(f"Unsupported formula: {formula}")
                    
            except Exception as e:
                self.logger.error(f"Error calculating measure {measure_name}: {str(e)}")
        
        return df_calc
    
    def build_transactional_fact(self, fact_name: str, config: Dict) -> pd.DataFrame:
        """Build transactional fact table"""
        source_table = config["source_table"]
        
        # Đọc source data
        with sqlite3.connect(self.staging_db_path) as conn:
            source_df = pd.read_sql_query(f"SELECT * FROM {source_table}", conn)
        
        fact_df = source_df.copy()
        
        # Lookup dimension keys
        with sqlite3.connect(self.warehouse_db_path) as conn:
            for dim_key_name, dim_config in config["dimensions"].items():
                dimension_name = dim_config["dimension"]
                
                try:
                    dimension_df = pd.read_sql_query(f"SELECT * FROM {dimension_name}", conn)
                    dimension_keys = self.lookup_dimension_key(source_df, dim_config, dimension_df)
                    fact_df[dim_key_name] = dimension_keys
                except Exception as e:
                    self.logger.error(f"Error looking up {dimension_name}: {str(e)}")
                    fact_df[dim_key_name] = None
        
        # Chọn measures
        measures = config.get("measures", [])
        available_measures = [col for col in measures if col in fact_df.columns]
        
        # Tính calculated measures
        calculated_measures = config.get("calculated_measures", {})
        if calculated_measures:
            fact_df = self.calculate_measures(fact_df, calculated_measures)
        
        # Chọn columns cuối cùng
        dimension_keys = list(config["dimensions"].keys())
        all_measures = available_measures + list(calculated_measures.keys())
        final_columns = dimension_keys + all_measures
        
        # Thêm date columns cho aggregation
        if 'order_date' in source_df.columns:
            fact_df['year'] = pd.to_datetime(source_df['order_date']).dt.year
            fact_df['month'] = pd.to_datetime(source_df['order_date']).dt.month
            final_columns.extend(['year', 'month'])
        
        # Thêm metadata
        fact_df['created_at'] = datetime.now()
        fact_df['batch_id'] = datetime.now().strftime('%Y%m%d_%H%M%S')
        
        final_columns.extend(['created_at', 'batch_id'])
        
        return fact_df[final_columns]
    
    def build_aggregate_fact(self, fact_name: str, config: Dict) -> pd.DataFrame:
        """Build aggregate fact table"""
        source_table = config["source_table"]
        
        # Đọc source data (có thể là fact table khác)
        try:
            with sqlite3.connect(self.warehouse_db_path) as conn:
                source_df = pd.read_sql_query(f"SELECT * FROM {source_table}", conn)
        except:
            # Fallback to staging
            with sqlite3.connect(self.staging_db_path) as conn:
                source_df = pd.read_sql_query(f"SELECT * FROM {source_table}", conn)
        
        # Group by columns
        group_by = config["group_by"]
        measures = config["measures"]
        
        # Tạo aggregation dictionary
        agg_dict = {}
        for measure_name, agg_func in measures.items():
            if "SUM(" in agg_func:
                column = agg_func.replace("SUM(", "").replace(")", "")
                agg_dict[column] = 'sum'
            elif "COUNT(" in agg_func:
                if agg_func == "COUNT(*)":
                    agg_dict[group_by[0]] = 'count'  # Count any column
                else:
                    column = agg_func.replace("COUNT(", "").replace(")", "")
                    agg_dict[column] = 'count'
            elif "AVG(" in agg_func:
                column = agg_func.replace("AVG(", "").replace(")", "")
                agg_dict[column] = 'mean'
            elif "MAX(" in agg_func:
                column = agg_func.replace("MAX(", "").replace(")", "")
                agg_dict[column] = 'max'
            elif "MIN(" in agg_func:
                column = agg_func.replace("MIN(", "").replace(")", "")
                agg_dict[column] = 'min'
        
        # Perform aggregation
        fact_agg = source_df.groupby(group_by).agg(agg_dict).reset_index()
        
        # Flatten column names if MultiIndex
        if isinstance(fact_agg.columns, pd.MultiIndex):
            fact_agg.columns = ['_'.join(col).strip() if col[1] else col[0] for col in fact_agg.columns.values]
        
        # Rename columns to match measure names (chỉ rename columns không phải group_by)
        column_mapping = {}
        for measure_name, agg_func in measures.items():
            if "SUM(" in agg_func:
                column = agg_func.replace("SUM(", "").replace(")", "")
                if column not in group_by:  # Không rename group_by columns
                    column_mapping[column] = measure_name
            elif "COUNT(" in agg_func:
                if agg_func == "COUNT(*)":
                    # Tìm column đầu tiên không phải group_by
                    for col in fact_agg.columns:
                        if col not in group_by:
                            column_mapping[col] = measure_name
                            break
                else:
                    column = agg_func.replace("COUNT(", "").replace(")", "")
                    if column not in group_by:
                        column_mapping[column] = measure_name
            elif "AVG(" in agg_func:
                column = agg_func.replace("AVG(", "").replace(")", "")
                if column not in group_by:
                    column_mapping[column] = measure_name
        
        fact_agg = fact_agg.rename(columns=column_mapping)
        
        # Thêm metadata
        fact_agg['created_at'] = datetime.now()
        fact_agg['batch_id'] = datetime.now().strftime('%Y%m%d_%H%M%S')
        
        return fact_agg
    
    def build_fact(self, fact_name: str) -> bool:
        """Build một fact table"""
        if fact_name not in self.facts_config["facts"]:
            self.logger.error(f"Fact {fact_name} not found in config")
            return False
        
        config = self.facts_config["facts"][fact_name]
        
        try:
            fact_type = config.get("type", "transactional")
            
            if fact_type == "transactional":
                fact_df = self.build_transactional_fact(fact_name, config)
            elif fact_type == "aggregate":
                fact_df = self.build_aggregate_fact(fact_name, config)
            else:
                self.logger.error(f"Unsupported fact type: {fact_type}")
                return False
            
            # Lưu fact table
            with sqlite3.connect(self.warehouse_db_path) as conn:
                fact_df.to_sql(fact_name, conn, index=False, if_exists='replace')
                
                # Update metadata
                conn.execute("""
                    CREATE TABLE IF NOT EXISTS fact_metadata (
                        fact_name TEXT PRIMARY KEY,
                        last_updated TIMESTAMP,
                        row_count INTEGER,
                        fact_type TEXT,
                        status TEXT
                    )
                """)
                
                conn.execute("""
                    INSERT OR REPLACE INTO fact_metadata 
                    (fact_name, last_updated, row_count, fact_type, status)
                    VALUES (?, ?, ?, ?, ?)
                """, (fact_name, datetime.now(), len(fact_df), fact_type, 'completed'))
            
            self.logger.info(f"Successfully built fact {fact_name} with {len(fact_df)} rows")
            return True
            
        except Exception as e:
            self.logger.error(f"Error building fact {fact_name}: {str(e)}")
            return False
    
    def build_all_facts(self) -> bool:
        """Build tất cả fact tables"""
        success = True
        
        # Build facts theo thứ tự dependency
        transactional_facts = []
        aggregate_facts = []
        
        for fact_name, config in self.facts_config["facts"].items():
            if config.get("type", "transactional") == "transactional":
                transactional_facts.append(fact_name)
            else:
                aggregate_facts.append(fact_name)
        
        # Build transactional facts trước
        for fact_name in transactional_facts:
            if not self.build_fact(fact_name):
                success = False
        
        # Sau đó build aggregate facts
        for fact_name in aggregate_facts:
            if not self.build_fact(fact_name):
                success = False
        
        return success
    
    def get_fact(self, fact_name: str) -> Optional[pd.DataFrame]:
        """Lấy fact table"""
        try:
            with sqlite3.connect(self.warehouse_db_path) as conn:
                df = pd.read_sql_query(f"SELECT * FROM {fact_name}", conn)
                return df
        except Exception as e:
            self.logger.error(f"Error reading fact {fact_name}: {str(e)}")
            return None
    
    def list_facts(self) -> List[str]:
        """Liệt kê tất cả fact tables"""
        try:
            with sqlite3.connect(self.warehouse_db_path) as conn:
                cursor = conn.execute("""
                    SELECT name FROM sqlite_master 
                    WHERE type='table' AND name LIKE 'fact_%'
                """)
                return [row[0] for row in cursor.fetchall()]
        except Exception as e:
            self.logger.error(f"Error listing facts: {str(e)}")
            return []