"""
Database connection utilities for CRM ETL system
"""
import os
import yaml
import logging
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
from typing import Optional, Dict, Any
import pandas as pd

class DatabaseConnector:
    def __init__(self, config_path: str = "config/database.yaml"):
        """Initialize database connector with configuration"""
        self.config = self._load_config(config_path)
        self.engine = None
        self.logger = logging.getLogger(__name__)
        
    def _load_config(self, config_path: str) -> Dict[str, Any]:
        """Load database configuration from YAML file"""
        try:
            with open(config_path, 'r', encoding='utf-8') as file:
                return yaml.safe_load(file)
        except FileNotFoundError:
            self.logger.error(f"Configuration file not found: {config_path}")
            raise
        except yaml.YAMLError as e:
            self.logger.error(f"Error parsing YAML configuration: {e}")
            raise
    
    def connect(self) -> bool:
        """Establish database connection"""
        try:
            db_config = self.config['database']
            connection_string = (
                f"postgresql://{db_config['username']}:{db_config['password']}"
                f"@{db_config['host']}:{db_config['port']}/{db_config['database']}"
            )
            
            self.engine = create_engine(connection_string)
            
            # Test connection
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            
            self.logger.info("Database connection established successfully")
            return True
            
        except SQLAlchemyError as e:
            self.logger.error(f"Database connection failed: {e}")
            return False
    
    def execute_query(self, query: str, params: Optional[Dict] = None) -> Optional[pd.DataFrame]:
        """Execute SQL query and return results as DataFrame"""
        try:
            if not self.engine:
                self.connect()
            
            with self.engine.connect() as conn:
                result = pd.read_sql(query, conn, params=params)
            
            self.logger.info(f"Query executed successfully: {query[:50]}...")
            return result
            
        except Exception as e:
            self.logger.error(f"Query execution failed: {e}")
            return None
    
    def execute_non_query(self, query: str, params: Optional[Dict] = None) -> bool:
        """Execute non-query SQL (INSERT, UPDATE, DELETE, CREATE, etc.)"""
        try:
            if not self.engine:
                self.connect()
            
            with self.engine.connect() as conn:
                conn.execute(text(query), params or {})
                conn.commit()
            
            self.logger.info(f"Non-query executed successfully: {query[:50]}...")
            return True
            
        except Exception as e:
            self.logger.error(f"Non-query execution failed: {e}")
            return False
    
    def insert_dataframe(self, df: pd.DataFrame, table_name: str, 
                        if_exists: str = 'append') -> bool:
        """Insert DataFrame into database table"""
        try:
            if not self.engine:
                self.connect()
            
            df.to_sql(table_name, self.engine, if_exists=if_exists, index=False)
            
            self.logger.info(f"DataFrame inserted into {table_name} successfully")
            return True
            
        except Exception as e:
            self.logger.error(f"DataFrame insertion failed: {e}")
            return False
    
    def table_exists(self, table_name: str) -> bool:
        """Check if table exists in database"""
        try:
            if not self.engine:
                self.connect()
            
            query = """
            SELECT EXISTS (
                SELECT FROM information_schema.tables 
                WHERE table_name = %s
            )
            """
            
            result = self.execute_query(query, {'table_name': table_name})
            return result.iloc[0, 0] if result is not None else False
            
        except Exception as e:
            self.logger.error(f"Table existence check failed: {e}")
            return False
    
    def close(self):
        """Close database connection"""
        if self.engine:
            self.engine.dispose()
            self.logger.info("Database connection closed")