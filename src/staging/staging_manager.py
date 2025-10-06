"""
Staging tables management for CRM ETL system
"""
import pandas as pd
from typing import Dict, List, Optional, Any
from datetime import datetime
from src.utils.database_connector import DatabaseConnector
from src.utils.logger import get_etl_logger

class StagingManager:
    """Class to manage staging tables creation and data loading"""
    
    def __init__(self, config_path: str = "config/database.yaml"):
        self.logger = get_etl_logger("staging")
        self.db_connector = DatabaseConnector(config_path)
        self.staging_prefix = "stg_"
    
    def create_staging_table_sql(self, table_name: str, df: pd.DataFrame) -> str:
        """
        Generate CREATE TABLE SQL for staging table based on DataFrame structure
        
        Args:
            table_name: Name of the staging table
            df: DataFrame to analyze for column types
        
        Returns:
            SQL CREATE TABLE statement
        """
        
        # Map pandas dtypes to PostgreSQL types
        dtype_mapping = {
            'object': 'TEXT',
            'int64': 'BIGINT',
            'int32': 'INTEGER',
            'float64': 'DECIMAL',
            'float32': 'REAL',
            'bool': 'BOOLEAN',
            'datetime64[ns]': 'TIMESTAMP',
            'category': 'TEXT'
        }
        
        columns = []
        for col_name, dtype in df.dtypes.items():
            # Clean column name (remove special characters, spaces)
            clean_col_name = col_name.replace(' ', '_').replace('-', '_').lower()
            
            # Map dtype to SQL type
            sql_type = dtype_mapping.get(str(dtype), 'TEXT')
            
            # Handle string length for TEXT columns
            if sql_type == 'TEXT' and not df[col_name].empty:
                max_length = df[col_name].astype(str).str.len().max()
                if max_length and max_length > 0:
                    # Use VARCHAR with appropriate length, max 1000
                    varchar_length = min(max(max_length * 2, 50), 1000)
                    sql_type = f'VARCHAR({varchar_length})'
            
            columns.append(f'    {clean_col_name} {sql_type}')
        
        # Add metadata columns
        columns.extend([
            '    etl_created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP',
            '    etl_updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP',
            '    etl_batch_id VARCHAR(50)'
        ])
        
        sql = f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
{',\\n'.join(columns)}
        );
        """
        
        return sql
    
    def create_staging_tables(self, dataframes: Dict[str, pd.DataFrame]) -> bool:
        """
        Create staging tables for all DataFrames
        
        Args:
            dataframes: Dictionary of DataFrames with table names as keys
        
        Returns:
            True if all tables created successfully, False otherwise
        """
        success = True
        
        for source_name, df in dataframes.items():
            table_name = f"{self.staging_prefix}{source_name}"
            
            try:
                self.logger.info(f"Creating staging table: {table_name}")
                
                # Drop existing table if exists
                drop_sql = f"DROP TABLE IF EXISTS {table_name};"
                self.db_connector.execute_non_query(drop_sql)
                
                # Create new table
                create_sql = self.create_staging_table_sql(table_name, df)
                
                if self.db_connector.execute_non_query(create_sql):
                    self.logger.info(f"Successfully created staging table: {table_name}")
                else:
                    self.logger.error(f"Failed to create staging table: {table_name}")
                    success = False
                    
            except Exception as e:
                self.logger.error(f"Error creating staging table {table_name}: {e}")
                success = False
        
        return success
    
    def load_data_to_staging(self, dataframes: Dict[str, pd.DataFrame], 
                           batch_id: Optional[str] = None) -> bool:
        """
        Load data into staging tables
        
        Args:
            dataframes: Dictionary of DataFrames to load
            batch_id: Optional batch identifier
        
        Returns:
            True if all data loaded successfully, False otherwise
        """
        if not batch_id:
            batch_id = datetime.now().strftime("%Y%m%d_%H%M%S")
        
        success = True
        
        for source_name, df in dataframes.items():
            table_name = f"{self.staging_prefix}{source_name}"
            
            try:
                self.logger.info(f"Loading data to staging table: {table_name}")
                
                # Prepare DataFrame for loading
                df_to_load = df.copy()
                
                # Clean column names
                df_to_load.columns = [
                    col.replace(' ', '_').replace('-', '_').lower() 
                    for col in df_to_load.columns
                ]
                
                # Add metadata columns
                df_to_load['etl_created_at'] = datetime.now()
                df_to_load['etl_updated_at'] = datetime.now()
                df_to_load['etl_batch_id'] = batch_id
                
                # Load data
                if self.db_connector.insert_dataframe(df_to_load, table_name, if_exists='append'):
                    self.logger.info(f"Successfully loaded {len(df_to_load)} rows to {table_name}")
                else:
                    self.logger.error(f"Failed to load data to {table_name}")
                    success = False
                    
            except Exception as e:
                self.logger.error(f"Error loading data to {table_name}: {e}")
                success = False
        
        return success
    
    def clean_and_validate_staging_data(self, table_name: str) -> bool:
        """
        Clean and validate data in staging table
        
        Args:
            table_name: Name of the staging table
        
        Returns:
            True if cleaning successful, False otherwise
        """
        try:
            self.logger.info(f"Cleaning and validating staging table: {table_name}")
            
            # Get data quality metrics
            quality_sql = f"""
            SELECT 
                COUNT(*) as total_rows,
                COUNT(*) - COUNT(DISTINCT *) as duplicate_rows
            FROM {table_name}
            """
            
            quality_result = self.db_connector.execute_query(quality_sql)
            
            if quality_result is not None and not quality_result.empty:
                total_rows = quality_result.iloc[0]['total_rows']
                duplicate_rows = quality_result.iloc[0]['duplicate_rows']
                
                self.logger.info(f"Table {table_name}: {total_rows} total rows, {duplicate_rows} duplicates")
                
                # Remove duplicates if any
                if duplicate_rows > 0:
                    dedup_sql = f"""
                    DELETE FROM {table_name} 
                    WHERE ctid NOT IN (
                        SELECT MIN(ctid) 
                        FROM {table_name} 
                        GROUP BY {', '.join([col for col in self._get_table_columns(table_name) if not col.startswith('etl_')])}
                    )
                    """
                    
                    if self.db_connector.execute_non_query(dedup_sql):
                        self.logger.info(f"Removed {duplicate_rows} duplicate rows from {table_name}")
                    else:
                        self.logger.error(f"Failed to remove duplicates from {table_name}")
                        return False
            
            return True
            
        except Exception as e:
            self.logger.error(f"Error cleaning staging table {table_name}: {e}")
            return False
    
    def _get_table_columns(self, table_name: str) -> List[str]:
        """Get list of column names for a table"""
        try:
            columns_sql = f"""
            SELECT column_name 
            FROM information_schema.columns 
            WHERE table_name = '{table_name}'
            ORDER BY ordinal_position
            """
            
            result = self.db_connector.execute_query(columns_sql)
            
            if result is not None and not result.empty:
                return result['column_name'].tolist()
            
            return []
            
        except Exception as e:
            self.logger.error(f"Error getting table columns: {e}")
            return []
    
    def get_staging_table_info(self, table_name: str) -> Dict[str, Any]:
        """
        Get information about staging table
        
        Args:
            table_name: Name of the staging table
        
        Returns:
            Dictionary with table information
        """
        try:
            info_sql = f"""
            SELECT 
                COUNT(*) as row_count,
                COUNT(DISTINCT etl_batch_id) as batch_count,
                MIN(etl_created_at) as first_load,
                MAX(etl_created_at) as last_load
            FROM {table_name}
            """
            
            result = self.db_connector.execute_query(info_sql)
            
            if result is not None and not result.empty:
                return {
                    'table_name': table_name,
                    'row_count': result.iloc[0]['row_count'],
                    'batch_count': result.iloc[0]['batch_count'],
                    'first_load': result.iloc[0]['first_load'],
                    'last_load': result.iloc[0]['last_load'],
                    'columns': self._get_table_columns(table_name)
                }
            
            return {'error': 'No data found'}
            
        except Exception as e:
            self.logger.error(f"Error getting table info: {e}")
            return {'error': str(e)}
    
    def truncate_staging_table(self, table_name: str) -> bool:
        """
        Truncate staging table
        
        Args:
            table_name: Name of the staging table to truncate
        
        Returns:
            True if successful, False otherwise
        """
        try:
            truncate_sql = f"TRUNCATE TABLE {table_name};"
            
            if self.db_connector.execute_non_query(truncate_sql):
                self.logger.info(f"Successfully truncated table: {table_name}")
                return True
            else:
                self.logger.error(f"Failed to truncate table: {table_name}")
                return False
                
        except Exception as e:
            self.logger.error(f"Error truncating table {table_name}: {e}")
            return False