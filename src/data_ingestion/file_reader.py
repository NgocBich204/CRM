"""
Data ingestion module for reading various file formats
"""
import pandas as pd
import os
from typing import Optional, Dict, Any, List
from pathlib import Path
import yaml
from src.utils.logger import get_etl_logger

class FileReader:
    """Class to handle reading data from various file formats"""
    
    def __init__(self, config_path: str = "config/database.yaml"):
        self.logger = get_etl_logger("file_reader")
        self.config = self._load_config(config_path)
        self.supported_formats = ['.csv', '.xlsx', '.xls', '.json', '.parquet']
    
    def _load_config(self, config_path: str) -> Dict[str, Any]:
        """Load configuration from YAML file"""
        try:
            with open(config_path, 'r', encoding='utf-8') as file:
                return yaml.safe_load(file)
        except Exception as e:
            self.logger.error(f"Failed to load config: {e}")
            return {}
    
    def read_file(self, file_path: str, **kwargs) -> Optional[pd.DataFrame]:
        """
        Read file based on its extension
        
        Args:
            file_path: Path to the file
            **kwargs: Additional parameters for pandas read functions
        
        Returns:
            DataFrame or None if failed
        """
        try:
            if not os.path.exists(file_path):
                self.logger.error(f"File not found: {file_path}")
                return None
            
            file_ext = Path(file_path).suffix.lower()
            
            if file_ext not in self.supported_formats:
                self.logger.error(f"Unsupported file format: {file_ext}")
                return None
            
            self.logger.info(f"Reading file: {file_path}")
            
            if file_ext == '.csv':
                df = pd.read_csv(file_path, **kwargs)
            elif file_ext in ['.xlsx', '.xls']:
                df = pd.read_excel(file_path, **kwargs)
            elif file_ext == '.json':
                df = pd.read_json(file_path, **kwargs)
            elif file_ext == '.parquet':
                df = pd.read_parquet(file_path, **kwargs)
            
            self.logger.info(f"Successfully read {len(df)} rows from {file_path}")
            return df
            
        except Exception as e:
            self.logger.error(f"Failed to read file {file_path}: {e}")
            return None
    
    def read_multiple_files(self, file_paths: List[str], 
                          combine: bool = False) -> Dict[str, pd.DataFrame]:
        """
        Read multiple files
        
        Args:
            file_paths: List of file paths
            combine: Whether to combine all DataFrames into one
        
        Returns:
            Dictionary of DataFrames or combined DataFrame
        """
        dataframes = {}
        
        for file_path in file_paths:
            file_name = Path(file_path).stem
            df = self.read_file(file_path)
            
            if df is not None:
                dataframes[file_name] = df
        
        if combine and dataframes:
            try:
                combined_df = pd.concat(dataframes.values(), ignore_index=True)
                self.logger.info(f"Combined {len(dataframes)} files into single DataFrame")
                return {"combined": combined_df}
            except Exception as e:
                self.logger.error(f"Failed to combine DataFrames: {e}")
        
        return dataframes
    
    def read_data_sources(self) -> Dict[str, pd.DataFrame]:
        """
        Read all data sources defined in configuration
        
        Returns:
            Dictionary of DataFrames with source names as keys
        """
        dataframes = {}
        
        if 'data_sources' not in self.config:
            self.logger.warning("No data sources found in configuration")
            return dataframes
        
        for source_name, file_path in self.config['data_sources'].items():
            self.logger.info(f"Reading data source: {source_name}")
            
            df = self.read_file(file_path)
            if df is not None:
                dataframes[source_name] = df
            else:
                self.logger.error(f"Failed to read data source: {source_name}")
        
        return dataframes
    
    def validate_data(self, df: pd.DataFrame, 
                     required_columns: Optional[List[str]] = None) -> bool:
        """
        Validate DataFrame structure and content
        
        Args:
            df: DataFrame to validate
            required_columns: List of required column names
        
        Returns:
            True if validation passes, False otherwise
        """
        try:
            # Check if DataFrame is empty
            if df.empty:
                self.logger.warning("DataFrame is empty")
                return False
            
            # Check required columns
            if required_columns:
                missing_columns = set(required_columns) - set(df.columns)
                if missing_columns:
                    self.logger.error(f"Missing required columns: {missing_columns}")
                    return False
            
            # Check for duplicate rows
            duplicates = df.duplicated().sum()
            if duplicates > 0:
                self.logger.warning(f"Found {duplicates} duplicate rows")
            
            # Check for missing values
            missing_values = df.isnull().sum().sum()
            if missing_values > 0:
                self.logger.info(f"Found {missing_values} missing values")
            
            self.logger.info("Data validation completed successfully")
            return True
            
        except Exception as e:
            self.logger.error(f"Data validation failed: {e}")
            return False
    
    def get_file_info(self, file_path: str) -> Dict[str, Any]:
        """
        Get information about a file
        
        Args:
            file_path: Path to the file
        
        Returns:
            Dictionary with file information
        """
        try:
            if not os.path.exists(file_path):
                return {"error": "File not found"}
            
            file_stat = os.stat(file_path)
            file_info = {
                "path": file_path,
                "size_bytes": file_stat.st_size,
                "size_mb": round(file_stat.st_size / (1024 * 1024), 2),
                "modified_time": pd.Timestamp.fromtimestamp(file_stat.st_mtime),
                "extension": Path(file_path).suffix.lower()
            }
            
            # Try to get row count if it's a supported format
            if file_info["extension"] in self.supported_formats:
                df = self.read_file(file_path)
                if df is not None:
                    file_info["row_count"] = len(df)
                    file_info["column_count"] = len(df.columns)
                    file_info["columns"] = df.columns.tolist()
            
            return file_info
            
        except Exception as e:
            self.logger.error(f"Failed to get file info: {e}")
            return {"error": str(e)}