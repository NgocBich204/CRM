"""
Orchestrator chính để tự động hóa toàn bộ data warehouse pipeline
"""

import sys
import os
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from data_reader.file_reader import DataFileReader
from staging.staging_manager import StagingManager
from dimensions.dimension_builder import DimensionBuilder
from facts.fact_builder import FactBuilder

import logging
import json
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple

class DataWarehousePipeline:
    """Orchestrator chính cho data warehouse pipeline"""
    
    def __init__(self, config_path: str = "config/pipeline_config.json"):
        self.config_path = config_path
        self.logger = self._setup_logger()
        self.pipeline_config = self._load_pipeline_config()
        
        # Initialize components
        self.data_reader = DataFileReader()
        self.staging_manager = StagingManager()
        self.dimension_builder = DimensionBuilder()
        self.fact_builder = FactBuilder()
        
        self.execution_log = []
    
    def _setup_logger(self) -> logging.Logger:
        """Thiết lập logging"""
        # Tạo logs directory
        Path("logs").mkdir(exist_ok=True)
        
        logger = logging.getLogger(__name__)
        logger.setLevel(logging.INFO)
        
        if not logger.handlers:
            # File handler
            file_handler = logging.FileHandler('logs/pipeline.log')
            file_formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            file_handler.setFormatter(file_formatter)
            logger.addHandler(file_handler)
            
            # Console handler
            console_handler = logging.StreamHandler()
            console_formatter = logging.Formatter(
                '%(asctime)s - %(levelname)s - %(message)s'
            )
            console_handler.setFormatter(console_formatter)
            logger.addHandler(console_handler)
        
        return logger
    
    def _load_pipeline_config(self) -> Dict:
        """Load cấu hình pipeline"""
        try:
            with open(self.config_path, 'r', encoding='utf-8') as f:
                return json.load(f)
        except FileNotFoundError:
            self.logger.warning(f"Pipeline config {self.config_path} not found. Using default.")
            return self._create_default_pipeline_config()
    
    def _create_default_pipeline_config(self) -> Dict:
        """Tạo cấu hình pipeline mặc định"""
        return {
            "pipeline": {
                "name": "CRM Data Warehouse Pipeline",
                "description": "Tự động hóa xây dựng data warehouse cho CRM",
                "steps": [
                    "extract_data",
                    "load_staging", 
                    "build_dimensions",
                    "build_facts",
                    "data_quality_check"
                ],
                "schedule": {
                    "frequency": "daily",
                    "time": "02:00"
                },
                "notifications": {
                    "on_success": True,
                    "on_failure": True,
                    "email": "admin@company.com"
                }
            },
            "data_quality": {
                "checks": [
                    "row_count_validation",
                    "null_check",
                    "duplicate_check",
                    "referential_integrity"
                ],
                "thresholds": {
                    "max_null_percentage": 10,
                    "max_duplicate_percentage": 5
                }
            }
        }
    
    def log_step(self, step_name: str, status: str, message: str = "", 
                 duration: float = 0, row_count: int = 0):
        """Log execution step"""
        log_entry = {
            "timestamp": datetime.now().isoformat(),
            "step": step_name,
            "status": status,
            "message": message,
            "duration_seconds": duration,
            "row_count": row_count
        }
        self.execution_log.append(log_entry)
        
        if status == "SUCCESS":
            self.logger.info(f"✅ {step_name}: {message} ({duration:.2f}s, {row_count} rows)")
        elif status == "WARNING":
            self.logger.warning(f"⚠️  {step_name}: {message}")
        else:
            self.logger.error(f"❌ {step_name}: {message}")
    
    def extract_data(self) -> Tuple[bool, Dict]:
        """Bước 1: Extract data từ files"""
        start_time = datetime.now()
        step_name = "EXTRACT_DATA"
        
        try:
            self.logger.info("🔄 Starting data extraction...")
            
            # Đọc tất cả data sources
            data_dict = self.data_reader.read_all_sources()
            
            if not data_dict:
                self.log_step(step_name, "FAILED", "No data sources found or all failed to load")
                return False, {}
            
            # Validate data
            total_rows = 0
            for source_name, df in data_dict.items():
                if not self.data_reader.validate_data(df, source_name):
                    self.log_step(step_name, "WARNING", f"Data validation issues in {source_name}")
                
                # Clean data
                data_dict[source_name] = self.data_reader.clean_data(df, source_name)
                total_rows += len(df)
            
            duration = (datetime.now() - start_time).total_seconds()
            self.log_step(step_name, "SUCCESS", 
                         f"Extracted {len(data_dict)} data sources", 
                         duration, total_rows)
            
            return True, data_dict
            
        except Exception as e:
            duration = (datetime.now() - start_time).total_seconds()
            self.log_step(step_name, "FAILED", f"Extraction failed: {str(e)}", duration)
            return False, {}
    
    def load_staging(self, data_dict: Dict) -> bool:
        """Bước 2: Load data vào staging tables"""
        start_time = datetime.now()
        step_name = "LOAD_STAGING"
        
        try:
            self.logger.info("🔄 Loading data to staging tables...")
            
            success = self.staging_manager.process_to_staging(data_dict)
            
            if success:
                total_rows = sum(len(df) for df in data_dict.values())
                duration = (datetime.now() - start_time).total_seconds()
                self.log_step(step_name, "SUCCESS", 
                             f"Loaded {len(data_dict)} staging tables", 
                             duration, total_rows)
                return True
            else:
                duration = (datetime.now() - start_time).total_seconds()
                self.log_step(step_name, "FAILED", "Failed to load staging tables", duration)
                return False
                
        except Exception as e:
            duration = (datetime.now() - start_time).total_seconds()
            self.log_step(step_name, "FAILED", f"Staging load failed: {str(e)}", duration)
            return False
    
    def build_dimensions(self) -> bool:
        """Bước 3: Build dimension tables"""
        start_time = datetime.now()
        step_name = "BUILD_DIMENSIONS"
        
        try:
            self.logger.info("🔄 Building dimension tables...")
            
            success = self.dimension_builder.build_all_dimensions()
            
            if success:
                dimensions = self.dimension_builder.list_dimensions()
                total_rows = 0
                for dim_name in dimensions:
                    dim_df = self.dimension_builder.get_dimension(dim_name)
                    if dim_df is not None:
                        total_rows += len(dim_df)
                
                duration = (datetime.now() - start_time).total_seconds()
                self.log_step(step_name, "SUCCESS", 
                             f"Built {len(dimensions)} dimensions", 
                             duration, total_rows)
                return True
            else:
                duration = (datetime.now() - start_time).total_seconds()
                self.log_step(step_name, "FAILED", "Failed to build dimensions", duration)
                return False
                
        except Exception as e:
            duration = (datetime.now() - start_time).total_seconds()
            self.log_step(step_name, "FAILED", f"Dimension build failed: {str(e)}", duration)
            return False
    
    def build_facts(self) -> bool:
        """Bước 4: Build fact tables"""
        start_time = datetime.now()
        step_name = "BUILD_FACTS"
        
        try:
            self.logger.info("🔄 Building fact tables...")
            
            success = self.fact_builder.build_all_facts()
            
            if success:
                facts = self.fact_builder.list_facts()
                total_rows = 0
                for fact_name in facts:
                    fact_df = self.fact_builder.get_fact(fact_name)
                    if fact_df is not None:
                        total_rows += len(fact_df)
                
                duration = (datetime.now() - start_time).total_seconds()
                self.log_step(step_name, "SUCCESS", 
                             f"Built {len(facts)} fact tables", 
                             duration, total_rows)
                return True
            else:
                duration = (datetime.now() - start_time).total_seconds()
                self.log_step(step_name, "FAILED", "Failed to build facts", duration)
                return False
                
        except Exception as e:
            duration = (datetime.now() - start_time).total_seconds()
            self.log_step(step_name, "FAILED", f"Fact build failed: {str(e)}", duration)
            return False
    
    def data_quality_check(self) -> bool:
        """Bước 5: Data quality checks"""
        start_time = datetime.now()
        step_name = "DATA_QUALITY_CHECK"
        
        try:
            self.logger.info("🔄 Running data quality checks...")
            
            quality_issues = []
            
            # Check dimensions
            dimensions = self.dimension_builder.list_dimensions()
            for dim_name in dimensions:
                dim_df = self.dimension_builder.get_dimension(dim_name)
                if dim_df is not None:
                    # Null check
                    null_percentage = (dim_df.isnull().sum().sum() / (len(dim_df) * len(dim_df.columns))) * 100
                    if null_percentage > self.pipeline_config["data_quality"]["thresholds"]["max_null_percentage"]:
                        quality_issues.append(f"{dim_name}: High null percentage ({null_percentage:.2f}%)")
            
            # Check facts
            facts = self.fact_builder.list_facts()
            for fact_name in facts:
                fact_df = self.fact_builder.get_fact(fact_name)
                if fact_df is not None:
                    # Row count check
                    if len(fact_df) == 0:
                        quality_issues.append(f"{fact_name}: Empty fact table")
            
            duration = (datetime.now() - start_time).total_seconds()
            
            if quality_issues:
                self.log_step(step_name, "WARNING", 
                             f"Found {len(quality_issues)} quality issues", 
                             duration)
                for issue in quality_issues:
                    self.logger.warning(f"  - {issue}")
            else:
                self.log_step(step_name, "SUCCESS", "All quality checks passed", duration)
            
            return len(quality_issues) == 0
            
        except Exception as e:
            duration = (datetime.now() - start_time).total_seconds()
            self.log_step(step_name, "FAILED", f"Quality check failed: {str(e)}", duration)
            return False
    
    def run_full_pipeline(self) -> bool:
        """Chạy toàn bộ pipeline"""
        pipeline_start = datetime.now()
        self.logger.info("🚀 Starting Data Warehouse Pipeline...")
        self.logger.info("="*60)
        
        try:
            # Step 1: Extract data
            success, data_dict = self.extract_data()
            if not success:
                return False
            
            # Step 2: Load staging
            success = self.load_staging(data_dict)
            if not success:
                return False
            
            # Step 3: Build dimensions
            success = self.build_dimensions()
            if not success:
                return False
            
            # Step 4: Build facts
            success = self.build_facts()
            if not success:
                return False
            
            # Step 5: Data quality check
            self.data_quality_check()  # Continue even if quality issues
            
            # Pipeline completed
            total_duration = (datetime.now() - pipeline_start).total_seconds()
            self.logger.info("="*60)
            self.logger.info(f"✅ Pipeline completed successfully in {total_duration:.2f} seconds")
            
            self._save_execution_log()
            return True
            
        except Exception as e:
            total_duration = (datetime.now() - pipeline_start).total_seconds()
            self.logger.error("="*60)
            self.logger.error(f"❌ Pipeline failed after {total_duration:.2f} seconds: {str(e)}")
            self._save_execution_log()
            return False
    
    def _save_execution_log(self):
        """Lưu execution log"""
        try:
            log_file = f"logs/pipeline_execution_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
            with open(log_file, 'w', encoding='utf-8') as f:
                json.dump({
                    "pipeline_config": self.pipeline_config,
                    "execution_log": self.execution_log,
                    "summary": self._generate_summary()
                }, f, indent=2, ensure_ascii=False)
            
            self.logger.info(f"📄 Execution log saved to {log_file}")
            
        except Exception as e:
            self.logger.error(f"Failed to save execution log: {str(e)}")
    
    def _generate_summary(self) -> Dict:
        """Tạo summary của pipeline execution"""
        successful_steps = len([log for log in self.execution_log if log["status"] == "SUCCESS"])
        failed_steps = len([log for log in self.execution_log if log["status"] == "FAILED"])
        warning_steps = len([log for log in self.execution_log if log["status"] == "WARNING"])
        
        total_duration = sum(log["duration_seconds"] for log in self.execution_log)
        total_rows = sum(log["row_count"] for log in self.execution_log)
        
        return {
            "total_steps": len(self.execution_log),
            "successful_steps": successful_steps,
            "failed_steps": failed_steps,
            "warning_steps": warning_steps,
            "total_duration_seconds": total_duration,
            "total_rows_processed": total_rows,
            "pipeline_status": "SUCCESS" if failed_steps == 0 else "FAILED"
        }

def main():
    """Main function để chạy pipeline"""
    pipeline = DataWarehousePipeline()
    success = pipeline.run_full_pipeline()
    
    if success:
        print("🎉 Data Warehouse Pipeline completed successfully!")
        return 0
    else:
        print("💥 Data Warehouse Pipeline failed!")
        return 1

if __name__ == "__main__":
    exit(main())