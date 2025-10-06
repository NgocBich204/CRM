"""
Logging configuration for CRM ETL system
"""
import logging
import os
from datetime import datetime
from typing import Optional

def setup_logger(name: str, log_level: str = "INFO", 
                log_file: Optional[str] = None) -> logging.Logger:
    """
    Setup logger with console and file handlers
    
    Args:
        name: Logger name
        log_level: Logging level (DEBUG, INFO, WARNING, ERROR, CRITICAL)
        log_file: Optional log file path
    
    Returns:
        Configured logger instance
    """
    
    # Create logger
    logger = logging.getLogger(name)
    logger.setLevel(getattr(logging, log_level.upper()))
    
    # Clear existing handlers
    logger.handlers.clear()
    
    # Create formatter
    formatter = logging.Formatter(
        '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    
    # Console handler
    console_handler = logging.StreamHandler()
    console_handler.setLevel(getattr(logging, log_level.upper()))
    console_handler.setFormatter(formatter)
    logger.addHandler(console_handler)
    
    # File handler (if specified)
    if log_file:
        # Ensure log directory exists
        os.makedirs(os.path.dirname(log_file), exist_ok=True)
        
        file_handler = logging.FileHandler(log_file, encoding='utf-8')
        file_handler.setLevel(getattr(logging, log_level.upper()))
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)
    
    return logger

def get_etl_logger(module_name: str) -> logging.Logger:
    """
    Get logger for ETL modules with standardized configuration
    
    Args:
        module_name: Name of the ETL module
    
    Returns:
        Configured logger instance
    """
    timestamp = datetime.now().strftime("%Y%m%d")
    log_file = f"logs/etl_{module_name}_{timestamp}.log"
    
    return setup_logger(
        name=f"etl.{module_name}",
        log_level="INFO",
        log_file=log_file
    )