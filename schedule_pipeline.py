#!/usr/bin/env python3
"""
Script để schedule và chạy pipeline tự động
Hỗ trợ cron job và Windows Task Scheduler
"""

import sys
import os
import time
import schedule
import argparse
import logging
from datetime import datetime, timedelta
from pathlib import Path

# Add src to path
sys.path.append('src')

from orchestrator.pipeline_orchestrator import DataWarehousePipeline

class PipelineScheduler:
    """Class để schedule pipeline"""
    
    def __init__(self, config_path: str = "config/pipeline_config.json"):
        self.config_path = config_path
        self.pipeline = DataWarehousePipeline(config_path)
        self.logger = self._setup_logger()
        
    def _setup_logger(self):
        """Setup logging cho scheduler"""
        logger = logging.getLogger('scheduler')
        logger.setLevel(logging.INFO)
        
        if not logger.handlers:
            handler = logging.FileHandler('logs/scheduler.log')
            formatter = logging.Formatter(
                '%(asctime)s - %(name)s - %(levelname)s - %(message)s'
            )
            handler.setFormatter(formatter)
            logger.addHandler(handler)
            
            # Console handler
            console_handler = logging.StreamHandler()
            console_handler.setFormatter(formatter)
            logger.addHandler(console_handler)
        
        return logger
    
    def run_scheduled_pipeline(self):
        """Chạy pipeline theo schedule"""
        self.logger.info("🕐 Starting scheduled pipeline execution...")
        
        try:
            success = self.pipeline.run_full_pipeline()
            
            if success:
                self.logger.info("✅ Scheduled pipeline completed successfully")
                self._send_success_notification()
            else:
                self.logger.error("❌ Scheduled pipeline failed")
                self._send_failure_notification()
                
        except Exception as e:
            self.logger.error(f"💥 Scheduled pipeline error: {str(e)}")
            self._send_failure_notification(str(e))
    
    def _send_success_notification(self):
        """Gửi thông báo thành công"""
        # Có thể implement email, Slack, etc.
        self.logger.info("📧 Success notification sent")
    
    def _send_failure_notification(self, error_msg: str = ""):
        """Gửi thông báo lỗi"""
        # Có thể implement email, Slack, etc.
        self.logger.error(f"📧 Failure notification sent: {error_msg}")
    
    def setup_daily_schedule(self, time_str: str = "02:00"):
        """Setup schedule hàng ngày"""
        schedule.every().day.at(time_str).do(self.run_scheduled_pipeline)
        self.logger.info(f"📅 Daily schedule set for {time_str}")
    
    def setup_hourly_schedule(self):
        """Setup schedule hàng giờ"""
        schedule.every().hour.do(self.run_scheduled_pipeline)
        self.logger.info("📅 Hourly schedule set")
    
    def setup_weekly_schedule(self, day: str = "monday", time_str: str = "02:00"):
        """Setup schedule hàng tuần"""
        getattr(schedule.every(), day.lower()).at(time_str).do(self.run_scheduled_pipeline)
        self.logger.info(f"📅 Weekly schedule set for {day} at {time_str}")
    
    def run_scheduler(self):
        """Chạy scheduler"""
        self.logger.info("🔄 Starting pipeline scheduler...")
        self.logger.info("Press Ctrl+C to stop")
        
        try:
            while True:
                schedule.run_pending()
                time.sleep(60)  # Check every minute
                
        except KeyboardInterrupt:
            self.logger.info("⏹️  Scheduler stopped by user")

def create_cron_job(frequency: str = "daily", time_str: str = "02:00"):
    """Tạo cron job cho Linux/Mac"""
    script_path = os.path.abspath("run_pipeline.py")
    log_path = os.path.abspath("logs/cron.log")
    
    if frequency == "daily":
        hour, minute = time_str.split(":")
        cron_expression = f"{minute} {hour} * * *"
    elif frequency == "hourly":
        cron_expression = "0 * * * *"
    elif frequency == "weekly":
        hour, minute = time_str.split(":")
        cron_expression = f"{minute} {hour} * * 1"  # Monday
    else:
        raise ValueError(f"Unsupported frequency: {frequency}")
    
    cron_command = f"{cron_expression} cd {os.getcwd()} && python {script_path} >> {log_path} 2>&1"
    
    print(f"📋 Add this line to your crontab (crontab -e):")
    print(f"   {cron_command}")
    print()
    print("📝 Or run this command to add automatically:")
    print(f"   echo '{cron_command}' | crontab -")

def create_windows_task(frequency: str = "daily", time_str: str = "02:00"):
    """Tạo Windows Task Scheduler task"""
    script_path = os.path.abspath("run_pipeline.py")
    
    if frequency == "daily":
        schedule_type = "DAILY"
        schedule_modifier = "/mo 1"
    elif frequency == "hourly":
        schedule_type = "HOURLY"
        schedule_modifier = "/mo 1"
    elif frequency == "weekly":
        schedule_type = "WEEKLY"
        schedule_modifier = "/mo 1 /d MON"
    else:
        raise ValueError(f"Unsupported frequency: {frequency}")
    
    task_command = f'''schtasks /create /tn "CRM_DataWarehouse_Pipeline" /tr "python {script_path}" /sc {schedule_type} {schedule_modifier} /st {time_str}'''
    
    print(f"📋 Run this command in Command Prompt (as Administrator):")
    print(f"   {task_command}")

def main():
    """Main function"""
    parser = argparse.ArgumentParser(description='CRM Data Warehouse Pipeline Scheduler')
    parser.add_argument('--mode', choices=['run', 'cron', 'windows'], default='run',
                       help='Scheduler mode: run (Python scheduler), cron (Linux/Mac), windows (Windows Task)')
    parser.add_argument('--frequency', choices=['daily', 'hourly', 'weekly'], default='daily',
                       help='Schedule frequency')
    parser.add_argument('--time', default='02:00',
                       help='Time to run (HH:MM format)')
    parser.add_argument('--config', default='config/pipeline_config.json',
                       help='Path to pipeline config file')
    
    args = parser.parse_args()
    
    print("⏰ CRM Data Warehouse Pipeline Scheduler")
    print("=" * 50)
    
    # Create directories
    Path("logs").mkdir(exist_ok=True)
    
    if args.mode == 'run':
        # Python scheduler mode
        scheduler = PipelineScheduler(args.config)
        
        if args.frequency == 'daily':
            scheduler.setup_daily_schedule(args.time)
        elif args.frequency == 'hourly':
            scheduler.setup_hourly_schedule()
        elif args.frequency == 'weekly':
            scheduler.setup_weekly_schedule(time_str=args.time)
        
        scheduler.run_scheduler()
        
    elif args.mode == 'cron':
        # Generate cron job
        create_cron_job(args.frequency, args.time)
        
    elif args.mode == 'windows':
        # Generate Windows Task
        create_windows_task(args.frequency, args.time)

if __name__ == "__main__":
    main()