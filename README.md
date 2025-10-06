# CRM Data Warehouse - Hệ thống tự động hóa xử lý dữ liệu

Hệ thống tự động hóa hoàn chỉnh để xây dựng Data Warehouse cho CRM, hỗ trợ phân tích dữ liệu khách hàng và chiến lược quảng cáo trong thương mại điện tử.

## 🎯 Tính năng chính

- **Tự động đọc dữ liệu**: Hỗ trợ CSV, Excel, JSON, Parquet
- **Staging Tables**: Xử lý và làm sạch dữ liệu tự động
- **Dimension Tables**: Tự động tạo dimensions với SCD Type 1 & 2
- **Fact Tables**: Tự động tạo fact tables và aggregate tables
- **Data Quality**: Kiểm tra chất lượng dữ liệu tự động
- **Scheduling**: Chạy tự động theo lịch trình
- **Logging**: Theo dõi và ghi log chi tiết

## 📁 Cấu trúc dự án

```
CRM/
├── src/                          # Source code chính
│   ├── data_reader/             # Module đọc dữ liệu
│   ├── staging/                 # Module staging tables
│   ├── dimensions/              # Module dimension tables
│   ├── facts/                   # Module fact tables
│   └── orchestrator/            # Pipeline orchestrator
├── config/                      # File cấu hình
├── data/                        # Dữ liệu
│   ├── raw/                     # Dữ liệu thô
│   ├── processed/               # Dữ liệu đã xử lý
│   └── backups/                 # Backup
├── logs/                        # Log files
├── sql/                         # SQL scripts (optional)
├── run_pipeline.py              # Script chạy pipeline
├── schedule_pipeline.py         # Script scheduling
└── requirements.txt             # Dependencies
```

## 🚀 Cài đặt và sử dụng

### 1. Cài đặt dependencies

```bash
pip install -r requirements.txt
```

### 2. Tạo sample data để test

```bash
python run_pipeline.py --create-sample
```

### 3. Chạy pipeline một lần

```bash
python run_pipeline.py
```

### 4. Chạy với verbose logging

```bash
python run_pipeline.py --verbose
```

## ⏰ Tự động hóa với Scheduling

### Python Scheduler (Chạy liên tục)

```bash
# Chạy hàng ngày lúc 2:00 AM
python schedule_pipeline.py --frequency daily --time 02:00

# Chạy mỗi giờ
python schedule_pipeline.py --frequency hourly

# Chạy hàng tuần (thứ 2)
python schedule_pipeline.py --frequency weekly --time 02:00
```

### Linux/Mac Cron Job

```bash
# Tạo cron job
python schedule_pipeline.py --mode cron --frequency daily --time 02:00

# Thêm vào crontab
crontab -e
# Thêm dòng được generate
```

### Windows Task Scheduler

```bash
# Tạo Windows Task (chạy với quyền Administrator)
python schedule_pipeline.py --mode windows --frequency daily --time 02:00
```

## 📊 Cấu trúc Data Warehouse

### Staging Tables
- `stg_customers`: Dữ liệu khách hàng đã làm sạch
- `stg_orders`: Dữ liệu đơn hàng
- `stg_products`: Dữ liệu sản phẩm
- `stg_order_items`: Chi tiết đơn hàng

### Dimension Tables
- `dim_customer`: Customer dimension (SCD Type 2)
- `dim_product`: Product dimension (SCD Type 2)
- `dim_date`: Date dimension (generated)
- `dim_geography`: Geography dimension
- `dim_product_category`: Product category dimension

### Fact Tables
- `fact_sales`: Transaction-level sales data
- `fact_customer_monthly`: Monthly customer aggregates
- `fact_product_performance`: Monthly product performance

## ⚙️ Cấu hình

### Data Sources (`config/data_sources.json`)
```json
{
  "data_sources": {
    "customers": {
      "file_path": "data/raw/customers.csv",
      "file_type": "csv",
      "primary_key": "customer_id"
    }
  }
}
```

### Staging Config (`config/staging_config.json`)
Cấu hình transformations cho staging tables.

### Dimensions Config (`config/dimensions_config.json`)
Cấu hình dimension tables và SCD types.

### Facts Config (`config/facts_config.json`)
Cấu hình fact tables và measures.

### Pipeline Config (`config/pipeline_config.json`)
Cấu hình chung cho pipeline, quality checks, scheduling.

## 📈 Monitoring và Logging

### Log Files
- `logs/pipeline.log`: Main pipeline log
- `logs/data_reader.log`: Data reading log
- `logs/staging.log`: Staging process log
- `logs/dimensions.log`: Dimension building log
- `logs/facts.log`: Fact building log
- `logs/scheduler.log`: Scheduler log

### Execution Reports
Pipeline tự động tạo execution reports trong `logs/pipeline_execution_*.json`

## 🔧 Tùy chỉnh và mở rộng

### Thêm Data Source mới
1. Thêm vào `config/data_sources.json`
2. Thêm staging config tương ứng
3. Pipeline sẽ tự động xử lý

### Thêm Transformation mới
1. Thêm method vào `StagingManager` class
2. Thêm vào staging config
3. Transformation sẽ được áp dụng tự động

### Thêm Dimension mới
1. Thêm vào `config/dimensions_config.json`
2. Pipeline sẽ tự động build dimension

### Thêm Fact Table mới
1. Thêm vào `config/facts_config.json`
2. Pipeline sẽ tự động build fact table

## 📋 Data Quality Checks

- **Row Count Validation**: Kiểm tra số lượng records
- **Null Check**: Kiểm tra tỷ lệ null values
- **Duplicate Check**: Kiểm tra duplicate records
- **Referential Integrity**: Kiểm tra foreign key constraints
- **Data Freshness**: Kiểm tra độ mới của dữ liệu

## 🎯 Use Cases cho CRM

### 1. Phân tích khách hàng
- Customer segmentation
- Customer lifetime value
- Churn prediction data prep

### 2. Phân tích sản phẩm
- Product performance
- Category analysis
- Inventory optimization

### 3. Phân tích bán hàng
- Sales trends
- Seasonal patterns
- Revenue analysis

### 4. Marketing Analytics
- Campaign effectiveness
- Customer acquisition cost
- ROI analysis

## 🚨 Troubleshooting

### Lỗi thường gặp

1. **File not found**: Kiểm tra đường dẫn trong config
2. **Database locked**: Đảm bảo không có process khác đang sử dụng DB
3. **Memory error**: Giảm batch size trong config
4. **Permission error**: Kiểm tra quyền write vào thư mục

### Debug

```bash
# Chạy với verbose logging
python run_pipeline.py --verbose

# Kiểm tra logs
tail -f logs/pipeline.log
```

## 🔄 Backup và Recovery

Pipeline tự động backup dữ liệu:
- Retention: 30 ngày (configurable)
- Location: `data/backups/`
- Format: SQLite database files

## 📞 Hỗ trợ

Để được hỗ trợ:
1. Kiểm tra logs trong thư mục `logs/`
2. Xem execution reports
3. Kiểm tra cấu hình files

## 🎉 Kết luận

Hệ thống này cung cấp giải pháp hoàn chỉnh để tự động hóa Data Warehouse cho CRM:

- ✅ **Tự động hoàn toàn**: Từ đọc file đến tạo fact tables
- ✅ **Có thể mở rộng**: Dễ dàng thêm data sources và transformations
- ✅ **Monitoring tốt**: Logging và quality checks chi tiết
- ✅ **Scheduling linh hoạt**: Hỗ trợ nhiều cách scheduling
- ✅ **Cấu hình dễ dàng**: JSON configs cho tất cả components

Bây giờ bạn có thể tập trung vào phân tích dữ liệu thay vì lo lắng về việc xử lý dữ liệu!