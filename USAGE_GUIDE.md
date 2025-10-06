# 🚀 Hướng dẫn sử dụng CRM Data Warehouse

## 📋 Tóm tắt nhanh

Hệ thống này tự động hóa hoàn toàn quy trình Data Warehouse của bạn:
**File dữ liệu → Staging Tables → Dimension Tables → Fact Tables**

## ⚡ Quick Start (5 phút)

### 1. Cài đặt
```bash
pip install pandas schedule
```

### 2. Chạy với sample data
```bash
python3 run_pipeline.py --create-sample
```

### 3. Xem kết quả
```bash
python3 demo.py
```

## 🎯 Sử dụng với dữ liệu thực tế

### Bước 1: Chuẩn bị dữ liệu
Đặt file CSV vào thư mục `data/raw/`:
- `customers.csv` - Dữ liệu khách hàng
- `orders.csv` - Dữ liệu đơn hàng  
- `products.csv` - Dữ liệu sản phẩm
- `order_items.csv` - Chi tiết đơn hàng

### Bước 2: Cấu hình (tùy chọn)
Chỉnh sửa file trong `config/` nếu cần:
- `data_sources.json` - Cấu hình file nguồn
- `staging_config.json` - Cấu hình xử lý staging
- `dimensions_config.json` - Cấu hình dimensions
- `facts_config.json` - Cấu hình fact tables

### Bước 3: Chạy pipeline
```bash
python3 run_pipeline.py
```

## ⏰ Tự động hóa

### Chạy hàng ngày lúc 2:00 AM
```bash
python3 schedule_pipeline.py --frequency daily --time 02:00
```

### Tạo Cron Job (Linux/Mac)
```bash
python3 schedule_pipeline.py --mode cron --frequency daily --time 02:00
```

### Tạo Windows Task
```bash
python3 schedule_pipeline.py --mode windows --frequency daily --time 02:00
```

## 📊 Truy vấn dữ liệu

Sau khi pipeline chạy, bạn có thể truy vấn database `data/warehouse.db`:

### Phân tích khách hàng
```sql
SELECT 
    dc.customer_name,
    SUM(fs.gross_amount) as total_revenue,
    COUNT(*) as total_orders
FROM fact_sales fs
JOIN dim_customer dc ON fs.customer_key = dc.surrogate_key
GROUP BY dc.customer_name
ORDER BY total_revenue DESC;
```

### Phân tích sản phẩm
```sql
SELECT 
    dp.product_name,
    dp.category,
    SUM(fs.quantity) as units_sold,
    SUM(fs.gross_amount) as revenue
FROM fact_sales fs
JOIN dim_product dp ON fs.product_key = dp.surrogate_key
GROUP BY dp.product_name, dp.category
ORDER BY revenue DESC;
```

### Xu hướng theo thời gian
```sql
SELECT 
    year,
    month,
    SUM(gross_amount) as monthly_revenue,
    COUNT(*) as total_orders
FROM fact_sales
GROUP BY year, month
ORDER BY year, month;
```

## 🔧 Tùy chỉnh và mở rộng

### Thêm data source mới
1. Thêm file vào `data/raw/`
2. Cập nhật `config/data_sources.json`
3. Thêm staging config nếu cần
4. Pipeline tự động xử lý

### Thêm transformation mới
1. Thêm method vào `src/staging/staging_manager.py`
2. Thêm vào staging config
3. Transformation được áp dụng tự động

### Thêm dimension mới
1. Cập nhật `config/dimensions_config.json`
2. Pipeline tự động tạo dimension

### Thêm fact table mới
1. Cập nhật `config/facts_config.json`
2. Pipeline tự động tạo fact table

## 📁 Cấu trúc file quan trọng

```
📦 CRM/
├── 🔧 run_pipeline.py          # Script chính
├── ⏰ schedule_pipeline.py     # Scheduling
├── 🎯 demo.py                  # Demo và analytics
├── 📊 data/
│   ├── raw/                    # Dữ liệu nguồn (CSV files)
│   ├── staging.db              # Staging database
│   └── warehouse.db            # Data warehouse
├── ⚙️ config/                  # File cấu hình
└── 📋 logs/                    # Log files
```

## 🚨 Troubleshooting

### Lỗi "File not found"
- Kiểm tra đường dẫn file trong `config/data_sources.json`
- Đảm bảo file CSV tồn tại trong `data/raw/`

### Lỗi "Column not found"
- Kiểm tra tên cột trong file CSV
- Cập nhật config nếu cần

### Pipeline chạy chậm
- Giảm `batch_size` trong `config/pipeline_config.json`
- Kiểm tra dung lượng file dữ liệu

### Lỗi memory
- Tăng `memory_limit_mb` trong config
- Xử lý file lớn theo batch

## 📈 Use Cases thực tế

### 1. E-commerce Analytics
- Customer lifetime value
- Product performance
- Sales trends
- Inventory optimization

### 2. CRM Analytics  
- Customer segmentation
- Churn prediction data prep
- Marketing campaign effectiveness
- Sales funnel analysis

### 3. Business Intelligence
- Executive dashboards
- Monthly/quarterly reports
- KPI monitoring
- Trend analysis

## 💡 Tips và Best Practices

### 1. Data Quality
- Luôn kiểm tra logs sau mỗi lần chạy
- Set up data quality thresholds phù hợp
- Monitor execution reports

### 2. Performance
- Chạy pipeline vào giờ ít traffic
- Sử dụng incremental loading cho data lớn
- Regular cleanup old logs và backups

### 3. Maintenance
- Backup database định kỳ
- Monitor disk space
- Update configs khi business logic thay đổi

### 4. Security
- Protect database files
- Secure config files chứa credentials
- Use proper file permissions

## 🎉 Kết luận

Với hệ thống này, bạn có:
- ✅ **Tự động hóa hoàn toàn** từ file đến analytics
- ✅ **Scalable và flexible** - dễ mở rộng
- ✅ **Production-ready** với logging và monitoring
- ✅ **Easy maintenance** với configs JSON đơn giản

**Giờ bạn có thể tập trung vào phân tích thay vì xử lý dữ liệu! 🚀**