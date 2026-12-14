# E-Commerce Data Warehouse & Incremental ETL Pipeline

## 1. Kiến trúc hệ thống (Architecture)
Dự án mô phỏng quy trình xử lý dữ liệu End-to-End từ hệ thống giao dịch sang kho dữ liệu phân tích:
- **Nguồn dữ liệu (OLTP):** MySQL 8.0 (Containerized via Docker).
- **Đường ống ETL:** Python (`pandas`, `SQLAlchemy`, `logging`) với cơ chế **Incremental Load (Watermark)** và xử lý làm sạch dữ liệu (Data Cleansing & Deduplication).
- **Kho dữ liệu (OLAP):** PostgreSQL 16 thiết kế theo mô hình **Star Schema** (`fact_orders`, `dim_customers`, `dim_products`, `dim_date`) tích hợp Surrogate Keys.
- **Tự động hóa (Scheduling):** Cron Job.

## 2. Cấu trúc thư mục
- `docker-compose.yml`: Khởi tạo hạ tầng MySQL 8.0 và PostgreSQL 16.
- `etl_pipeline.py`: Mã nguồn đường ống ETL tăng trưởng (Incremental Load) tích hợp ghi nhật ký.
- `requirements.txt`: Danh sách thư viện Python cần thiết.

## 3. Hướng dẫn khởi chạy
1. Khởi động hạ tầng Database: `docker compose up -d`
2. Cài đặt môi trường Python: `python3 -m venv venv && source venv/bin/activate && pip install -r requirements.txt`
3. Chạy đường ống ETL: `python3 etl_pipeline.py`
