import logging
import pandas as pd
from sqlalchemy import create_engine, text

# Cấu hình hệ thống ghi nhật ký (vừa in ra màn hình, vừa lưu vào file etl_pipeline.log)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    handlers=[
        logging.FileHandler("etl_pipeline.log", encoding="utf-8"),
        logging.StreamHandler()
    ]
)

def run_etl():
    try:
        mysql_engine = create_engine("mysql+pymysql://root:rootpassword@localhost:3306/ecommerce_oltp")
        pg_engine = create_engine("postgresql+psycopg2://dwh_admin:dwhpassword@localhost:5432/ecommerce_dwh")

        logging.info("🚀 Bắt đầu chạy Incremental ETL Pipeline...")

        # 1. Lấy mốc Watermark
        with pg_engine.connect() as conn:
            result = conn.execute(text("SELECT COALESCE(MAX(updated_at), '1970-01-01 00:00:00') FROM fact_orders;"))
            last_watermark = result.scalar()
        logging.info(f"⏱️ Mốc Watermark hiện tại: {last_watermark}")

        # 2. Extract
        query_orders = text("SELECT * FROM orders WHERE updated_at > :watermark")
        df_orders = pd.read_sql(query_orders, mysql_engine, params={"watermark": last_watermark})

        if df_orders.empty:
            logging.info("💤 Không có đơn hàng mới. Kết thúc chu kỳ chạy.")
            return

        logging.info(f"📥 Trích xuất được {len(df_orders)} đơn hàng mới từ MySQL.")
        df_customers = pd.read_sql("SELECT * FROM customers", mysql_engine)
        df_products = pd.read_sql("SELECT * FROM products", mysql_engine)

        # 3. Transform
        df_customers['full_name'] = df_customers['full_name'].str.strip().str.title()
        city_map = {'ha noi': 'Hà Nội', 'hà nội': 'Hà Nội', 'hn': 'Hà Nội', 'tp.hcm': 'TP.HCM', 'ho chi minh': 'TP.HCM'}
        df_customers['city'] = df_customers['city'].str.strip().str.lower().map(city_map).fillna('Khác')
        df_customers['email'] = df_customers['email'].apply(lambda x: x.strip() if pd.notna(x) and '@' in str(x) else None)
        df_customers = df_customers.drop_duplicates(subset=['full_name', 'email'], keep='first')

        category_map = {'dien thoai': 'Điện thoại', 'laptop': 'Laptop', 'phụ kiện': 'Phụ kiện', 'phu kien': 'Phụ kiện'}
        df_products['category'] = df_products['category'].str.strip().str.lower().map(category_map).fillna('Khác')
        df_products = df_products[df_products['unit_price'].notna() & (df_products['unit_price'] > 0)].copy()

        status_map = {'completed': 'COMPLETED', 'hoàn thành': 'COMPLETED', 'cancelled': 'CANCELLED'}
        df_orders['order_status'] = df_orders['order_status'].str.strip().str.lower().map(status_map).fillna('OTHER')
        df_orders = df_orders[
            (df_orders['order_status'] == 'COMPLETED') &
            (df_orders['quantity'] > 0) &
            (df_orders['product_id'].isin(df_products['product_id']))
        ].copy()
        df_orders = df_orders.drop_duplicates(subset=['customer_id', 'product_id', 'quantity', 'order_date'], keep='first')

        # 4. Load Dimensions
        with pg_engine.begin() as conn:
            for _, row in df_customers.iterrows():
                conn.execute(text("""
                    INSERT INTO dim_customers (customer_id, full_name, email, city)
                    VALUES (:cid, :name, :email, :city)
                    ON CONFLICT (customer_id) DO UPDATE SET full_name = EXCLUDED.full_name, city = EXCLUDED.city;
                """), {"cid": row['customer_id'], "name": row['full_name'], "email": row['email'], "city": row['city']})

            for _, row in df_products.iterrows():
                conn.execute(text("""
                    INSERT INTO dim_products (product_id, product_name, category, unit_price)
                    VALUES (:pid, :pname, :cat, :price)
                    ON CONFLICT (product_id) DO UPDATE SET unit_price = EXCLUDED.unit_price;
                """), {"pid": row['product_id'], "pname": row['product_name'], "cat": row['category'], "price": row['unit_price']})

            df_orders['order_date'] = pd.to_datetime(df_orders['order_date'])
            for d in df_orders['order_date'].dt.date.unique():
                ts = pd.Timestamp(d)
                conn.execute(text("""
                    INSERT INTO dim_date (date_key, full_date, year, quarter, month, day, day_of_week, is_weekend)
                    VALUES (:dkey, :fdate, :y, :q, :m, :d, :dow, :wknd)
                    ON CONFLICT (date_key) DO NOTHING;
                """), {
                    "dkey": int(ts.strftime('%Y%m%d')), "fdate": d, "y": ts.year, "q": ts.quarter,
                    "m": ts.month, "d": ts.day, "dow": ts.day_name(), "wknd": bool(ts.dayofweek >= 5)
                })

        # 5. Load Fact
        dim_cust_dwh = pd.read_sql("SELECT customer_key, customer_id FROM dim_customers", pg_engine)
        dim_prod_dwh = pd.read_sql("SELECT product_key, product_id, unit_price FROM dim_products", pg_engine)

        df_fact = df_orders.merge(dim_cust_dwh, on='customer_id', how='inner') \
                           .merge(dim_prod_dwh, on='product_id', how='inner')

        if not df_fact.empty:
            df_fact['date_key'] = df_fact['order_date'].dt.strftime('%Y%m%d').astype(int)
            df_fact['total_revenue'] = df_fact['quantity'] * df_fact['unit_price']
            fact_cols = ['order_id', 'customer_key', 'product_key', 'date_key', 'quantity', 'unit_price', 'total_revenue', 'order_status', 'updated_at']
            df_fact[fact_cols].to_sql('fact_orders', pg_engine, if_exists='append', index=False)

        logging.info(f"✅ Hoàn tất! Đã nạp tăng trưởng {len(df_fact)} đơn hàng vào PostgreSQL DWH.")

    except Exception as e:
        logging.error(f"❌ Lỗi nghiêm trọng trong quá trình chạy ETL: {e}", exc_info=True)

if __name__ == "__main__":
    run_etl()
