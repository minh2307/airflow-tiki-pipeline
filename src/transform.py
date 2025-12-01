# src/transform.py
import pandas as pd

flatten_field = [
    "badges", "inventory", "categories", "rating_summary",
    "brand", "seller_specifications", "current_seller", "other_sellers",
    "configurable_options", "configurable_products", "specifications",
    "product_links", "services_and_promotions", "promotions",
    "stock_item", "installment_info",
]


def transform_product_task(**context):
    ti = context["ti"]
    raw_products = ti.xcom_pull(task_ids="crawl_product")  # lấy từ task crawl

    print("🔍 Raw products từ XCom:", type(raw_products))
    if not raw_products:
        print("⚠️ Không có product nào để transform (raw_products rỗng hoặc None)")
        return None

    # Flatten JSON
    df = pd.json_normalize(raw_products)

    print("📌 DF columns full:", df.columns.tolist())
    if not df.empty:
        print("📌 Sample 1 row:", df.head(1).to_dict(orient="records"))

    # Nếu muốn, có thể drop bớt cột sâu hoặc chỉ giữ cột cần thiết
    # ví dụ chỉ giữ vài cột cơ bản:
    base_cols = [
        "id", "name", "price", "discount_rate",
        "rating_average", "review_count", "sku"
    ]
    existing_cols = [c for c in base_cols if c in df.columns]

    if not existing_cols:
        missing = [c for c in base_cols if c not in df.columns]
        print("❌ Không tìm thấy bất kỳ cột nào trong base_cols. DataFrame vẫn có thể có data nhưng khác tên cột.")
        print("📌 Gợi ý: kiểm tra lại tên cột thật trong df.columns")
        print(f"Missing base columns: {missing}")
        # Fallback: push the full flattened DataFrame so downstream task can still load.
        try:
            json_full = df.to_json(orient="records", force_ascii=False)
            ti.xcom_push(key="transformed_df", value=json_full)
            # also push column list to aid debugging in Airflow logs/UI
            ti.xcom_push(key="transformed_df_columns",
                         value=df.columns.tolist())
            print(
                "ℹ️ Đã push full flattened DataFrame vào XCom dưới key 'transformed_df'.")
            print("ℹ️ Columns pushed to 'transformed_df_columns' for debugging.")
        except Exception as e:
            print("❌ Lỗi khi push fallback DataFrame vào XCom:", e)
        # Return after pushing fallback
        return None

    # Use the existing subset of base columns
    df_base = df[existing_cols].copy()

    if df_base.empty:
        print("⚠️ DataFrame sau khi chọn cột rỗng (không có product). Không push XCom.")
        return None

    # Đẩy DataFrame sang XCom (convert sang JSON string)
    json_value = df_base.to_json(orient="records", force_ascii=False)
    ti.xcom_push(key="transformed_df", value=json_value)

    print(f"✅ Transform xong {len(df_base)} products")
    print("📌 Columns after transform:", df_base.columns.tolist())
    return None  # Airflow sẽ log 'Returned value was: None' nhưng vẫn success bình thường
