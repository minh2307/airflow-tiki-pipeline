# crawl.py
from extract_ids import get_all_product_ids
from typing import List, Optional
import os
import json
import requests

# ========= Cấu hình crawl detail =========
product_url = "https://tiki.vn/api/v2/products/{}"
headers = {
    "User-Agent": "Mozilla/5.0",
    "Accept": "application/json",
}

# Lấy hàm lấy ID từ file extract_ids


# ========= HÀM CHUNK =========
def chunk_list(data: List[int], chunk_size: int) -> List[List[int]]:
    """
    Chia một list thành nhiều list con (chunk) với kích thước chunk_size.
    """
    if chunk_size <= 0:
        raise ValueError("chunk_size phải > 0")

    return [data[i:i + chunk_size] for i in range(0, len(data), chunk_size)]


# ========= HÀM CRAWL DETAIL =========
def crawl_single_product(product_id: int, timeout: int = 30):
    """Crawl chi tiết 1 sản phẩm."""
    url = product_url.format(product_id)

    try:
        resp = requests.get(url, headers=headers, timeout=timeout)
    except requests.RequestException as e:
        print(f"⚠️ Request error cho product {product_id}: {e}")
        return None

    if resp.status_code != 200:
        print(
            f"⚠️ Lỗi crawl product {product_id}, status = {resp.status_code}")
        return None

    try:
        return resp.json()
    except json.JSONDecodeError:
        print(f"❌ JSON decode error cho product {product_id}")
        return None


def crawl_products_batch(product_ids: List[int], timeout: int = 30) -> List[dict]:
    """Crawl 1 batch product_id."""
    results = []

    for pid in product_ids:
        data = crawl_single_product(pid, timeout)
        if data:
            results.append(data)

    print(f"🎉 Done batch {len(product_ids)} id, được {len(results)} sản phẩm")
    return results


def crawl_all_products_with_chunk(
    all_product_ids: List[int],
    chunk_size: Optional[int] = None,
    timeout: int = 30,
) -> List[dict]:
    """
    Hàm tổng:
    - Nhận list product_id
    - Chia chunk
    - Crawl toàn bộ theo từng batch
    """
    if chunk_size is None:
        chunk_size = int(os.getenv("TIKI_CHUNK_SIZE", "200"))

    chunks = chunk_list(all_product_ids, chunk_size)

    print(f"🔧 Tổng ID: {len(all_product_ids)}")
    print(f"🔧 chunk_size = {chunk_size}, tạo {len(chunks)} chunk")

    all_results = []

    for idx, batch in enumerate(chunks, start=1):
        print(f"🚀 Crawl chunk {idx}/{len(chunks)} ({len(batch)} id)")
        batch_result = crawl_products_batch(batch, timeout=timeout)
        all_results.extend(batch_result)

    print(f"✅ DONE! Tổng sản phẩm crawl được: {len(all_results)}")
    return all_results


def crawl_product_task(**context):
    product_list = [
        278071899,
        277961929,
        277961884,
        277953961,
    ]

    product_detail_list = []
    for product_id in product_list:
        url = product_url.format(product_id)
        resp = requests.get(url, headers=headers, timeout=30)

        if resp.status_code == 200:
            try:
                data = resp.json()
                product_detail_list.append(data)
                print("✅ Crawl product:", product_id,
                      "status:", resp.status_code)
            except json.JSONDecodeError:
                print("❌ JSON decode error for product:", product_id)
        else:
            print(
                "⚠️ Lỗi crawl product:", product_id,
                "status:", resp.status_code
            )

    print(product_detail_list)
    return product_detail_list


# Test nhanh khi chạy trực tiếp file này
if __name__ == "__main__":
    ids = get_all_product_ids(category_id=8322, max_pages=2)
    data = crawl_all_products_with_chunk(ids, chunk_size=50)
    print("Test done:", len(data), "products")
