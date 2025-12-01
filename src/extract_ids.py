# extract_ids.py
import requests
import json

# API listing để lấy danh sách product theo category
LISTING_URL = (
    "https://tiki.vn/api/personalish/v1/blocks/listings"
    "?category={category_id}&page={page}"
)

headers = {
    "User-Agent": "Mozilla/5.0",
    "Accept": "application/json",
}


def get_all_product_ids(category_id=8322, max_pages=5):
    """
    Lấy toàn bộ product_id của 1 category trên Tiki.
    """
    all_ids = []

    for page in range(1, max_pages + 1):
        url = LISTING_URL.format(category_id=category_id, page=page)
        print(f"🔎 Đang crawl page {page} (category={category_id}) ...")

        try:
            resp = requests.get(url, headers=headers, timeout=20)
        except requests.RequestException as e:
            print(f"⚠️ Request error page {page}: {e}")
            break

        if resp.status_code != 200:
            print(f"⚠️ Lỗi request: {resp.status_code}")
            print("Body:", resp.text[:500])
            break

        try:
            data = resp.json()
        except json.JSONDecodeError:
            print("⚠️ JSON decode error, dừng.")
            break

        items = data.get("data", [])
        if not items:
            print("⛔ Không còn dữ liệu, dừng.")
            break

        for item in items:
            pid = item.get("id")
            if pid:
                all_ids.append(pid)

        print(f"➡️ Lấy được {len(items)} sản phẩm từ page {page}")

    # loại bỏ trùng, giữ thứ tự
    all_ids = list(dict.fromkeys(all_ids))
    print(f"🎉 Tổng số product_id thu được: {len(all_ids)}")
    print(all_ids)

    return all_ids
