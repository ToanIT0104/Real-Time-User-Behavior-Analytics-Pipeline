import time
import random
import requests
import psycopg2
from bs4 import BeautifulSoup


class ProductCrawler:
    def __init__(self, pg_conf, max_retries=3, delay_range=(0.1, 0.5)):
        self.pg_conf = pg_conf
        self.max_retries = max_retries
        self.delay_range = delay_range

    def fetch_product_name(self, url: str) -> str:
        for attempt in range(self.max_retries):
            try:
                time.sleep(random.uniform(*self.delay_range))
                response = requests.get(url, timeout=10)
                if response.status_code == 200:
                    soup = BeautifulSoup(response.text, "html.parser")
                    product_name_el = soup.select_one("h1.page-title > span.base")
                    return product_name_el.text.strip() if product_name_el else ""
            except Exception as e:
                if attempt == self.max_retries - 1:
                    print(f"Lỗi khi crawl {url}: {e}")
                time.sleep(1)
        return ""

    def enrich_products(self, limit=100):
        conn = psycopg2.connect(
            host=self.pg_conf["host"],
            port=self.pg_conf["port"],
            user=self.pg_conf["user"],
            password=self.pg_conf["password"],
            dbname=self.pg_conf["db"]
        )
        conn.autocommit = True
        cursor = conn.cursor()
        cursor.execute(f"""
            SELECT product_id, current_url
            FROM dim_product
            WHERE is_crawl = FALSE
            LIMIT {limit};
        """)
        rows = cursor.fetchall()

        for product_id, url in rows:
            name = self.fetch_product_name(url)
            if name:
                cursor.execute(
                    "UPDATE dim_product SET product_name = %s, is_crawl = TRUE WHERE product_id = %s",
                    (name, product_id)
                )
                print(f"Cập nhật {product_id} = {name}")
            else:
                cursor.execute(
                    "UPDATE dim_product SET is_crawl = TRUE WHERE product_id = %s",
                    (product_id,)
                )
                print(f"Không lấy được tên cho {product_id}")

        cursor.close()
        conn.close()

