import psycopg2
import hashlib
from datetime import datetime
import json
import logging

log = logging.getLogger("PostgresManager")


class PostgresManager:
    def __init__(self, config):
        self.config = config

    def get_connection(self):
        return psycopg2.connect(
            host=self.config["host"],
            port=self.config["port"],
            user=self.config["user"],
            password=self.config["password"],
            dbname=self.config["db"]
        )

    # 
    def bulk_insert(self, rows, insert_sql, build_row_fn, batch_size=500):
        if not rows:
            return

        conn = self.get_connection()
        cursor = conn.cursor()
        batch = []

        try:
            for row in rows:
                record = build_row_fn(row)
                if record is None:
                    continue
                batch.append(record)

                if len(batch) >= batch_size:
                    cursor.executemany(insert_sql, batch)
                    conn.commit()
                    batch = []

            if batch:
                cursor.executemany(insert_sql, batch)
                conn.commit()

        except Exception as e:
            log.error(f"Error during bulk_insert: {e}", exc_info=True)
            conn.rollback()
        finally:
            cursor.close()
            conn.close()

    # HASH UTILS
    @staticmethod
    def hash_device_id(device_id: str) -> str:
        return hashlib.md5(device_id.encode("utf-8")).hexdigest()

    @staticmethod
    def hash_user_agent(ua: str) -> str:
        return hashlib.md5(ua.encode("utf-8")).hexdigest()

    # PRODUCT_VIEW
    def insert_product_view(self, rows):
        insert_sql = """
            INSERT INTO product_view (
                id, collection, current_url, device_id,
                email, ip, local_time, option, product_id,
                referrer_url, store_id, time_stamp, user_agent
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (id) DO NOTHING
        """

        def build_row(row):
            if not row.product_id or row.collection != "view_product_detail":
                return None
            return (
                row.id, row.collection, row.current_url,
                row.device_id, row.email, row.ip, row.local_time,
                row.option, row.product_id, row.referrer_url,
                row.store_id, row.time_stamp, row.user_agent
            )

        self.bulk_insert(rows, insert_sql, build_row)

    # DIM_CUSTOMER
    def insert_customer(self, rows):
        insert_sql = """
            INSERT INTO dim_customer (customer_id, email_address, device_id)
            VALUES (%s, %s, %s)
            ON CONFLICT (customer_id) DO NOTHING
        """

        def build_row(row):
            if not row.device_id:
                return None
            customer_id = self.hash_device_id(row.device_id)
            return (customer_id, row.email, row.device_id)

        self.bulk_insert(rows, insert_sql, build_row)

    # PRODUCT_OPTION
    def insert_option(self, option_list):
        if not option_list:
            return

        insert_sql = """
            INSERT INTO product_option (option_id, value_id, value_label, option_label)
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (option_id) DO NOTHING
        """

        def build_row(opt):
            try:
                option_id = int(opt.get("option_id")) if opt.get("option_id") else None
                value_id = int(opt.get("value_id")) if opt.get("value_id") else None
                if option_id is None:
                    return None
                return (
                    option_id,
                    value_id,
                    opt.get("value_label"),
                    opt.get("option_label")
                )
            except Exception:
                return None

        self.bulk_insert(option_list, insert_sql, build_row)

    # DIM_PRODUCT
    def insert_product(self, rows):
        insert_sql = """
            INSERT INTO dim_product (
                product_id, current_url, option_id_list, referrer_url
            )
            VALUES (%s, %s, %s, %s)
            ON CONFLICT (product_id) DO NOTHING
        """

        def build_row(row):
            if not row.product_id:
                return None

            option_id_list = None
            if row.option:
                try:
                    option_list = json.loads(row.option)
                    if option_list:
                        option_id_list = [
                            int(opt.get("option_id"))
                            for opt in option_list if opt.get("option_id")
                        ]
                        self.insert_option(option_list)
                except Exception:
                    option_id_list = None

            return (row.product_id, row.current_url, option_id_list, row.referrer_url)

        self.bulk_insert(rows, insert_sql, build_row)

    # DIM_USER_AGENT 
    def insert_user_agent(self, rows):
        insert_sql = """
            INSERT INTO dim_user_agent (
                user_agent_id, user_agent_raw,
                browser_family, browser_version,
                os_family, os_version,
                device_family, device_brand, device_model,
                is_mobile, is_tablet, is_touch_capable, is_pc, is_bot
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (user_agent_id) DO NOTHING
        """

        def build_row(row):
            if not row.user_agent:
                return None
            ua_id = self.hash_user_agent(row.user_agent)
            return (
                ua_id, row.user_agent,
                row.browser_family, row.browser_version,
                row.os_family, row.os_version,
                row.device_family, row.device_brand, row.device_model,
                row.is_mobile, row.is_tablet,
                row.is_touch_capable, row.is_pc, row.is_bot
            )

        self.bulk_insert(rows, insert_sql, build_row)

    # FACT_VIEW_PRODUCT_DETAIL
    def insert_view_product_detail(self, rows):
        insert_sql = """
            INSERT INTO fact_view_product_detail (
                view_product_detail_id,
                customer_id, ip_address, store_id,
                collection, product_id, user_agent_id, ingest_time
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (view_product_detail_id) DO NOTHING
        """

        def build_row(row):
            if not row.product_id or row.collection != "view_product_detail":
                return None
            customer_id = self.hash_device_id(row.device_id) if row.device_id else None
            user_agent_id = self.hash_user_agent(row.user_agent) if row.user_agent else None
            ingest_time = datetime.now()
            return (
                row.id, customer_id, row.ip, row.store_id,
                row.collection, row.product_id, user_agent_id, ingest_time
            )

        self.bulk_insert(rows, insert_sql, build_row)
