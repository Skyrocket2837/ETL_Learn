"""
ETL Advanced: Sales Summary (TaskFlow API)
============================================
เหมือน etl_pipeline.py แต่ใช้ features เพิ่มเติม:

1. TaskFlow API (@task decorator) — เขียน DAG แบบ Pythonic
2. Schedule — รันอัตโนมัติทุกวัน
3. Error Handling — retries + callback เมื่อ fail
4. XCom อัตโนมัติ — return value = XCom (ไม่ต้อง push/pull เอง)
"""

import csv
import os
from datetime import datetime, timedelta

from airflow.decorators import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


OUTPUT_DIR = "/opt/airflow/dags/output"


# ============================================
# Callback function — ถูกเรียกเมื่อ task fail
# ============================================

def on_task_failure(context):
    """
    เมื่อ task fail Airflow จะเรียก function นี้อัตโนมัติ
    context มีข้อมูลครบ — task ไหน, error อะไร, ข้อมูลชุดไหนพัง
    ในงานจริงอาจส่ง Slack/Email notification ตรงนี้
    """
    import traceback

    ti = context["task_instance"]
    exception = context.get("exception")
    exec_date = context["ds"]

    # ข้อมูลพื้นฐาน
    print(f"🚨 ALERT: Task '{ti.task_id}' failed!")
    print(f"🚨 DAG: {ti.dag_id}")
    print(f"🚨 Execution date: {exec_date}")
    print(f"🚨 Try number: {ti.try_number}")
    print(f"🚨 Log URL: {ti.log_url}")

    # Error detail — ได้ทั้ง message + traceback
    if exception:
        print(f"🚨 Error type: {type(exception).__name__}")
        print(f"🚨 Error message: {exception}")
        print(f"🚨 Traceback:\n{traceback.format_exception(exception)}")

    # ตัวอย่าง: ส่ง Slack notification
    # slack_hook.send(text=f"Task {ti.task_id} failed: {exception}")


# ============================================
# DAG definition ด้วย @dag decorator
# ============================================

@dag(
    dag_id="etl_sales_advanced",
    description="ETL ด้วย TaskFlow API + Schedule + Error Handling",
    start_date=datetime(2025, 1, 1),

    # ===== SCHEDULE =====
    # รันอัตโนมัติทุกวัน ตี 6
    # รูปแบบ cron: "นาที ชั่วโมง วัน เดือน วันในสัปดาห์"
    schedule="0 6 * * *",
    # ตัวอย่างอื่นๆ:
    #   "0 */2 * * *"  = ทุก 2 ชั่วโมง
    #   "0 9 * * 1"    = ทุกวันจันทร์ 9 โมง
    #   "@daily"       = ทุกวัน (เที่ยงคืน)
    #   "@hourly"      = ทุกชั่วโมง
    #   "@weekly"      = ทุกสัปดาห์

    catchup=False,
    tags=["etl", "advanced", "learning"],

    # ===== DEFAULT ARGS =====
    # ใช้กับทุก task ใน DAG (ไม่ต้องตั้งทีละ task)
    default_args={
        "retries": 2,                            # retry 2 ครั้งถ้า fail
        "retry_delay": timedelta(minutes=1),      # รอ 1 นาทีก่อน retry
        "on_failure_callback": on_task_failure,    # เรียก function เมื่อ fail
    },
)
def etl_sales_advanced():

    # ============================================
    # EXTRACT — ใช้ @task decorator (TaskFlow API)
    # ============================================

    @task()
    def extract_orders():
        """
        TaskFlow API: แค่ return ค่า = ส่ง XCom อัตโนมัติ
        ไม่ต้อง xcom_push() เอง!
        """
        hook = PostgresHook(postgres_conn_id="source_db")

        sql = """
            SELECT
                c.name AS customer_name,
                c.city,
                o.order_date::text,
                o.status,
                o.total_amount::float
            FROM orders o
            JOIN customers c ON o.customer_id = c.id
        """
        records = hook.get_records(sql)
        columns = ["customer_name", "city", "order_date", "status", "total_amount"]

        data = [dict(zip(columns, row)) for row in records]
        print(f"✅ Extracted {len(data)} records")

        # return = XCom push อัตโนมัติ!
        return data

    # ============================================
    # TRANSFORM
    # ============================================

    @task()
    def transform_data(raw_data: list):
        """
        TaskFlow API: parameter = XCom pull อัตโนมัติ!
        เก็บ error ทุกแถวก่อน → วนจบแล้วค่อย raise ทีเดียว
        on_task_failure จะเห็น error ทั้งหมดใน message เดียว
        """
        if not raw_data:
            raise ValueError("❌ No data received!")

        city_summary = {}
        errors = []  # เก็บ error ทุกแถวไว้ก่อน

        for i, row in enumerate(raw_data):
            try:
                city = row["city"]
                status = row["status"]
                amount = float(row["total_amount"])

                if city not in city_summary:
                    city_summary[city] = {
                        "city": city,
                        "total_sales": 0.0,
                        "completed_orders": 0,
                        "pending_orders": 0,
                        "cancelled_orders": 0,
                        "total_orders": 0,
                    }

                city_summary[city]["total_orders"] += 1

                if status == "completed":
                    city_summary[city]["total_sales"] += amount
                    city_summary[city]["completed_orders"] += 1
                elif status == "pending":
                    city_summary[city]["pending_orders"] += 1
                elif status == "cancelled":
                    city_summary[city]["cancelled_orders"] += 1

            except Exception as e:
                # ไม่ raise ทันที — เก็บไว้ก่อน แล้ววนต่อ
                errors.append({"row_index": i, "data": row, "error": str(e)})

        # วนจบแล้ว — ถ้ามี error raise ทีเดียวพร้อมรายละเอียดทั้งหมด
        if errors:
            error_lines = [
                f"  row {e['row_index']}: {e['data']} → {e['error']}"
                for e in errors
            ]
            raise ValueError(
                f"❌ Transform failed: {len(errors)} rows with errors:\n"
                + "\n".join(error_lines)
            )

        result = list(city_summary.values())

        print("📊 Transform result:")
        for row in result:
            print(f"  {row['city']}: ฿{row['total_sales']:,.2f} "
                  f"(completed={row['completed_orders']}, "
                  f"pending={row['pending_orders']}, "
                  f"cancelled={row['cancelled_orders']})")

        return result

    # ============================================
    # LOAD
    # ============================================

    @task()
    def load_to_csv(data: list, **kwargs):
        """ยังใช้ **kwargs ได้ เพื่อรับ Airflow context เช่น ds"""
        if not data:
            raise ValueError("❌ No data to load!")

        os.makedirs(OUTPUT_DIR, exist_ok=True)

        exec_date = kwargs["ds"]
        filename = f"{OUTPUT_DIR}/sales_advanced_{exec_date}.csv"

        fieldnames = [
            "city", "total_sales",
            "completed_orders", "pending_orders", "cancelled_orders",
            "total_orders",
        ]
        with open(filename, "w", newline="", encoding="utf-8") as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames)
            writer.writeheader()
            writer.writerows(data)

        print(f"✅ Saved to {filename} ({len(data)} rows)")

    # ============================================
    # กำหนดลำดับ — TaskFlow ต่อ function เหมือนเรียก function ปกติ!
    # ============================================

    raw = extract_orders()
    transformed = transform_data(raw)
    load_to_csv(transformed)


# สร้าง DAG instance
etl_sales_advanced()
