"""
ETL Pipeline: Sales Summary
============================
ดึงข้อมูล orders + customers จาก PostgreSQL
→ คำนวณยอดขายรวมต่อเมือง
→ เขียนผลลัพธ์ลง CSV

Concepts ที่ใช้:
- PostgresHook (เชื่อมต่อ DB)
- PythonOperator (รัน Python function)
- XCom (ส่งข้อมูลระหว่าง task)
- Task dependencies
"""

import csv
import os
from datetime import datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook


# ============================================
# โฟลเดอร์สำหรับเก็บ output
# ============================================
OUTPUT_DIR = "/opt/airflow/dags/output"


# ============================================
# EXTRACT — ดึงข้อมูลจาก Source DB
# ============================================

def extract_orders(**kwargs):
    """
    ดึงข้อมูล orders JOIN customers จาก source DB
    แล้วส่งผลลัพธ์ผ่าน XCom ให้ transform task
    """
    # PostgresHook ใช้ connection_id ที่ตั้งค่าไว้ใน Airflow
    hook = PostgresHook(postgres_conn_id="source_db")

    # รัน SQL query — get_records() return list of tuples
    sql = """
        SELECT
            c.name AS customer_name,
            c.city,
            o.order_date,
            o.status,
            o.total_amount
        FROM orders o
        JOIN customers c ON o.customer_id = c.id
    """
    records = hook.get_records(sql)

    # ดึงชื่อ columns
    columns = ["customer_name", "city", "order_date", "status", "total_amount"]

    # แปลงเป็น list of dicts (ส่งผ่าน XCom ง่ายกว่า)
    data = []
    for row in records:
        data.append(dict(zip(columns, row)))

    print(f"✅ Extracted {len(data)} records from source DB")

    # ส่งข้อมูลผ่าน XCom → transform task จะดึงไปใช้
    # ti = Task Instance object
    kwargs["ti"].xcom_push(key="raw_orders", value=data)


# ============================================
# TRANSFORM — แปลง/คำนวณข้อมูล
# ============================================

def transform_data(**kwargs):
    """
    รับข้อมูลจาก extract ผ่าน XCom
    แล้วคำนวณ:
    1. ยอดขายรวมต่อเมือง (เฉพาะ completed orders)
    2. จำนวน orders ต่อเมือง
    """
    # ดึงข้อมูลจาก XCom (จาก extract task)
    ti = kwargs["ti"]
    raw_data = ti.xcom_pull(task_ids="extract_orders", key="raw_orders")

    if not raw_data:
        raise ValueError("❌ No data received from extract task!")

    print(f"📦 Received {len(raw_data)} records for transformation")

    # คำนวณยอดขายรวมต่อเมือง (เฉพาะ completed)
    city_summary = {}
    for row in raw_data:
        city = row["city"]
        status = row["status"]
        amount = float(row["total_amount"])

        if city not in city_summary:
            city_summary[city] = {
                "city": city,
                "total_sales": 0,
                "completed_orders": 0,
                "total_orders": 0,
            }

        city_summary[city]["total_orders"] += 1

        if status == "completed":
            city_summary[city]["total_sales"] += amount
            city_summary[city]["completed_orders"] += 1

    result = list(city_summary.values())

    print("📊 Transform result:")
    for row in result:
        print(f"  {row['city']}: ฿{row['total_sales']:,.2f} ({row['completed_orders']} completed / {row['total_orders']} total)")

    # ส่งผลลัพธ์ผ่าน XCom ให้ load task
    ti.xcom_push(key="city_summary", value=result)


# ============================================
# LOAD — เขียนผลลัพธ์ลง CSV
# ============================================

def load_to_csv(**kwargs):
    """
    รับข้อมูลจาก transform ผ่าน XCom
    แล้วเขียนลง CSV file
    """
    ti = kwargs["ti"]
    data = ti.xcom_pull(task_ids="transform_data", key="city_summary")

    if not data:
        raise ValueError("❌ No data received from transform task!")

    # สร้างโฟลเดอร์ output ถ้ายังไม่มี
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    # ชื่อไฟล์ใส่ execution date เพื่อไม่ให้ทับกัน
    exec_date = kwargs["ds"]
    filename = f"{OUTPUT_DIR}/sales_summary_{exec_date}.csv"

    # เขียน CSV
    fieldnames = ["city", "total_sales", "completed_orders", "total_orders"]
    with open(filename, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(data)

    print(f"✅ Saved report to {filename}")
    print(f"📄 {len(data)} rows written")


# ============================================
# สร้าง DAG
# ============================================

with DAG(
    dag_id="etl_sales_summary",
    description="ETL: ดึง orders จาก DB → คำนวณยอดขายต่อเมือง → เขียน CSV",
    start_date=datetime(2025, 1, 1),
    schedule=None,          # trigger manual (Phase 5 จะเพิ่ม schedule)
    catchup=False,
    tags=["etl", "learning"],
) as dag:

    extract = PythonOperator(
        task_id="extract_orders",
        python_callable=extract_orders,
    )

    transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
    )

    load = PythonOperator(
        task_id="load_to_csv",
        python_callable=load_to_csv,
    )

    # ลำดับ: Extract → Transform → Load
    extract >> transform >> load
