"""
DAG แรก: Hello World
====================
สอน concept พื้นฐาน:
- สร้าง DAG object
- ใช้ PythonOperator (รัน Python function)
- ใช้ BashOperator (รัน shell command)
- กำหนดลำดับ task ด้วย >> operator
"""

from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator


# ============================================
# Python functions ที่จะถูกเรียกจาก PythonOperator
# ============================================

def say_hello():
    """Task แรก — print ข้อความง่ายๆ"""
    print("👋 สวัสดี! นี่คือ DAG แรกของเรา!")


def show_date(**kwargs):
    """Task ที่สอง — แสดงวันที่รัน + รับค่า execution_date จาก Airflow"""
    # kwargs มี context ของ Airflow เช่น execution_date, dag_run, etc.
    exec_date = kwargs["ds"]  # ds = execution date format YYYY-MM-DD
    print(f"📅 Execution date: {exec_date}")
    print(f"📅 Current time: {datetime.now()}")


def say_goodbye():
    """Task สุดท้าย — สรุปว่าจบแล้ว"""
    print("✅ DAG Hello World รันเสร็จสมบูรณ์!")


# ============================================
# สร้าง DAG
# ============================================

# with DAG(...) เป็น context manager — task ที่สร้างข้างในจะอยู่ใน DAG นี้อัตโนมัติ
with DAG(
    dag_id="hello_world",            # ชื่อ DAG (ต้อง unique) — จะแสดงใน UI
    description="DAG แรกสำหรับเรียนรู้ Airflow",
    start_date=datetime(2025, 1, 1), # วันเริ่มต้น (ไม่ใช่วันที่รันจริง แต่เป็น reference point)
    schedule=None,                   # None = trigger manual เท่านั้น (ไม่รันอัตโนมัติ)
    catchup=False,                   # False = ไม่ต้อง backfill DAG runs ย้อนหลัง
    tags=["learning"],               # tag สำหรับ filter ใน UI
) as dag:

    # ============================================
    # สร้าง Tasks
    # ============================================

    # Task 1: PythonOperator — รัน Python function
    task_hello = PythonOperator(
        task_id="say_hello",         # ชื่อ task (ต้อง unique ภายใน DAG)
        python_callable=say_hello,   # function ที่จะรัน
    )

    # Task 2: BashOperator — รัน shell command
    task_bash = BashOperator(
        task_id="print_with_bash",
        bash_command='echo "🖥️ Hello from BashOperator! Running on $(hostname)"',
    )

    # Task 3: PythonOperator ที่รับ context จาก Airflow
    task_date = PythonOperator(
        task_id="show_date",
        python_callable=show_date,   # function ที่รับ **kwargs
    )

    # Task 4: สรุปจบ
    task_goodbye = PythonOperator(
        task_id="say_goodbye",
        python_callable=say_goodbye,
    )

    # ============================================
    # กำหนดลำดับ Task (Dependencies)
    # ============================================

    # >> หมายถึง "ต้องเสร็จก่อน แล้วค่อยทำ task ถัดไป"
    # task_hello + task_bash รันพร้อมกันได้ (parallel)
    # แล้วค่อยรัน task_date → task_goodbye

    [task_hello, task_bash] >> task_date >> task_goodbye

    # ผลลัพธ์ใน Graph View:
    #
    #   say_hello ──────┐
    #                   ├──→ show_date ──→ say_goodbye
    #   print_with_bash─┘
