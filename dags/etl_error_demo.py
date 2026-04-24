"""
ETL Error Demo
===============
DAG สำหรับทดสอบ error handling — ใส่ bad data ไว้ให้ transform พัง
trigger แล้วดู log ของ transform_data + on_task_failure callback
"""

from datetime import datetime, timedelta

from airflow.decorators import dag, task


# ============================================
# Callback — จะเห็น error ทั้งหมดตรงนี้
# ============================================

def on_task_failure(context):
    import traceback

    ti = context["task_instance"]
    exception = context.get("exception")

    print("=" * 60)
    print("🚨 FAILURE REPORT")
    print("=" * 60)
    print(f"DAG:            {ti.dag_id}")
    print(f"Task:           {ti.task_id}")
    print(f"Execution date: {context['ds']}")
    print(f"Try number:     {ti.try_number}")
    print(f"Log URL:        {ti.log_url}")
    print("-" * 60)

    if exception:
        print(f"Error type:     {type(exception).__name__}")
        print(f"Error message:\n{exception}")
        print("-" * 60)
        print("Full traceback:")
        print("".join(traceback.format_exception(exception)))

    print("=" * 60)

    # ตัวอย่าง: ส่ง Slack
    # message = f"*Task {ti.task_id} failed*\n```{exception}```"
    # slack_hook.send(text=message)


# ============================================
# DAG
# ============================================

@dag(
    dag_id="etl_error_demo",
    description="Demo: ดู error handling ทำงานยังไง",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=["demo", "learning"],
    default_args={
        "retries": 0,  # ไม่ retry — จะได้เห็น error เลย
        "on_failure_callback": on_task_failure,
    },
)
def etl_error_demo():

    @task()
    def extract_fake_data():
        """จำลองข้อมูลที่มีทั้ง row ดี + row เสีย"""
        return [
            {"customer": "สมชาย", "city": "Bangkok", "amount": 1500.0, "status": "completed"},
            {"customer": "สมหญิง", "city": "Chiang Mai", "amount": "ไม่ใช่ตัวเลข", "status": "completed"},  # ❌ amount เป็น string
            {"customer": "วิชัย", "city": "Bangkok", "amount": 2300.0, "status": "completed"},
            {"customer": "นภา", "city": None, "amount": 1200.0, "status": "completed"},  # ❌ city เป็น None
            {"customer": "ประเสริฐ", "city": "Phuket", "amount": 900.0, "status": "completed"},
            {"customer": "กมล", "amount": 800.0, "status": "pending"},  # ❌ ไม่มี key "city"
            {"customer": "อรุณ", "city": "Khon Kaen", "amount": 2100.0, "status": "completed"},
        ]

    @task()
    def transform_data(raw_data: list):
        """วนทุกแถว เก็บ error ทั้งหมด แล้ว raise ทีเดียว"""
        errors = []
        city_summary = {}

        for i, row in enumerate(raw_data):
            try:
                city = row["city"]
                if city is None:
                    raise ValueError("city is None")

                amount = float(row["amount"])
                status = row["status"]

                if city not in city_summary:
                    city_summary[city] = {"city": city, "total_sales": 0.0, "orders": 0}

                city_summary[city]["orders"] += 1
                if status == "completed":
                    city_summary[city]["total_sales"] += amount

            except Exception as e:
                errors.append({"row_index": i, "data": row, "error": str(e)})

        # ถ้ามี error → raise ทีเดียวพร้อมรายละเอียดทั้งหมด
        if errors:
            error_lines = [
                f"  row {e['row_index']}: {e['data']}\n    → {e['error']}"
                for e in errors
            ]
            raise ValueError(
                f"Transform failed: {len(errors)}/{len(raw_data)} rows with errors:\n"
                + "\n".join(error_lines)
            )

        return list(city_summary.values())

    @task()
    def load(data: list):
        for row in data:
            print(f"  {row['city']}: ฿{row['total_sales']:,.2f}")

    raw = extract_fake_data()
    transformed = transform_data(raw)
    load(transformed)


etl_error_demo()
