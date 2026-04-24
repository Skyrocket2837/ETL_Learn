# Plan: สอน Apache Airflow ETL Pipeline (POC)

## Context
User เริ่มต้นจากศูนย์ — ไม่มีความรู้ Airflow มาก่อน, Python ระดับเริ่มต้น, Docker ใช้เป็น, ต้องการทำ ETL จาก SQL Database. โปรเจคว่างเปล่า ต้อง setup ทุกอย่างตั้งแต่ต้น.

---

## Phase 1: สอน Concept พื้นฐาน (ทฤษฎี)
อธิบาย concept หลักของ Airflow ให้เข้าใจก่อนเขียน code:

1. **ETL คืออะไร** — Extract, Transform, Load คือกระบวนการดึงข้อมูล → แปลงข้อมูล → โหลดเข้าที่เก็บปลายทาง
2. **Apache Airflow คืออะไร** — เป็น workflow orchestrator ที่จัดการ schedule และ monitor data pipelines
3. **Core Concepts ที่ต้องรู้:**
   - **DAG** (Directed Acyclic Graph) — กราฟของ tasks ที่มีลำดับการทำงาน ไม่วนลูป
   - **Task** — หน่วยงานย่อยใน DAG (แต่ละขั้นตอน)
   - **Operator** — template สำเร็จรูปสำหรับสร้าง task (PythonOperator, BashOperator, PostgresOperator ฯลฯ)
   - **Scheduler** — ตัวจัดเวลาว่า DAG ไหนต้องรันเมื่อไหร่
   - **Executor** — ตัวรัน task จริง (LocalExecutor, CeleryExecutor)
   - **Connection** — ตั้งค่าเชื่อมต่อ database/API ผ่าน Airflow UI
   - **XCom** — ส่งข้อมูลระหว่าง task
   - **Hook** — ตัวเชื่อมต่อกับ external systems (PostgresHook, MySqlHook)

## Phase 2: Setup Airflow ด้วย Docker Compose
สร้าง environment สำหรับรัน Airflow:

1. **สร้าง `docker-compose.yaml`** — ใช้ official Airflow Docker Compose
   - Services: webserver, scheduler, postgres (metadata db), init
   - Mount `./dags` folder เข้าไปใน container
2. **สร้างโครงสร้าง project:**
   ```
   ETL_Learn/
   ├── dags/              # DAG files
   ├── plugins/           # Custom plugins (ถ้ามี)
   ├── logs/              # Airflow logs
   ├── docker-compose.yaml
   ├── .env               # Environment variables
   └── README.md
   ```
3. **รัน Airflow** — `docker-compose up -d` แล้วเข้า Web UI ที่ `localhost:8080`
4. **ทดสอบ** — เข้า UI ได้ เห็น example DAGs

## Phase 3: เขียน DAG แรก (Hello World)
เริ่มจาก DAG ง่ายๆ เพื่อเข้าใจ structure:

1. **สร้างไฟล์ `dags/hello_world.py`**
   - สร้าง DAG object + กำหนด schedule
   - ใช้ `PythonOperator` print "Hello World"
   - ใช้ `BashOperator` รัน shell command
   - กำหนด task dependencies (`>>` operator)
2. **ทดสอบ** — เปิด Airflow UI, trigger DAG, ดู logs

## Phase 4: ETL Pipeline จริง (SQL → Transform → Load)
สร้าง pipeline ที่ดึงข้อมูลจาก database:

1. **Setup source database** — เพิ่ม PostgreSQL container เป็น source DB + seed sample data
2. **สร้าง `dags/etl_pipeline.py`:**
   - **Extract task** — ใช้ PostgresHook ดึงข้อมูลจาก source DB
   - **Transform task** — ใช้ PythonOperator แปลงข้อมูล (clean, aggregate)
   - **Load task** — เขียนผลลัพธ์ลง target (CSV file หรืออีก DB)
3. **ตั้งค่า Connection** — สอนตั้งค่า connection ผ่าน Airflow UI
4. **ทดสอบ** — trigger DAG, ตรวจสอบ output ถูกต้อง

## Phase 5: เพิ่ม Features สำคัญ
เรียนรู้ features ที่ใช้จริงใน production:

1. **Schedule** — ตั้ง cron schedule ให้รันอัตโนมัติ
2. **Error Handling** — retries, on_failure_callback
3. **XCom** — ส่งข้อมูลระหว่าง tasks
4. **TaskFlow API** — เขียน DAG แบบ Pythonic ด้วย `@task` decorator (Airflow 2.x+)

---

## Verification
- Airflow UI เข้าได้ที่ `localhost:8080`
- Hello World DAG รันผ่าน + ดู logs ได้
- ETL Pipeline DAG ดึงข้อมูลจาก source DB → transform → load สำเร็จ
- ดู task logs, task dependencies graph ใน UI ได้

## Critical Files
- `docker-compose.yaml` — Airflow infrastructure
- `.env` — environment variables (AIRFLOW_UID, etc.)
- `dags/hello_world.py` — DAG แรกสำหรับเรียนรู้
- `dags/etl_pipeline.py` — ETL pipeline จริง
- `scripts/init_source_db.sql` — seed data สำหรับ source database
