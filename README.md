# ETL Learn — Apache Airflow POC

โปรเจค POC สำหรับเรียนรู้ Apache Airflow ETL Pipeline

---

## สารบัญ

1. [ETL คืออะไร?](#etl-คืออะไร)
2. [Apache Airflow คืออะไร?](#apache-airflow-คืออะไร)
3. [Core Concepts](#core-concepts)
4. [Airflow Architecture](#airflow-architecture)
5. [โครงสร้างโปรเจค](#โครงสร้างโปรเจค)
6. [วิธี Setup & รัน Airflow](#วิธี-setup--รัน-airflow)
7. [วิธีตั้งค่า Connection (เชื่อมต่อ Database)](#วิธีตั้งค่า-connection-เชื่อมต่อ-database)
8. [วิธี Trigger DAG (รัน Pipeline)](#วิธี-trigger-dag-รัน-pipeline)
9. [วิธีดู Log และ Debug](#วิธีดู-log-และ-debug)
10. [DAGs ในโปรเจคนี้](#dags-ในโปรเจคนี้)
11. [คำสั่งที่ใช้บ่อย](#คำสั่งที่ใช้บ่อย)

---

## ETL คืออะไร?

ETL = 3 ขั้นตอนหลักของ data pipeline:

```
[Source DB] --Extract--> [Raw Data] --Transform--> [Clean Data] --Load--> [Target]
```

| ขั้นตอน | ทำอะไร | ตัวอย่าง |
|---------|--------|----------|
| **Extract** | ดึงข้อมูลจากแหล่งต้นทาง | query จาก PostgreSQL, อ่าน CSV, เรียก API |
| **Transform** | แปลง/ทำความสะอาดข้อมูล | ลบ duplicate, คำนวณ aggregate, แปลง format |
| **Load** | โหลดเข้าที่เก็บปลายทาง | เขียนลง Data Warehouse, สร้าง CSV report |

**ทำไมต้อง ETL?** — ข้อมูลจากหลายแหล่งมักอยู่คนละ format, คนละ structure. ETL รวมข้อมูลให้พร้อมใช้งาน (reporting, analytics, ML).

---

## Apache Airflow คืออะไร?

Airflow = **workflow orchestrator** — ไม่ได้ทำ ETL เอง แต่เป็น **ตัวจัดการ** ว่า task ไหนต้องรันเมื่อไหร่ ลำดับไหน ถ้าพังทำยังไง

เปรียบเหมือน **ผู้จัดการโรงงาน** — ไม่ได้ทำงานเอง แต่สั่งว่า "คนงาน A ทำก่อน → เสร็จแล้ว B ทำต่อ → ถ้า B พัง ลองใหม่ 3 รอบ"

**Airflow ทำอะไรได้:**
- ตั้งเวลารัน pipeline อัตโนมัติ (ทุกวัน, ทุกชั่วโมง)
- กำหนดลำดับ task (A ต้องเสร็จก่อน B)
- retry อัตโนมัติถ้า task fail
- มี Web UI สำหรับ monitor + debug
- เก็บ log ทุก task run

---

## Core Concepts

### DAG (Directed Acyclic Graph)
"กราฟมีทิศทาง ไม่วนลูป" — พูดง่ายๆ คือ **แผนงาน** ที่บอกว่า task ไหนต่อจาก task ไหน

```
   extract_users ──→ transform_users ──→ load_users
                                              ↓
   extract_orders ──→ transform_orders ──→ load_all
```

- ลูกศรมีทิศทาง (directed) — extract ต้องมาก่อน transform
- ไม่วนลูป (acyclic) — ห้าม A → B → A
- ใน code: DAG = ไฟล์ Python 1 ไฟล์ใน folder `dags/`

### Task
หน่วยงานย่อยที่เล็กที่สุดใน DAG — แต่ละกล่องในแผนผัง คือ 1 task

### Operator
**Template สำเร็จรูป** สำหรับสร้าง task — ไม่ต้องเขียนเองจากศูนย์:

| Operator | ใช้ทำอะไร |
|----------|----------|
| `PythonOperator` | รัน Python function |
| `BashOperator` | รัน shell command |
| `PostgresOperator` | รัน SQL query บน PostgreSQL |
| `EmailOperator` | ส่ง email |

### Scheduler
ตัวคอยตรวจว่า DAG ไหนถึงเวลารัน แล้วสั่ง execute — ทำงาน background ตลอดเวลา

### Connection
ตั้งค่าเชื่อมต่อ external system (DB, API) ผ่าน Airflow UI — เก็บ host, port, user, password ไว้ที่เดียว ใช้ซ้ำได้ทุก DAG

### Hook
ตัวเชื่อมต่อจริงใน code — เช่น `PostgresHook` ใช้ดึงข้อมูลจาก PostgreSQL, จัดการ connection/cursor ให้หมด

### XCom (Cross-Communication)
ส่งข้อมูลระหว่าง task — เช่น extract task ส่ง result ไปให้ transform task

---

## Airflow Architecture

```
┌─────────────────────────────────────────┐
│              Airflow Web UI             │  ← monitor + trigger DAGs
│              (port 8080)                │
├─────────────────────────────────────────┤
│              Scheduler                  │  ← ตรวจเวลา + สั่งรัน
├─────────────────────────────────────────┤
│              Executor                   │  ← รัน task จริง
├─────────────────────────────────────────┤
│         Metadata Database               │  ← เก็บสถานะ DAG/task runs
│         (PostgreSQL)                    │
├─────────────────────────────────────────┤
│         dags/ folder                    │  ← ไฟล์ Python ที่เขียน DAGs
└─────────────────────────────────────────┘
```

**สรุปง่ายๆ:** เขียนไฟล์ Python ใส่ `dags/` → Scheduler อ่าน → ถึงเวลา Executor รัน → ดูผลผ่าน Web UI

---

## โครงสร้างโปรเจค

```
ETL_Learn/
├── dags/                      ← ไฟล์ DAG ทั้งหมด
│   ├── hello_world.py         ← DAG แรก: เรียนรู้ Operator + Dependencies
│   ├── etl_pipeline.py        ← ETL จริง: SQL → Transform → CSV
│   ├── etl_advanced.py        ← ETL + TaskFlow API + Schedule + Error Handling
│   ├── etl_error_demo.py      ← Demo: error handling ทำงานยังไง
│   └── output/                ← ผลลัพธ์ CSV ที่ load task สร้าง
├── plugins/                   ← custom Airflow plugins (ถ้ามี)
├── logs/                      ← Airflow เขียน log ที่นี่ (auto-generated)
├── scripts/
│   └── init_source_db.sql     ← สร้างตาราง + sample data สำหรับ source DB
├── docs/plans/                ← แผนการเรียนรู้
├── docker-compose.yaml        ← infrastructure ทั้งหมด
├── .env                       ← environment variables
└── .gitignore
```

---

## วิธี Setup & รัน Airflow

### ขั้นตอนที่ 1: ติดตั้ง Docker

ต้องมี Docker Desktop ก่อน — ดาวน์โหลดได้จาก https://www.docker.com/products/docker-desktop/

เปิด Docker Desktop ให้พร้อมใช้งาน (icon ในถาดระบบต้องเป็นสีเขียว)

### ขั้นตอนที่ 2: Clone โปรเจค

```bash
git clone https://github.com/Skyrocket2837/ETL_Learn.git
cd ETL_Learn
```

### ขั้นตอนที่ 3: สร้างไฟล์ .env

สร้างไฟล์ `.env` ที่ root ของโปรเจค:

```bash
# Airflow Core
AIRFLOW_UID=50000
AIRFLOW_GID=0

# Airflow Image
AIRFLOW_IMAGE_NAME=apache/airflow:2.10.5

# ปิด example DAGs
AIRFLOW__CORE__LOAD_EXAMPLES=false

# ใช้ LocalExecutor (เหมาะกับ dev/POC)
AIRFLOW__CORE__EXECUTOR=LocalExecutor
```

### ขั้นตอนที่ 4: รัน Docker Compose

```bash
# รัน Airflow (ครั้งแรกจะโหลด image — ใช้เวลาสักครู่)
docker-compose up -d
```

รอสักครู่ให้ทุก service พร้อม — ตรวจสอบด้วย:

```bash
docker-compose ps
```

ต้องเห็น service ทั้งหมดเป็น `running` หรือ `healthy`:

```
NAME                    STATUS
etl_learn-postgres-1    running (healthy)
etl_learn-webserver-1   running (healthy)
etl_learn-scheduler-1   running (healthy)
etl_learn-source-db-1   running (healthy)
etl_learn-airflow-init  exited (0)       ← อันนี้ exit ถูกต้อง (รันครั้งเดียว)
```

### ขั้นตอนที่ 5: เข้า Airflow Web UI

1. เปิด browser
2. ไปที่ **http://localhost:8080**
3. Login ด้วย:
   - **Username:** `admin`
   - **Password:** `admin`
4. จะเห็นหน้า DAGs — รายการ DAG ทั้งหมดที่เขียนไว้

### Docker Compose Services

| Service | ทำอะไร | Port |
|---------|--------|------|
| **postgres** | Airflow metadata DB — เก็บสถานะ DAG runs | internal only |
| **airflow-init** | รันครั้งเดียว — สร้าง DB + user admin | - |
| **webserver** | Web UI สำหรับ monitor/trigger DAGs | **8080** |
| **scheduler** | ตรวจเวลา + สั่งรัน tasks | internal only |
| **source-db** | PostgreSQL ต้นทาง สำหรับ ETL | **5433** |

---

## วิธีตั้งค่า Connection (เชื่อมต่อ Database)

DAG `etl_pipeline` และ `etl_advanced` ต้องเชื่อมต่อกับ source database ก่อนถึงจะรันได้

### ขั้นตอนที่ 1: เปิดหน้า Connections

1. เข้า Airflow UI (http://localhost:8080)
2. คลิกเมนู **Admin** (ด้านบน)
3. คลิก **Connections**

### ขั้นตอนที่ 2: เพิ่ม Connection ใหม่

1. คลิกปุ่ม **+** (Add a new record) ด้านซ้ายบน

2. กรอกข้อมูลตามนี้:

   | Field | ค่าที่ต้องกรอก |
   |-------|--------------|
   | **Connection Id** | `source_db` |
   | **Connection Type** | `Postgres` |
   | **Host** | `source-db` |
   | **Schema** | `source_db` |
   | **Login** | `etl_user` |
   | **Password** | `etl_password` |
   | **Port** | `5432` |

   > **หมายเหตุ:**
   > - **Connection Id** = ชื่อที่ใช้อ้างอิงใน code (`postgres_conn_id="source_db"`)
   > - **Host** = ชื่อ service ใน docker-compose (`source-db`) ไม่ใช่ `localhost`
   > - **Port** = `5432` (port ภายใน Docker network, ไม่ใช่ `5433` ที่ map ออกมา)

3. คลิก **Save**

### ขั้นตอนที่ 3: ทดสอบ Connection

1. กลับไปหน้า Connections
2. คลิก **Edit** ที่ connection `source_db` ที่เพิ่งสร้าง
3. คลิกปุ่ม **Test** (ด้านล่าง)
4. ถ้าสำเร็จจะเห็น "Connection successfully tested"

### ข้อมูลใน Source Database

source-db มี sample data พร้อมใช้ (สร้างอัตโนมัติจาก `scripts/init_source_db.sql`):

**ตาราง `customers`** (8 rows):

| id | name | city |
|----|------|------|
| 1 | สมชาย ใจดี | Bangkok |
| 2 | สมหญิง รักเรียน | Chiang Mai |
| 3 | วิชัย เก่งมาก | Bangkok |
| ... | ... | ... |

**ตาราง `orders`** (10 rows):

| id | customer_id | order_date | status | total_amount |
|----|-------------|------------|--------|-------------|
| 1 | 1 | 2025-01-15 | completed | 1500.00 |
| 2 | 1 | 2025-02-20 | completed | 2300.50 |
| ... | ... | ... | ... | ... |

**ตาราง `order_items`** (14 rows):

| id | order_id | product_name | quantity | unit_price |
|----|----------|-------------|----------|-----------|
| 1 | 1 | Keyboard | 1 | 800.00 |
| 2 | 1 | Mouse | 1 | 700.00 |
| ... | ... | ... | ... | ... |

### เข้าดู Source Database โดยตรง (Optional)

ถ้าอยากเข้าไปดูข้อมูลใน source-db ด้วยตัวเอง:

```bash
# เข้า psql ใน container
docker-compose exec source-db psql -U etl_user -d source_db

# ลอง query ดูข้อมูล
SELECT * FROM customers;
SELECT * FROM orders;
SELECT * FROM order_items;

# ออกจาก psql
\q
```

หรือเชื่อมต่อด้วย DBeaver / pgAdmin ที่:
- **Host:** `localhost`
- **Port:** `5433` (port ที่ map ออกมาจาก Docker)
- **Database:** `source_db`
- **User:** `etl_user`
- **Password:** `etl_password`

---

## วิธี Trigger DAG (รัน Pipeline)

### วิธีที่ 1: ผ่าน Web UI (แนะนำ)

1. เข้า http://localhost:8080
2. จะเห็นรายการ DAGs ทั้งหมด
3. **เปิด DAG** — คลิก toggle ด้านซ้ายของชื่อ DAG (เปลี่ยนจาก paused → active)
4. **Trigger** — คลิกปุ่ม ▶️ (Play) ด้านขวาของ DAG
5. DAG จะเริ่มรัน — ดูสถานะได้ที่หน้า DAG detail

### วิธีที่ 2: ผ่าน CLI

```bash
# trigger DAG
docker-compose exec webserver airflow dags trigger hello_world

# ดูสถานะ DAG runs
docker-compose exec webserver airflow dags list-runs -d hello_world
```

### ลำดับที่แนะนำ

1. **`hello_world`** — ลองรันก่อน ไม่ต้องตั้ง connection
2. **`etl_error_demo`** — ดู error handling ทำงาน ไม่ต้องตั้ง connection
3. **`etl_sales_summary`** — ETL จริง (ต้องตั้ง connection `source_db` ก่อน)
4. **`etl_sales_advanced`** — ETL + TaskFlow API (ต้องตั้ง connection `source_db` ก่อน)

---

## วิธีดู Log และ Debug

### ดู Log ของแต่ละ Task

1. คลิกชื่อ DAG เพื่อเข้าหน้า DAG detail
2. คลิกแท็บ **Graph** — จะเห็นแผนผัง task ทั้งหมด
3. คลิกที่ **task** ที่ต้องการดู (เช่น `extract_orders`)
4. จะมี popup ขึ้น → คลิก **Log**
5. จะเห็น output ทั้งหมดที่ task print ออกมา + error ถ้ามี

### สีของ Task Status

| สี | สถานะ | ความหมาย |
|----|-------|---------|
| 🟢 เขียวเข้ม | success | รันสำเร็จ |
| 🔴 แดง | failed | รันแล้วพัง |
| 🟡 เหลือง | upstream_failed | ไม่ได้รัน เพราะ task ก่อนหน้าพัง |
| 🟢 เขียวอ่อน | running | กำลังรันอยู่ |
| ⬜ เทา | queued | รอคิวรัน |

### ดู Log ผ่าน Terminal

```bash
# ดู log ของ scheduler
docker-compose logs scheduler --tail 50

# ดู log ของ webserver
docker-compose logs webserver --tail 50

# ดู log แบบ follow (real-time)
docker-compose logs -f scheduler
```

### Debug: DAG ไม่ขึ้นใน UI

1. **รอ 30 วินาที** — Scheduler scan `dags/` folder ทุก ~30 วินาที
2. **เช็ค syntax error:**
   ```bash
   docker-compose exec webserver python /opt/airflow/dags/hello_world.py
   ```
   ถ้ามี error จะแสดงทันที
3. **เช็ค import error:**
   ```bash
   docker-compose exec webserver airflow dags list
   ```
   ดูว่า DAG อยู่ในรายการไหม

### Debug: Task Failed

1. คลิก task ที่ failed → **Log** → อ่าน error message
2. แก้ code ใน `dags/` → save → Airflow จะ reload อัตโนมัติ
3. คลิก **Clear** ที่ task → Airflow จะรัน task นั้นใหม่

---

## DAGs ในโปรเจคนี้

### 1. `hello_world` — DAG แรกสำหรับเรียนรู้

```
say_hello ──────┐
                ├──→ show_date ──→ say_goodbye
print_with_bash─┘
```

- ใช้ `PythonOperator` + `BashOperator`
- เรียนรู้ task dependencies (`>>` operator)
- ไม่ต้องตั้ง connection — รันได้เลย

### 2. `etl_sales_summary` — ETL Pipeline จริง

```
extract_orders ──→ transform_data ──→ load_to_csv
```

- ดึงข้อมูลจาก PostgreSQL ด้วย `PostgresHook`
- ส่งข้อมูลระหว่าง task ด้วย XCom (manual push/pull)
- Output: `dags/output/sales_summary_YYYY-MM-DD.csv`
- **ต้องตั้ง connection `source_db` ก่อน**

### 3. `etl_sales_advanced` — ETL + Features ขั้นสูง

```
extract_orders ──→ transform_data ──→ load_to_csv
```

เหมือน `etl_sales_summary` แต่เพิ่ม:
- **TaskFlow API** (`@task` decorator) — XCom อัตโนมัติ ไม่ต้อง push/pull เอง
- **Schedule** — `0 6 * * *` (ทุกวัน ตี 6)
- **Retries** — retry 2 ครั้ง, รอ 1 นาทีก่อน retry
- **Error Callback** — `on_task_failure` เก็บ error ทุกแถวแล้วรายงาน
- **ต้องตั้ง connection `source_db` ก่อน**

### 4. `etl_error_demo` — Demo Error Handling

```
extract_fake_data ──→ transform_data ──→ load
```

- ใส่ bad data ไว้ 3 แถว (amount เป็น string, city เป็น None, ไม่มี key city)
- transform เก็บ error ทุกแถว แล้ว raise ทีเดียว
- `on_task_failure` แสดง error report ครบถ้วน
- ไม่ต้องตั้ง connection — รันได้เลย

---

## คำสั่งที่ใช้บ่อย

### Docker Compose

```bash
# รัน Airflow
docker-compose up -d

# หยุด Airflow
docker-compose down

# หยุด + ลบ volumes (reset ทั้งหมด)
docker-compose down -v

# ดู status ของ services
docker-compose ps

# ดู log
docker-compose logs webserver --tail 50
docker-compose logs scheduler --tail 50
docker-compose logs -f scheduler    # follow mode

# restart service
docker-compose restart webserver
docker-compose restart scheduler
```

### Airflow CLI (รันผ่าน Docker)

```bash
# รายการ DAGs ทั้งหมด
docker-compose exec webserver airflow dags list

# trigger DAG
docker-compose exec webserver airflow dags trigger <dag_id>

# ดู task list ใน DAG
docker-compose exec webserver airflow tasks list <dag_id>

# ทดสอบ task เดี่ยวๆ (ไม่บันทึกลง DB)
docker-compose exec webserver airflow tasks test <dag_id> <task_id> 2025-01-01
```

### Source Database

```bash
# เข้า psql
docker-compose exec source-db psql -U etl_user -d source_db

# รัน query เดียว
docker-compose exec source-db psql -U etl_user -d source_db -c "SELECT * FROM customers;"
```
