# How This Project Works — Simple Version

---

## 1. What Problem Does This Project Solve?

An **ETL pipeline** (short for Extract, Transform, Load) is an automated system that collects raw data from somewhere, cleans it up, and stores it somewhere useful — all without anyone having to do it by hand.

Think of it like a **factory assembly line** — raw materials come in one end, get cleaned and shaped in the middle, and finished products come out the other end ready to use. The machines on the line run automatically, around the clock, every single day.

Companies need this because manually moving and cleaning data is:
- **Slow** — a person copying data from one system to another takes hours; a pipeline does it in seconds.
- **Error-prone** — humans mistype, skip rows, and forget steps; code does the same thing the same way every time.
- **Unscalable** — when your data grows from 1,000 rows to 10 million rows, a human can't keep up, but a pipeline can.
- **Not auditable** — when something goes wrong, you need a record of what happened and when. Pipelines log everything automatically.

---

## 2. What Does This Project Actually Do? (Step by Step)

Here is the journey that every piece of data takes through this project, explained in plain language.

---

### Step 1 — Extract (Fetch the Data)

**What happens:**
The pipeline calls a public website called JSONPlaceholder (`https://jsonplaceholder.typicode.com/posts`) and asks it for a list of posts — like blog entries, each with an ID, a title, and a body of text.

An **API** (Application Programming Interface) is a way for two programs to talk to each other over the internet. A **REST API** specifically uses standard web URLs to ask for data, the same way your browser asks a website for a page. This one is free, always running, and requires no login — perfect for demonstration.

**Simple analogy:**
Like a postman collecting letters from different houses each morning. The postman doesn't know what's in the letters yet — he just gathers them all up first.

**What could go wrong, and how we handle it:**
- The website might be temporarily down or slow → we wait and try again automatically up to 3 times, with longer gaps between each attempt (this pattern is called **retry with exponential back-off**, meaning we wait 2 seconds, then 4, then 8).
- The website might time out after 30 seconds → we move on and retry rather than waiting forever.
- The data might already have been fetched today → we check Amazon S3 (explained below) for a copy from today first, and skip the fetch entirely if one already exists. This property — "doing something twice gives the same result as doing it once" — is called **idempotency** (more on this in Step 3).

The code for this step lives in `tasks/extract.py`.

---

### Step 2 — Transform (Clean the Data)

**What happens:**
The raw data that arrived from the API is messy. Column names might be in the wrong format, some rows might be missing values, and some rows might be duplicated. This step uses **Pandas** — a Python library (a collection of pre-built tools) for working with tables of data — to clean everything up.

A **DataFrame** is what Pandas calls a table — rows and columns, just like a spreadsheet, but stored in computer memory so it can be processed very fast.

**Simple analogy:**
Like washing vegetables before cooking — remove the ones that have gone bad (nulls), throw away any duplicates that got added by mistake, and cut them into a consistent shape before putting them in the pot.

**Specific things we clean:**

| Problem | What we do |
|---|---|
| A row has an empty (null) value in any column | Drop that entire row — we won't load incomplete data |
| The same post appears more than once (duplicate) | Keep only the first occurrence, based on the post's unique ID |
| Column names are in camelCase (e.g. `userId`) | Rename to snake_case (e.g. `user_id`) — a consistent naming convention all engineers agree on |
| Missing record of when data was loaded | Add an `ingested_at` column with the exact UTC time this row was processed |
| No way to trace which pipeline run loaded this row | Add a `pipeline_run_id` column — a unique ID generated fresh for each run |

After cleaning, the data is saved as a **Parquet file** — a compressed file format designed for storing large tables efficiently. Think of it like saving a spreadsheet, but in a format that takes up 10 times less space and loads 10 times faster. It lands in a temporary location: `/tmp/transformed_{run_id}.parquet`.

The code for this step lives in `tasks/transform.py`.

---

### Step 3 — Load to S3 (Store the Cleaned Copy)

**What happens:**
The clean Parquet file is uploaded to **Amazon S3** (Simple Storage Service).

**What is S3:**
Amazon's online hard drive — like Google Drive but for companies, with no storage limit and no graphical interface. You access it entirely through code or the AWS Console (a website). Files stored here are called "objects" and are organised with "keys" that look like file paths (e.g. `data/2024/01/15/run-abc.parquet`).

**Why store here first (before Snowflake)?**
1. **Backup** — if the Snowflake load fails for any reason, the clean file is safe in S3. You can reload it without re-fetching the API.
2. **Audit trail** — you can always look back at what the raw and clean data looked like on any given day.
3. **Cheap storage** — S3 costs roughly $0.023 per GB per month. Snowflake query storage is more expensive.
4. **Separation of concerns** — the "store" step and the "query" step are separate, which makes debugging easier.

**What "idempotent" means in plain English:**
If you run the same pipeline twice for the same day, we don't store two copies of the data. Before uploading, we check: "Does this file already exist in S3?" If yes, we skip the upload entirely.

Like a smart mailbox that checks the sender's name before accepting a letter — if a letter from that sender already arrived today, it rejects the duplicate.

The code for this step lives in `tasks/load_s3.py` and `utils/s3_utils.py`.

---

### Step 4 — Load to Snowflake (Put in the Database)

**What happens:**
The Parquet file sitting in S3 gets loaded into **Snowflake** — the final destination where analysts and business users can run queries on it.

**What is Snowflake:**
A powerful spreadsheet in the cloud that thousands of people can query at the same time without slowing each other down. Unlike a normal database running on one computer, Snowflake runs across many machines simultaneously and scales up or down on demand.

**Why not just use Excel or MySQL?**

| Problem with simpler tools | How Snowflake solves it |
|---|---|
| Excel crashes with more than ~1 million rows | Snowflake handles billions of rows without breaking a sweat |
| Only one person can edit an Excel file at a time | Thousands of users can query Snowflake simultaneously |
| MySQL on one server gets slow under load | Snowflake separates storage and compute — you can scale each independently |
| Excel has no job scheduling or pipeline integration | Snowflake connects directly to data pipelines via SQL |

**How the data gets in — COPY INTO:**
Instead of inserting rows one by one (which is extremely slow for large files), we use Snowflake's `COPY INTO` command. This command reads the entire Parquet file from S3 in one bulk operation — like pouring the whole jug into the tank at once instead of using a spoon.

**What MERGE (upsert) means:**
After copying into a staging table (a temporary holding area), we run a `MERGE` statement into the final production table. A **MERGE** means:
- If a row with this ID already exists → **update** it with the new values.
- If a row with this ID does not exist → **insert** it as a new row.

Like editing a contact in your phone: if "John Smith" is already there, you update his number. If he's not there, you add him. You never accidentally create two entries for the same person.

This makes reruns completely safe — no duplicate rows, ever.

The code for this step lives in `tasks/load_snowflake.py` and `utils/snowflake_utils.py`.

---

### Step 5 — Airflow Orchestrates Everything

**What is Airflow:**
Apache Airflow is the project manager of the pipeline. It decides:
- **When** each step runs (daily, at midnight UTC)
- **In what order** the steps run (Extract must finish before Transform starts)
- **What to do** if a step fails (retry up to 3 times, then send a Slack alert)
- **How to keep history** (every run is logged with its status, duration, and output)

Without Airflow, you'd need to manually run four scripts in the right order every single day, check if they succeeded, and retry failures yourself. Airflow does all of this automatically.

**What a DAG is:**
DAG stands for **Directed Acyclic Graph** — which sounds complicated but just means "a to-do list where each task knows which task must finish before it can start, and no task can loop back to an earlier one."

In plain English: it's a flowchart. Extract → Transform → Load S3 → Load Snowflake. Each arrow means "this must complete before the next one begins."

**What retries mean:**
If the Extract step fails (e.g. the API is temporarily down), Airflow doesn't give up immediately. It waits 5 minutes and tries again. It tries a total of 3 times before marking the task as failed and sending a Slack alert. Each task is also given a 30-minute timeout — if it takes longer than that, Airflow kills it and retries.

**What SLA means:**
SLA stands for **Service Level Agreement** — a deadline. We've set a 2-hour SLA on the pipeline, meaning: "If this entire pipeline hasn't finished within 2 hours of starting, something is wrong — send a Slack warning even if the pipeline is still running."

The DAG code lives in `dags/etl_pipeline_dag.py`.

---

### Step 6 — Slack Alerts

**What happens:**
When anything significant occurs — a task fails, the SLA is missed, or the entire pipeline completes successfully — a message is automatically posted to a Slack channel.

A **Slack Webhook** is a special URL you create in Slack that, when you send a message to it, posts that message into your Slack channel. It's how programs send notifications into Slack without a human typing anything.

Each alert message includes:
- Which DAG (pipeline) and which task was affected
- The execution date (which day's data was being processed)
- The error message (if it failed)
- A direct link to the Airflow log for that task

**Why this matters:**
You don't have to babysit the pipeline. You go about your day, and if anything needs attention, your phone buzzes with a Slack message. If everything is fine, you get a quiet green "pipeline succeeded" message each morning and move on.

The code for this lives in `utils/slack_alert.py`.

---

## 3. Architecture Diagram

```
╔═══════════════════════════════════════════════════════════════════════╗
║                    APACHE AIRFLOW (Orchestrator)                      ║
║             Schedules, retries, monitors every step                   ║
╚═══╤═══════════════╤══════════════╤═════════════════╤═════════════════╝
    │               │              │                 │
    ▼               ▼              ▼                 ▼
┌─────────┐   ┌──────────┐  ┌──────────┐   ┌──────────────┐
│ EXTRACT │──▶│TRANSFORM │─▶│ LOAD S3  │──▶│LOAD SNOWFLAKE│
│         │   │          │  │          │   │              │
│ Calls   │   │ Pandas:  │  │ Uploads  │   │ COPY INTO    │
│ REST    │   │ - Drop   │  │ Parquet  │   │ staging      │
│ API     │   │   nulls  │  │ to S3    │   │ MERGE INTO   │
│ Pages   │   │ - Dedup  │  │ data/    │   │ POSTS table  │
│ 100     │   │ - Rename │  │ {date}/  │   │              │
│ records │   │   cols   │  │ {run_id} │   │ Idempotent   │
│ at a    │   │ - Add    │  │ .parquet │   │ upsert — no  │
│ time    │   │   audit  │  │          │   │ duplicates   │
│         │   │   cols   │  │          │   │              │
│ Retries │   │ - Save   │  │ Skips if │   │              │
│ on fail │   │   Parquet│  │ exists   │   │              │
└─────────┘   └──────────┘  └──────────┘   └──────────────┘
     │                            │                 │
     ▼                            ▼                 ▼
  API Source              ┌──────────────┐    ┌──────────────┐
  (JSONPlaceholder)       │  AWS S3      │    │  Snowflake   │
                          │  Data Lake   │    │  Data        │
                          │              │    │  Warehouse   │
                          │  raw/        │    │              │
                          │  {date}/     │    │  POSTS table │
                          │  posts.json  │    │  (final,     │
                          │              │    │  queryable)  │
                          │  data/       │    │              │
                          │  {date}/     │    │              │
                          │  {id}.parquet│    │              │
                          └──────────────┘    └──────────────┘

                         ┌──────────────────────────────┐
                         │  SLACK  (Notification layer) │
                         │                              │
                         │  🔴 Task failed → alert      │
                         │  🟠 SLA missed → warning     │
                         │  🟢 Pipeline done → success  │
                         └──────────────────────────────┘
```

---

## 4. Key Concepts Glossary

| Term | Plain English Definition |
|---|---|
| **ETL** | Extract, Transform, Load — the three steps of moving data from a source to a destination after cleaning it |
| **Pipeline** | A sequence of automated steps where the output of one step feeds directly into the next |
| **API** | A way for two programs to talk to each other — like a waiter who takes your order to the kitchen and brings back your food |
| **REST API** | The most common type of API, accessed through standard web URLs using HTTP (the same protocol your browser uses) |
| **Pandas** | A Python library for working with tables of data — think of it as Python's version of Excel, but faster and scriptable |
| **DataFrame** | The Pandas name for a table (rows and columns) stored in computer memory |
| **Parquet** | A compressed file format for storing tables — uses about 10x less space than CSV and loads much faster because it stores columns together rather than rows |
| **S3** | Amazon Simple Storage Service — a limitless online file storage system where companies store data files, backups, and logs |
| **Data Lake** | A large, cheap storage area that holds raw and processed data files in their original formats — everything goes in, nothing is discarded |
| **Snowflake** | A cloud data warehouse — a powerful SQL database that can handle massive amounts of data and thousands of simultaneous users |
| **Data Warehouse** | A structured database optimised for querying and reporting, where data has been cleaned and organised for business analysis |
| **Airflow** | An open-source platform for scheduling, running, and monitoring automated workflows (pipelines) |
| **DAG** | Directed Acyclic Graph — in Airflow, this is just the word for one complete pipeline with its tasks and the order they run in |
| **Task** | One individual step inside a DAG (e.g. "Extract" is one task, "Transform" is another) |
| **Retry** | Automatically running a failed task again after waiting — prevents one temporary glitch from breaking the whole pipeline |
| **Idempotent** | A property meaning: running the same operation twice produces the same result as running it once — safe to repeat without side effects |
| **SLA** | Service Level Agreement — a time limit by which the pipeline must complete, after which an alert is sent even if it's still running |
| **Upsert / MERGE** | A database operation that updates existing rows and inserts new ones in a single command — prevents duplicate data when reruns happen |
| **Docker** | Software that packages an entire application and all its dependencies into a self-contained box (called a container) so it runs identically on any computer |
| **Environment Variable** | A named value stored in the operating system (not in code) that programs can read at runtime — used to store passwords and settings without hardcoding them |
| **Webhook** | A URL that, when you send an HTTP request to it, triggers an action somewhere else — Slack webhooks post messages to a channel when you send data to the URL |

---

## 5. Why Each Technology Was Chosen

| Technology | What it does | Why not something simpler? |
|---|---|---|
| **Apache Airflow** | Schedules, runs, retries, and monitors pipeline tasks | A cron job (Linux scheduler) can run scripts on a schedule, but it has no retry logic, no UI, no dependency management between tasks, and no alerting |
| **AWS S3** | Stores raw and processed data files cheaply and durably | Local disk storage would be lost if the machine restarts; a shared network drive doesn't scale; S3 is infinitely scalable and 99.999999999% durable |
| **Snowflake** | The final queryable data store for analysts | MySQL or PostgreSQL run on a single server and struggle with large analytical queries; Snowflake separates compute from storage and scales independently |
| **Pandas** | Cleans and reshapes tabular data in Python | Writing raw Python loops to process JSON into clean tables is slow, verbose, and error-prone; Pandas does it in a few lines with optimised C code underneath |
| **Parquet** | File format for storing transformed data | CSV files are plain text — they're large, slow to read, and have no schema (column type information); Parquet is compressed, fast, and type-safe |
| **boto3** | Python library for talking to AWS S3 | It's the official Amazon SDK — the standard, supported, and well-documented choice |
| **snowflake-connector-python** | Python library for connecting to Snowflake | Official Snowflake client — supports COPY INTO and all Snowflake-specific features |
| **tenacity** | Handles automatic retries with back-off | Writing retry logic by hand (try/except in a loop with a sleep) is repetitive and easy to get wrong; tenacity is battle-tested and declarative |
| **Docker** | Runs the entire project in containers | Setting up Airflow, PostgreSQL, and Redis manually on a local machine is extremely complex; Docker makes the whole stack start with one command |
| **Slack Webhooks** | Sends alerts to Slack | Email alerts are slower and often ignored; Slack messages appear immediately on your phone and in your team's shared channel |
| **python-dotenv** | Loads `credentials.env` into environment variables | Allows secrets to live in one file outside of code, with no extra infrastructure required locally |
