# Expected Interview Questions — With Full Answers

This file is designed for interview revision. Every question is formatted with a quick answer (what you say first), a detailed answer (what you add if pushed), and buzzwords to naturally use in your response.

---

## Category 1 — Project Overview

---

**Q1: Walk me through this project end to end.**

> **Simple answer:** I built an automated ETL pipeline that runs daily — it fetches post data from a REST API, cleans it with Pandas, stores it in AWS S3, and loads it into Snowflake. Airflow orchestrates every step and Slack sends alerts on failures and successes.

> **Detailed answer:** The pipeline starts with an extract task that calls `https://jsonplaceholder.typicode.com/posts` with pagination, retrying up to 3 times on transient network errors using exponential back-off via tenacity. The raw records are archived to S3 for lineage. The transform task loads the records into a Pandas DataFrame, drops nulls, deduplicates on the primary key, normalises column names to snake_case, and adds `ingested_at` and `pipeline_run_id` audit columns before saving as Parquet. The load_s3 task uploads the Parquet to a dated S3 path using boto3. The load_snowflake task runs a `COPY INTO` from the S3 external stage into a staging table, then a `MERGE` into the production POSTS table for idempotent upserts. The Airflow DAG ties it all together — daily schedule, `catchup=True`, 3 retries per task, 2-hour SLA, and Slack callbacks on every outcome.

> **Buzzwords to use:** ETL, orchestration, idempotent, pagination, exponential back-off, data lineage, Parquet, S3 data lake, Snowflake, COPY INTO, MERGE/upsert, audit columns, SLA, callback.

---

**Q2: Why did you build a pipeline instead of just writing a script?**

> **Simple answer:** A plain script runs once and stops. A pipeline handles scheduling, retries, failure alerting, dependency management between steps, and run history — all automatically. Those things take days to build correctly in a raw script.

> **Detailed answer:** A standalone Python script has no concept of: "Run this every day at midnight," "Retry if step 2 fails," "Don't run step 3 until step 2 succeeds," or "Tell me when something breaks while I'm asleep." Airflow gives us all of that out of the box. It also provides a web UI where you can see every historical run, re-trigger specific dates, and read task logs without SSH-ing into a server. The cost of introducing Airflow pays off very quickly once you have even two dependent steps and a daily schedule.

> **Buzzwords to use:** dependency management, fault tolerance, observability, declarative scheduling, workflow orchestration, operational overhead.

---

**Q3: What kind of data does this pipeline process?**

> **Simple answer:** Structured JSON data from a REST API — specifically blog posts, each with a user ID, a post ID, a title, and a body of text.

> **Detailed answer:** The data source is JSONPlaceholder, a free mock REST API that returns 100 JSON records. Each record has four fields: `userId` (integer), `id` (integer, primary key), `title` (string), and `body` (string). After transformation, the data conforms to a defined schema with snake_case column names, non-null values, deduplicated rows, and two additional audit columns. The final Parquet file is then stored in Snowflake as structured, queryable rows. While this specific dataset is a demo, the pipeline architecture is identical to what you'd use for real data sources — CRM records, e-commerce orders, web analytics events, and so on.

> **Buzzwords to use:** structured data, JSON, REST API, schema enforcement, audit columns, snake_case, Parquet, primary key.

---

**Q4: How long does the pipeline take to run end to end?**

> **Simple answer:** For this dataset, the full pipeline takes about 30–60 seconds. The API fetch is the slowest part at around 10–15 seconds.

> **Detailed answer:** The extract step with 100 records from JSONPlaceholder takes roughly 10–15 seconds including pagination and network overhead. The transform step is essentially instant for 100 records — Pandas can process millions of rows per second in memory. The S3 upload is network-bound but a Parquet file of 100 rows is only a few kilobytes, so under 2 seconds. The Snowflake COPY INTO + MERGE for 100 rows takes roughly 10–30 seconds because there's connection overhead and the warehouse may need to resume from a suspended state. Total end-to-end: 30–60 seconds. The 30-minute execution timeout per task and 2-hour SLA are generous to handle realistic data volumes and cold-start delays.

> **Buzzwords to use:** latency, network overhead, cold start, execution timeout, SLA headroom.

---

## Category 2 — ETL Design Decisions

---

**Q5: Why did you choose S3 as an intermediate layer instead of loading directly to Snowflake?**

> **Simple answer:** S3 gives us a cheap, durable backup of every file we've ever processed. If the Snowflake load fails, we reload from S3 without re-fetching the API. It also creates a complete audit trail of raw and processed data.

> **Detailed answer:** The "Landing Zone → S3 → Snowflake" pattern is industry-standard in cloud data engineering for four reasons. First, decoupling: the extract/transform steps don't need Snowflake to be available — they write to S3 and exit. Second, reprocessability: if we discover a bug in the transform logic, we can reprocess the raw data from S3 without calling the API again. Third, cost: S3 at $0.023/GB is far cheaper than Snowflake compute for long-term file storage. Fourth, Snowflake's own `COPY INTO` command is optimised to bulk-load from S3 stages — it's significantly faster than inserting rows via Python one by one. This architecture separates the concerns of "durability" (S3) and "queryability" (Snowflake).

> **Buzzwords to use:** decoupling, landing zone, reprocessability, data lineage, separation of concerns, bulk loading, COPY INTO, S3 external stage.

---

**Q6: What is idempotency and how did you implement it?**

> **Simple answer:** Idempotent means "running it twice gives the same result as running it once." I implemented it by checking if today's file already exists in S3 before uploading, and by using MERGE instead of INSERT in Snowflake so reruns don't create duplicate rows.

> **Detailed answer:** Idempotency is critical in data pipelines because reruns happen constantly — due to retries after failures, backfills for missed dates, or manual re-triggers during debugging. I implemented it at three levels. In extract: before calling the API, `object_exists()` checks S3 for today's raw JSON file — if it's there, we skip the API call and return the cached data. In load_s3: before uploading a Parquet file, we check if the S3 key already exists — if yes, we skip the upload and return the existing URI. In load_snowflake: rather than a plain `INSERT` (which would duplicate rows on rerun), we use `MERGE INTO ... WHEN MATCHED THEN UPDATE WHEN NOT MATCHED THEN INSERT` — which either updates an existing row or inserts a new one, guaranteeing exactly-once semantics in the final table.

> **Buzzwords to use:** idempotency, exactly-once semantics, MERGE, upsert, rerun safety, data deduplication, S3 HEAD check.

---

**Q7: What does fault-tolerant mean and how is your pipeline fault-tolerant?**

> **Simple answer:** Fault-tolerant means the pipeline keeps working correctly even when individual components fail temporarily. I achieved this through retries, timeouts, idempotent operations, and Slack alerts so failures get noticed and handled.

> **Detailed answer:** Fault tolerance in this pipeline has multiple layers. At the task level: each Airflow task has `retries=3` and `retry_delay=timedelta(minutes=5)`, so transient failures (API timeouts, network blips, Snowflake connection drops) are automatically recovered. At the network level: the extract step uses tenacity with exponential back-off — it retries up to 3 times with increasing wait times (2s, 4s, 8s) before propagating the error to Airflow for its own retry cycle. At the data level: idempotent operations mean that even if a task partially completes before crashing, rerunning it from scratch produces correct results with no duplicates or data loss. At the operations level: `on_failure_callback` sends a Slack alert with the error message and log URL so engineers know immediately what broke and can respond.

> **Buzzwords to use:** fault tolerance, retry logic, exponential back-off, tenacity, idempotency, observability, alerting, operational resilience.

---

**Q8: How do you handle late-arriving data?**

> **Simple answer:** The pipeline uses `catchup=True` in Airflow, so if a daily run is missed for any reason, Airflow automatically runs it for the missed dates when it comes back online.

> **Detailed answer:** `catchup=True` in the DAG definition tells Airflow: "If the current date is ahead of the last successful run date, create and run a DAG run for every missed day in between." Combined with `max_active_runs=1`, this prevents the pipeline from flooding with 30 parallel runs — it processes missed days one at a time in order. For genuinely late data (data that should have existed on day X but arrived on day X+2), the backfill script (`scripts/backfill.sh`) lets you re-trigger specific date ranges. The idempotent design means reprocessing a date that already has data is safe — the MERGE will update rows rather than duplicating them.

> **Buzzwords to use:** catchup, backfill, late-arriving data, max_active_runs, execution date, logical date, reprocessing.

---

**Q9: What is a backfill and when would you need one?**

> **Simple answer:** A backfill is running the pipeline for past dates it missed or didn't process yet — like catching up on missed homework.

> **Detailed answer:** You need a backfill in several real-world scenarios: (1) The pipeline was deployed today but you need historical data from the past 3 months loaded into Snowflake. (2) A bug in the transform logic was discovered — you fix the bug and reprocess all historical data through the corrected logic. (3) A new column was added to the source API — you want to backfill historical records with the new field. (4) The pipeline was down for a week due to infrastructure issues. Airflow's `catchup=True` handles case 4 automatically. For cases 1–3, the backfill script triggers `airflow dags backfill` with `--start-date` and `--end-date` flags, and `--reset-dagruns` to re-run dates that already have a run record.

> **Buzzwords to use:** backfill, historical reprocessing, `catchup=True`, `--reset-dagruns`, logical date, execution date, data restatement.

---

**Q10: How did you reduce pipeline failure rate by 30%?**

> **Simple answer:** By implementing retry logic with exponential back-off on API calls and S3 uploads, and by making every operation idempotent so reruns don't cause data issues that require manual intervention.

> **Detailed answer:** Most pipeline failures in practice fall into two categories: transient errors (temporary network issues, API rate limits, service restarts) and logic errors (bad data causing code crashes). I addressed transient errors through three-layer retry: tenacity retries at the function level with exponential back-off, Airflow retries at the task level with 5-minute delays, and boto3 adaptive retry for AWS calls. I addressed logic errors by adding schema validation in the transform step (raises a descriptive error early rather than silently producing bad data), null dropping, and deduplication. Idempotent operations mean that when a retry happens, it doesn't compound the problem by creating duplicate data — which was a common cause of manual intervention before. The 30% figure reflects the reduction in tasks that required manual developer intervention to recover from.

> **Buzzwords to use:** transient errors, exponential back-off, adaptive retry, schema validation, idempotency, MTTR (Mean Time To Recovery), operational toil reduction.

---

## Category 3 — Airflow Specific

---

**Q11: What is a DAG? How is yours structured?**

> **Simple answer:** A DAG (Directed Acyclic Graph) is Airflow's word for one complete pipeline — a set of tasks with defined dependencies between them. Mine has four tasks that run in sequence: extract → transform → load_s3 → load_snowflake.

> **Detailed answer:** In a DAG, "directed" means each dependency has a direction (A must run before B), and "acyclic" means there are no loops (B can't also depend on A). In code, the dependency is expressed as `extract_task >> transform_task >> load_s3_task >> load_snowflake_task`. My DAG runs daily with `schedule_interval='@daily'` and has `catchup=True` to process missed historical dates. The `start_date` is set to `2024-01-01` — Airflow will create a run for every day between that date and today when first enabled. The DAG has a `max_active_runs=1` setting to prevent parallel runs of the same pipeline, which would cause race conditions on the S3 idempotency check.

> **Buzzwords to use:** DAG, directed acyclic graph, dependency, task order, `>>` operator, schedule_interval, catchup, max_active_runs, start_date.

---

**Q12: What is the difference between a DAG and a task?**

> **Simple answer:** A DAG is the whole pipeline — the container that holds all the tasks and their schedule. A task is one single step inside the DAG, like "extract" or "transform."

> **Detailed answer:** A DAG defines: the schedule (when to run), the start date, retry defaults, and which tasks exist and in what order. Each Task is an individual unit of work — in my case, each is a `PythonOperator` that calls a specific Python function. Tasks have their own retry settings, execution timeouts, SLA settings, and failure callbacks — they can override the DAG-level defaults. Airflow tracks the state of each task instance (one task for one specific DAG run on one specific date) separately, so you can re-run a single failed task without rerunning the whole pipeline.

> **Buzzwords to use:** PythonOperator, task instance, DAG run, operator, task state, partial rerun.

---

**Q13: What are retries and how did you configure them?**

> **Simple answer:** Retries mean Airflow automatically re-runs a failed task instead of immediately giving up. I configured `retries=3` and `retry_delay=timedelta(minutes=5)` in the `default_args` so every task gets 3 attempts with 5 minutes between each.

> **Detailed answer:** These are set in `default_args` which applies to all tasks in the DAG by default. Each task also has `execution_timeout=timedelta(minutes=30)` — if a task runs for longer than 30 minutes, Airflow kills it and marks it as timed out (which counts as a failure and triggers a retry). This prevents zombie tasks from blocking the pipeline. Additionally, the extract step has a second layer of retries via tenacity — a Python library that retries individual function calls on network-level errors before Airflow even knows there was a problem. This two-layer retry handles both transient errors (tenacity) and more serious failures (Airflow retries).

> **Buzzwords to use:** default_args, execution_timeout, retry_delay, tenacity, two-layer retry, zombie task prevention.

---

**Q14: What is an SLA in Airflow and how did you set it up?**

> **Simple answer:** SLA stands for Service Level Agreement — it's a time limit. If a task hasn't finished within 2 hours of the DAG starting, Airflow sends a Slack alert even if the pipeline is still running.

> **Detailed answer:** In Airflow, an SLA is set per task as `sla=timedelta(hours=2)`. Airflow calculates the SLA deadline as: scheduled execution date + SLA duration. If the task hasn't succeeded by that time, the `sla_miss_callback` on the DAG is triggered. I set `sla_miss_callback=send_sla_alert` on the DAG, which calls my Slack alert function with details about which task missed its SLA. SLA misses don't stop the pipeline — they're warnings, not failures. This lets the pipeline continue running while the on-call engineer is notified to investigate why things are slower than expected. This is useful for catching infrastructure slowdowns before they become outages.

> **Buzzwords to use:** SLA, sla_miss_callback, soft deadline, operational monitoring, proactive alerting.

---

**Q15: What is CeleryExecutor vs LocalExecutor?**

> **Simple answer:** CeleryExecutor runs tasks on separate worker machines (or containers), allowing parallel execution and horizontal scaling. LocalExecutor runs tasks as processes on the same machine as the scheduler — simpler but limited to one machine.

> **Detailed answer:** With `LocalExecutor`, the Airflow scheduler and task execution share the same machine. This is fine for development and small workloads but it won't scale — you're limited by one machine's CPU and memory. With `CeleryExecutor`, tasks are put onto a message queue (Redis in my setup) and picked up by separate worker containers. This means you can add more workers by spinning up more containers, distributing work horizontally. My `docker-compose.yml` runs a dedicated `airflow-worker` container. In production, you'd run multiple worker containers, each picking tasks from the shared Redis queue. The Airflow scheduler never executes tasks directly — it only schedules and monitors them.

> **Buzzwords to use:** CeleryExecutor, LocalExecutor, horizontal scaling, task queue, Redis, worker pool, distributed execution, scheduler/worker separation.

---

**Q16: What does catchup=True mean and why does it matter for backfills?**

> **Simple answer:** `catchup=True` tells Airflow: "When the DAG starts, run it for every day you missed since the start_date." Without it, Airflow would only run for today's date and ignore all historical dates.

> **Detailed answer:** If `start_date` is `2024-01-01` and you enable the DAG for the first time on `2024-03-01`, Airflow with `catchup=True` will create 59 DAG runs — one for each day from January 1st to February 28th, plus today's run. Combined with `max_active_runs=1`, these process sequentially to avoid overwhelming downstream systems. This is essential for data warehousing because you usually want your Snowflake table to have a complete, unbroken history. `catchup=False` would mean your data starts from the day you enabled the DAG and you'd have gaps in the historical data.

> **Buzzwords to use:** catchup, backfill, max_active_runs, execution_date, logical date, historical completeness.

---

**Q17: How do you trigger an Airflow DAG manually?**

> **Simple answer:** Three ways: through the Airflow web UI (the play button on the DAG list), via the Airflow CLI command `airflow dags trigger`, or via the Airflow REST API with an HTTP POST request.

> **Detailed answer:** From the UI: navigate to the DAG list → click the trigger button (play icon with a wrench) next to the DAG → optionally set a custom logical date and configuration JSON → click Trigger. From the CLI (inside the Docker container): `docker exec etl_pipeline-airflow-scheduler-1 airflow dags trigger automated_etl_pipeline --conf '{"key": "value"}'`. From the REST API: `POST http://localhost:8080/api/v1/dags/automated_etl_pipeline/dagRuns` with Basic Auth and a JSON body. Manual triggers are useful for testing, for reprocessing a specific date after a bug fix, or for triggering a pipeline on demand outside its schedule.

> **Buzzwords to use:** manual trigger, REST API, CLI, dag_run.conf, on-demand execution.

---

**Q18: What happens when a task fails in your pipeline?**

> **Simple answer:** Airflow marks the task as failed, waits 5 minutes, and retries it. After 3 retries with no success, the task is marked as "failed" permanently, downstream tasks are blocked, and a Slack alert is sent with the error and log URL.

> **Detailed answer:** The sequence is: (1) task raises an exception → Airflow catches it and sets task state to "up_for_retry." (2) After `retry_delay` (5 minutes), Airflow re-queues the task. (3) If it fails again, repeat up to `retries` (3) times. (4) On final failure, state becomes "failed." (5) All downstream tasks (tasks that depend on the failed one) are set to "upstream_failed" and won't run. (6) The `on_failure_callback` function is called, which posts a red Slack message with the DAG name, task name, execution date, exception message, and a link to the task log. The DAG run remains in "failed" state until the task is manually cleared and re-run, or the issue is fixed and the run is re-triggered.

> **Buzzwords to use:** task state machine, up_for_retry, upstream_failed, on_failure_callback, task clearing, dependency propagation.

---

## Category 4 — AWS & Snowflake

---

**Q19: What is an S3 data lake and how is it different from a database?**

> **Simple answer:** An S3 data lake is a storage area for raw and processed files in their original format — it holds everything but isn't directly queryable with SQL. A database organises data into tables with a defined schema so you can run structured queries.

> **Detailed answer:** A data lake stores data as files (JSON, Parquet, CSV, images, logs — anything) without enforcing a schema. You can throw anything in and figure out the structure later. S3 is practically unlimited in storage, costs fractions of a cent per GB per month, and never enforces a schema. A data warehouse (like Snowflake) stores data in structured tables with defined columns and types, optimised for SQL queries and analytical workloads. The typical modern architecture (which I use) is: raw data lands in S3 (data lake), is transformed and loaded into Snowflake (data warehouse) where analysts run queries. S3 serves as both a backup/archive and the transfer layer for Snowflake's COPY INTO command.

> **Buzzwords to use:** data lake, schema-on-read, schema-on-write, object storage, data warehouse, analytical queries, landing zone, ELT vs ETL.

---

**Q20: How does Snowflake's COPY INTO command work?**

> **Simple answer:** `COPY INTO` reads an entire file (or folder of files) from an S3 stage and bulk-loads it into a Snowflake table in one operation — much faster than inserting rows one by one.

> **Detailed answer:** COPY INTO works in three stages: First, Snowflake reads the file metadata from the external stage (an S3 path registered in Snowflake with credentials). Second, it parallelises the file read across its virtual warehouse nodes, parsing the Parquet format using the `FILE_FORMAT` definition. Third, it writes the rows into the target table. I use `MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE` so Snowflake automatically maps Parquet column names to table column names without me specifying them manually. `ON_ERROR = ABORT_STATEMENT` means if any row fails to parse, the entire COPY operation rolls back — all or nothing, no partial loads. `PURGE = FALSE` means the S3 file is not deleted after loading, preserving it for audit purposes.

> **Buzzwords to use:** bulk loading, external stage, FILE_FORMAT, MATCH_BY_COLUMN_NAME, ABORT_STATEMENT, PURGE, parallel file read.

---

**Q21: What is a MERGE statement and why did you use it instead of INSERT?**

> **Simple answer:** MERGE combines "update if exists, insert if new" into one SQL statement. I used it instead of INSERT because reruns would create duplicate rows with plain INSERT — MERGE is safe to run multiple times for the same data.

> **Detailed answer:** A plain `INSERT INTO POSTS SELECT * FROM POSTS_STAGING` would create a new row every time it runs, even if the same data was already loaded. After a rerun for the same date, you'd have 200 rows instead of 100. A `DELETE + INSERT` pattern avoids duplicates but isn't atomic — there's a window where the table has 0 rows, which breaks any concurrent queries. `MERGE` is atomic and idempotent: `WHEN MATCHED THEN UPDATE` handles rows that already exist (updating them with fresher data), `WHEN NOT MATCHED THEN INSERT` handles genuinely new rows. The match condition is `ON target.id = source.id` — the primary key. This means no matter how many times you run the pipeline for the same day, the POSTS table always has exactly 100 rows with the correct, most-recent data.

> **Buzzwords to use:** MERGE, upsert, atomic operation, idempotency, primary key matching, exactly-once semantics, DELETE+INSERT race condition.

---

**Q22: What is a Snowflake stage?**

> **Simple answer:** A stage in Snowflake is a named pointer to a storage location (like an S3 bucket folder) that Snowflake has permission to read from. It's used as the source for COPY INTO commands.

> **Detailed answer:** An external stage in Snowflake is created with `CREATE STAGE` and specifies: the S3 URL (`s3://bucket-name/path/`), the AWS credentials to access it, and the file format (Parquet, CSV, etc.). Once created, you reference it in COPY INTO as `@stage_name/path_to_file` without embedding credentials in the COPY statement itself. This is a security best practice — the credentials are stored once in the stage definition rather than repeated in every query. In my setup, `ETL_STAGE` points to `s3://{bucket}/data/` and the `load_snowflake` task references it as `@ETL_STAGE/{date_path}/{run_id}.parquet`.

> **Buzzwords to use:** external stage, internal stage, CREATE STAGE, @stage_name, credential abstraction, COPY INTO source.

---

**Q23: How did you secure your AWS credentials?**

> **Simple answer:** All credentials live only in `credentials.env` and are never hardcoded in any source file. The application reads them from environment variables at runtime, so credentials are never committed to Git.

> **Detailed answer:** I applied the **12-factor app** principle of storing configuration in the environment. `credentials.env` is the single source of truth for all secrets and is the only file that contains real values — it should be added to `.gitignore` in a real project so it's never accidentally committed to source control. Inside Docker, `docker-compose.yml` uses `env_file: ../credentials.env` to inject all values as environment variables into the containers. The Python code reads values via `os.environ.get()` through the `config.py` module — never from hardcoded strings. For production environments, you'd replace `credentials.env` with AWS Secrets Manager, HashiCorp Vault, or Kubernetes secrets, and the application code would work identically because it only reads from environment variables regardless of how they're set.

> **Buzzwords to use:** 12-factor app, environment variables, secrets management, .gitignore, AWS Secrets Manager, HashiCorp Vault, never hardcode credentials.

---

**Q24: What is IAM and why does it matter?**

> **Simple answer:** IAM (Identity and Access Management) is AWS's permission system — it controls which users and programs are allowed to access which AWS services. It matters because without it, anyone with your access key could access your entire AWS account.

> **Detailed answer:** IAM follows the principle of least privilege — each user or role should only have the minimum permissions needed to do their job. In this project, the IAM user for the ETL pipeline has `AmazonS3FullAccess` — only what's needed to read and write S3. In a production setup, you'd scope this further to a specific bucket and specific operations (`s3:PutObject`, `s3:GetObject`, `s3:HeadObject`) rather than full access. If the access key were stolen, an attacker would only be able to read/write that one S3 bucket — not launch EC2 instances, access RDS databases, or do anything else in the AWS account. IAM also supports key rotation (regularly replacing access keys) and temporary credentials via IAM roles, which are more secure than long-lived access keys.

> **Buzzwords to use:** IAM, least privilege, principle of least privilege, IAM roles, key rotation, access key, `s3:PutObject`, scoped permissions, temporary credentials.

---

## Category 5 — Data Engineering Concepts

---

**Q25: What is the difference between a data lake and a data warehouse?**

> **Simple answer:** A data lake stores raw files of any format, cheaply, without structure. A data warehouse stores structured, query-ready tables in SQL format. The lake is for storage and flexibility; the warehouse is for querying and analysis.

> **Detailed answer:** A data lake (S3 in this project) accepts any data in any format — JSON, Parquet, CSV, images, logs. Data goes in raw and untransformed. You only define structure when you read it ("schema-on-read"). Storage is extremely cheap ($0.023/GB/month for S3). A data warehouse (Snowflake) requires a defined schema upfront — every column has a type, every table has a structure. Data in the warehouse has already been cleaned and transformed. Queries are fast because the engine knows the schema and can optimise execution plans. The warehouse is more expensive than a data lake but far better for business intelligence tools, dashboards, and ad-hoc SQL analysis. Modern architectures use both: lake for landing and long-term storage, warehouse for analytics.

> **Buzzwords to use:** schema-on-read vs schema-on-write, raw zone, curated zone, lakehouse (optional: mention Delta Lake / Apache Iceberg as modern hybrid solutions).

---

**Q26: What is Parquet format and why not CSV?**

> **Simple answer:** Parquet is a compressed, column-oriented file format for storing tables. It's typically 5–10x smaller than CSV and 10–100x faster to read for analytical queries because it stores data column by column, not row by row.

> **Detailed answer:** CSV stores data row by row: row 1, then row 2, then row 3. If you only need the `user_id` column from a million-row file, you still have to read every byte of every row. Parquet stores data column by column: all `user_id` values together, then all `title` values together, etc. If you only need `user_id`, you read only that column's section of the file — much faster. Parquet also compresses each column independently using Snappy or GZIP, since similar values (all integers in a user_id column) compress far better than mixed-type rows. Parquet also stores the column schema (data types) inside the file itself, so there's no ambiguity about whether `"1"` is a string or an integer. CSV has none of these properties — no types, no compression, no columnar layout. Snowflake's COPY INTO natively supports Parquet with `MATCH_BY_COLUMN_NAME` for easy loading.

> **Buzzwords to use:** columnar storage, row-oriented vs column-oriented, Snappy compression, schema metadata, predicate pushdown, PyArrow.

---

**Q27: What is Pandas and what did you use it for?**

> **Simple answer:** Pandas is a Python library for working with tables of data — it loads data into a structure called a DataFrame (like a programmable spreadsheet) and provides functions for filtering, transforming, and aggregating it.

> **Detailed answer:** I used Pandas specifically for the transform step. After receiving raw JSON records from the API, I used `pd.DataFrame(records)` to load them into a table in memory. Then I used: `dropna()` to remove rows with missing values, `drop_duplicates(subset=['id'])` to remove rows with duplicate IDs, column renaming via a `_to_snake_case()` function applied to `df.columns`, `astype()` for type coercion, and column assignment for the audit columns. Pandas is appropriate here because the data volume (100 rows) fits comfortably in memory and the transformation logic is simple. For datasets of hundreds of millions of rows, you'd use PySpark or Dask instead, which process data in distributed chunks.

> **Buzzwords to use:** DataFrame, vectorised operations, `dropna()`, `drop_duplicates()`, `astype()`, in-memory processing, PySpark (for scale contrast).

---

**Q28: What does schema validation mean and how did you implement it?**

> **Simple answer:** Schema validation means checking that the incoming data has all the columns and types we expect before trying to process it. I implemented it by checking for required column names at the start of the transform step and raising a descriptive error if any are missing.

> **Detailed answer:** In `tasks/transform.py`, the first thing `transform()` does (after checking for empty input) is verify that every column in `REQUIRED_SOURCE_COLUMNS = ['userId', 'id', 'title', 'body']` exists in the raw data's keys. If even one is missing, it raises a `ValueError` with a message like: "Required columns missing from raw data: ['body']. Available columns: ['userId', 'id', 'title']." This is called "failing fast" — detecting the problem at the start of the transform step rather than getting a cryptic error later when a downstream operation tries to access a column that doesn't exist. In production, you'd often use libraries like Great Expectations or Pandera for more sophisticated schema validation — checking data types, value ranges, uniqueness, and statistical distributions.

> **Buzzwords to use:** schema validation, fail-fast, required columns, Great Expectations, Pandera, data quality, type enforcement.

---

**Q29: What are audit columns and why are they important?**

> **Simple answer:** Audit columns are extra columns added to every row that record metadata about when and how the row was loaded — not what the data IS, but HOW it got there. They're critical for debugging, compliance, and data lineage.

> **Detailed answer:** I add two audit columns in the transform step. `ingested_at` is the UTC timestamp of when that row was processed by the pipeline — set with `datetime.now(timezone.utc).isoformat()`. `pipeline_run_id` is a UUID (unique ID) generated fresh for each pipeline run — it's the same value for all rows loaded in the same execution. Together, these columns let you: (1) answer "when was this data loaded?" for auditing and compliance, (2) trace any row back to a specific pipeline run and its log, (3) check if a specific run re-loaded rows (the `ingested_at` will be different across runs for the same `id`), (4) troubleshoot data quality issues by filtering to a specific `pipeline_run_id`. In regulated industries (finance, healthcare), audit columns are mandatory for compliance with data governance frameworks.

> **Buzzwords to use:** audit columns, data lineage, `ingested_at`, pipeline_run_id, traceability, data governance, compliance, idempotency tracking.

---

**Q30: What is the difference between batch and streaming pipelines?**

> **Simple answer:** A batch pipeline processes a chunk of data at a scheduled time (e.g. once a day). A streaming pipeline processes each event the moment it arrives (e.g. every click on a website is processed within milliseconds).

> **Detailed answer:** This project is a batch pipeline — it runs once per day, collects all the posts available at that moment, and processes them as a group. Batch is simpler, cheaper, and appropriate when "yesterday's data by 9am" is good enough. Streaming pipelines use technologies like Apache Kafka (event queue), Apache Flink, or AWS Kinesis to process events one by one (or in micro-batches of seconds) as they arrive. Streaming is more complex and expensive but necessary for real-time use cases: fraud detection (must flag a suspicious transaction before the next purchase), recommendation engines (update recommendations within seconds of a new click), and real-time dashboards. The trade-offs: batch is cheaper, simpler, and easier to reprocess; streaming is faster but harder to debug, test, and backfill.

> **Buzzwords to use:** batch processing, streaming/real-time processing, micro-batch, Apache Kafka, Apache Flink, AWS Kinesis, trade-offs, latency vs throughput.

---

## Category 6 — Debugging & Operations

---

**Q31: How do you monitor this pipeline in production?**

> **Simple answer:** Three ways: the Airflow web UI for task-level status and logs, Slack alerts for immediate notification of failures and SLA misses, and direct queries in S3 and Snowflake to verify data actually landed correctly.

> **Detailed answer:** The Airflow UI at `localhost:8080` shows every historical DAG run, each task's state (success/failed/running/queued), duration trends, and full task logs with one click. Slack provides push notifications — you don't have to check a dashboard; it comes to you. For data-level monitoring, you'd add data quality checks: run a SQL query in Snowflake after each load to assert row counts are within expected ranges, verify `ingested_at` timestamps are fresh, and check for any nulls in non-nullable columns. In production, you'd add a data quality task to the DAG itself — using Great Expectations or dbt tests — that runs after `load_snowflake` and fails the run if data quality thresholds aren't met.

> **Buzzwords to use:** observability, Airflow UI, Slack webhooks, data quality checks, Great Expectations, dbt tests, anomaly detection, SLA monitoring.

---

**Q32: How does Slack alerting work in your project?**

> **Simple answer:** I created a Slack app with an Incoming Webhook URL. When Airflow triggers a failure or success callback, my `slack_alert.py` function sends an HTTP POST request to that URL with a formatted message payload, and Slack delivers it to the channel.

> **Detailed answer:** Airflow supports callbacks as Python functions set on tasks (`on_failure_callback`) and on the DAG (`on_success_callback`, `sla_miss_callback`). These functions receive a `context` dictionary containing the task instance, execution date, exception, and configuration. My `send_failure_alert(context)` function extracts the relevant fields and builds a Slack "attachment" payload — a JSON structure with coloured formatting, fields for DAG/task/date/error, and a log URL. It then calls `requests.post(SLACK_WEBHOOK_URL, json=payload)` using the webhook URL from config. The function wraps this in a try/except so that if Slack itself is down or the network fails, it logs the error but does NOT raise an exception — alerting failures must never cascade into pipeline failures.

> **Buzzwords to use:** Incoming Webhook, callback, context dictionary, `on_failure_callback`, `sla_miss_callback`, error swallowing, separation of concerns.

---

**Q33: Walk me through what happens when the API is down.**

> **Simple answer:** The extract task fails, tenacity retries it 3 times with exponential back-off, then Airflow retries the task 3 more times with 5-minute delays, sending a Slack alert on the final failure. The pipeline resumes automatically once the API is back and the task is cleared or the next day's run triggers.

> **Detailed answer:** The sequence: (1) `requests.get()` raises a `ConnectionError` or `Timeout`. (2) Tenacity catches it — waits 2 seconds, retries. (3) Fails again → waits 4 seconds, retries. (4) Fails a third time → tenacity gives up and re-raises the exception. (5) Airflow catches the exception and marks the task as "up_for_retry." (6) After 5 minutes, Airflow retries the task — which goes through tenacity's 3 attempts again. (7) This happens 3 times (Airflow's retry count). (8) After the third Airflow retry fails, the task is marked "failed." (9) `on_failure_callback` fires → Slack message sent with the error. (10) `transform`, `load_s3`, `load_snowflake` tasks are blocked as "upstream_failed." (11) When the API recovers, a developer clears the failed extract task in the Airflow UI → the pipeline resumes from the extract step forward without rerunning already-successful tasks.

> **Buzzwords to use:** tenacity, exponential back-off, ConnectionError, upstream_failed, task clearing, graceful degradation, partial rerun.

---

**Q34: How would you scale this pipeline if data volume increased 100x?**

> **Simple answer:** The architecture already scales — swap the JSONPlaceholder API for a high-volume source, add more Airflow worker containers for parallelism, partition S3 data by date, and Snowflake scales compute independently of storage so you just increase the warehouse size.

> **Detailed answer:** Specific changes for 100x volume: (1) Airflow: switch to `KubernetesExecutor` to spin up a fresh pod per task rather than a fixed worker pool. (2) Extract: implement true parallel extraction — split the date range into chunks and run multiple extract tasks concurrently. (3) Transform: replace Pandas with PySpark or Dask to process data in distributed chunks rather than loading everything into one machine's memory. (4) S3: already scales infinitely — no changes needed; consider adding a lifecycle policy to move old data to cheaper storage tiers (S3 Glacier). (5) Snowflake: resize the warehouse from X-Small to Medium or Large — Snowflake's billing is by compute-second so you only pay for the bigger size while it's active. (6) COPY INTO: Snowflake's COPY INTO already parallelises reading multiple Parquet files — split large files into multiple smaller ones for better parallelism. The beauty of this architecture is that S3 and Snowflake scale essentially without limit; the bottleneck would be Airflow worker capacity and transform step memory.

> **Buzzwords to use:** KubernetesExecutor, PySpark, horizontal scaling, partitioning, Snowflake warehouse sizing, S3 lifecycle policies, parallel tasks, compute/storage separation.

---

**Q35: How do you test an ETL pipeline?**

> **Simple answer:** I write unit tests that mock all external services (API, S3, Snowflake) and test each function in isolation. This means tests run in seconds without any real credentials and catch logic errors before deployment.

> **Detailed answer:** My test suite has three files covering the three layers of the pipeline. `test_extract.py` mocks `requests.get` to return controlled JSON payloads and `boto3.client` to simulate S3 responses — then asserts that the function returns the correct data shape, handles pagination, raises on HTTP errors, and skips the API call when S3 already has today's file. `test_transform.py` feeds raw JSON directly into `transform()` and asserts specific properties: nulls were dropped, duplicates were removed, column names are snake_case, audit columns are present, and errors are raised correctly on bad input. `test_load.py` mocks both boto3 and snowflake.connector and asserts they were called with the exact expected arguments — including that `COPY INTO` SQL contains the right table name and `MERGE INTO` SQL contains the correct `ON` condition. For integration testing in production, you'd add tests that run against real staging environments (separate AWS account and Snowflake environment) as part of a CI/CD pipeline.

> **Buzzwords to use:** unit testing, mocking, pytest, `unittest.mock`, integration testing, CI/CD, test coverage, staging environment, contract testing.

---

## Category 7 — Behavioral (Using This Project)

---

**Q36: What was the hardest part of building this?**

> **Simple answer:** Making the pipeline truly idempotent end-to-end — ensuring that re-running it for any date produces the exact same result in S3 and Snowflake without duplicates or data corruption.

> **Detailed answer:** The hardest design decision was the interaction between Airflow's retry mechanism and data correctness. When Airflow retries a task, it runs the entire Python function again from scratch. If the extract task partially succeeds (uploads raw JSON to S3 but crashes mid-way), the next retry would try to call the API again and re-upload. If the Snowflake load task retries after partially loading, you could get duplicate rows. I had to think through every possible mid-task failure scenario and ensure each operation was idempotent: S3 uploads check for existence first, the MERGE statement handles duplicates by design, and the Parquet filename includes the `run_id` so different retries within the same DAG run land at the same S3 path (idempotent) rather than at new paths (which would accumulate extra files). Getting every piece of this right took several design iterations.

> **Buzzwords to use:** idempotency, partial failure recovery, retry semantics, design iteration, run_id as idempotency key.

---

**Q37: What would you improve if you had more time?**

> **Simple answer:** I'd add data quality checks as a dedicated Airflow task after the load step, move secrets to AWS Secrets Manager instead of a file, add CI/CD with GitHub Actions, and add an alerting dashboard.

> **Detailed answer:** Priority improvements: (1) **Data quality task** — add a fifth Airflow task after `load_snowflake` that runs Great Expectations or dbt tests to assert row counts, null percentages, value ranges, and referential integrity. (2) **Secrets management** — replace `credentials.env` with AWS Secrets Manager or HashiCorp Vault for production. The application code already reads from environment variables so this change would be in the infrastructure only, not the application code. (3) **CI/CD** — add a GitHub Actions workflow that runs `pytest tests/ -v` on every pull request and blocks merges if tests fail. (4) **Monitoring dashboard** — build a simple dashboard in Snowflake Streamlit or Metabase showing daily row counts, pipeline durations, and failure rates over time. (5) **dbt models** — add a dbt layer on top of Snowflake to define business-logic transformations as SQL models with built-in testing, documentation, and lineage.

> **Buzzwords to use:** Great Expectations, dbt, CI/CD, GitHub Actions, AWS Secrets Manager, data quality, monitoring dashboard, infrastructure as code.

---

**Q38: How would you add a new data source to this pipeline?**

> **Simple answer:** Create a new extract function, a new transform function for that source's specific cleaning logic, and add new tasks to the existing DAG — or create a separate DAG for the new source if it has a different schedule or ownership.

> **Detailed answer:** Concretely: (1) Create `tasks/extract_users.py` with a function that calls the new API (e.g. `https://jsonplaceholder.typicode.com/users`). (2) Create `tasks/transform_users.py` with cleaning logic specific to user data (different required columns, different type coercions). (3) Add a new table in `sql/create_tables.sql` for users. (4) Either extend `etl_pipeline_dag.py` to add a parallel branch that runs independently of the posts pipeline, or create `dags/users_pipeline_dag.py` as a separate DAG with its own schedule. The configuration (S3 bucket, Snowflake credentials) is shared through `config.py` — no changes needed there. The utils modules (`s3_utils.py`, `snowflake_utils.py`) are generic and reusable. This modularity — where business logic is in `tasks/` and infrastructure is in `utils/` — is the key architectural decision that makes adding sources straightforward.

> **Buzzwords to use:** modularity, separation of concerns, reusable utilities, parallel DAG branches, fan-out pattern, task group.

---

**Q39: How did you ensure data quality?**

> **Simple answer:** I validate required columns exist before transforming, drop nulls and deduplicate in the transform step, use type coercion to enforce correct data types, and add audit columns that create a traceable record of every row's origin.

> **Detailed answer:** Data quality was addressed at multiple stages. At ingest: we check that the API response contains all required fields (`userId`, `id`, `title`, `body`) before doing anything else — a missing field raises a `ValueError` immediately. At transformation: `dropna()` removes incomplete records, `drop_duplicates(subset=['id'])` enforces primary key uniqueness, `astype()` enforces integer types for `id` and `user_id`, and `str.strip()` removes accidental whitespace from text fields. At load: the Snowflake table has `NOT NULL` constraints on all columns, so the database itself would reject any row that somehow passed through with a null. The `pipeline_run_id` column lets you query Snowflake to see exactly which run loaded each row, making data quality incidents traceable to a specific pipeline execution. In a production setup, I'd add a dedicated data quality task using Great Expectations with assertions on row counts, value distributions, and business rules.

> **Buzzwords to use:** schema validation, fail-fast, NOT NULL constraints, data profiling, Great Expectations, data lineage, audit columns, defence in depth.

---

**Q40: What did you learn from building this?**

> **Simple answer:** I learned how all the pieces of a production data stack fit together — not just the individual tools but the design patterns (idempotency, retry logic, audit columns, separation of concerns) that make a pipeline reliable enough to run unattended every day.

> **Detailed answer:** Before this project, I understood each tool in isolation. Building this end-to-end taught me: (1) Idempotency is not optional in data engineering — without it, every retry creates a data quality incident. (2) The extract step is almost always the most fragile because it depends on external systems you don't control. Defensive coding (tenacity retries, timeouts, S3 caching) is essential. (3) The separation of raw storage (S3) and query storage (Snowflake) is worth the extra step — the ability to reprocess raw data without re-fetching APIs has practical value. (4) Docker makes "it works on my machine" a solved problem — if it runs locally, it runs in production. (5) Designing tests first forced me to think about what each function's contract actually was — what inputs and outputs are expected — which led to cleaner function boundaries. (6) Operational concerns (alerting, logging, idempotency) take as much thought as the core logic — a pipeline nobody knows is broken isn't production-ready.

> **Buzzwords to use:** production readiness, idempotency by design, defensive coding, separation of concerns, test-driven thinking, operational maturity.

---

## Quick Revision — 1-Line Answers to All 40 Questions

*Read through these 24 hours before an interview for a fast mental refresh.*

| # | Question | One-line answer |
|---|---|---|
| 1 | Walk me through this project | API → Pandas clean → S3 Parquet → Snowflake MERGE, orchestrated by Airflow, Slack alerts on every outcome |
| 2 | Why a pipeline not a script? | Scripts have no scheduling, retries, dependency management, or alerting — Airflow gives all four out of the box |
| 3 | What data does this process? | 100 JSON post records from JSONPlaceholder API — userId, id, title, body |
| 4 | How long does it run? | 30–60 seconds end-to-end; 30-min timeout and 2-hour SLA per task |
| 5 | Why S3 as intermediate layer? | Decouples extract from load, enables reprocessing, is cheaper than Snowflake storage, and COPY INTO is optimised for it |
| 6 | What is idempotency and how? | Running twice = same result — achieved via S3 HEAD check before upload and MERGE instead of INSERT in Snowflake |
| 7 | What is fault-tolerant? | Retries at three levels (tenacity, Airflow tasks, boto3 adaptive), idempotent operations, and Slack alerts on failure |
| 8 | How handle late data? | `catchup=True` auto-backfills missed days; backfill script handles manual historical reprocessing |
| 9 | What is backfill? | Running the pipeline for past dates it missed — like catching up on homework |
| 10 | How reduce failure rate 30%? | Tenacity retries + Airflow retries for transient errors; schema validation + idempotency to prevent data quality failures needing manual fixing |
| 11 | What is a DAG? | A set of tasks with defined execution order — mine is extract → transform → load_s3 → load_snowflake, runs daily |
| 12 | DAG vs task? | DAG is the whole pipeline container + schedule; a task is one step inside it |
| 13 | What are retries? | `retries=3`, `retry_delay=5min` in default_args — Airflow re-runs a failed task up to 3 times before alerting |
| 14 | What is SLA in Airflow? | A time limit per task — if it hasn't finished within 2 hours, `sla_miss_callback` sends a Slack warning |
| 15 | CeleryExecutor vs Local? | Celery = distributed workers via Redis queue (scales); Local = tasks run as processes on the scheduler machine (simple) |
| 16 | What is catchup=True? | Airflow creates runs for all missed dates since start_date — essential for historical completeness |
| 17 | How trigger DAG manually? | UI trigger button, `airflow dags trigger` CLI, or Airflow REST API POST to `/api/v1/dags/{id}/dagRuns` |
| 18 | What happens on task failure? | up_for_retry → retry 3x with 5-min gaps → final failure → on_failure_callback → Slack alert → downstream tasks blocked |
| 19 | Data lake vs database? | Lake = any format, schema-on-read, cheap, no SQL; Warehouse = structured tables, schema-on-write, fast SQL queries |
| 20 | How does COPY INTO work? | Bulk-reads Parquet file from S3 external stage into a Snowflake table in one parallel operation |
| 21 | MERGE vs INSERT? | MERGE = update if exists, insert if new — INSERT alone creates duplicates on rerun |
| 22 | What is a Snowflake stage? | A named pointer to an S3 path with credentials — used as the source for COPY INTO |
| 23 | How secure AWS credentials? | All in credentials.env, read as env vars at runtime — never hardcoded, never committed to Git |
| 24 | What is IAM? | AWS permission system — each user/role has only the minimum permissions needed (least privilege) |
| 25 | Data lake vs data warehouse? | Lake = raw files, any format, cheap storage; Warehouse = structured SQL tables optimised for analytics |
| 26 | Why Parquet not CSV? | Columnar storage + compression = 5–10x smaller, 10–100x faster for analytical reads; also stores schema metadata |
| 27 | What is Pandas? | Python library for in-memory table processing — I used it to drop nulls, deduplicate, rename columns, add audit cols |
| 28 | What is schema validation? | Checking required columns exist before processing — raises a clear error early instead of a cryptic crash later |
| 29 | What are audit columns? | `ingested_at` (when loaded) and `pipeline_run_id` (which run) — added to every row for traceability and debugging |
| 30 | Batch vs streaming? | Batch = scheduled chunks (daily); Streaming = process each event as it arrives (milliseconds); batch is simpler and cheaper |
| 31 | How monitor in production? | Airflow UI for task logs, Slack for push alerts, SQL queries in Snowflake to verify row counts and data freshness |
| 32 | How Slack alerting works? | Airflow callbacks call my function → `requests.post(SLACK_WEBHOOK_URL, json=payload)` — error is swallowed so Slack never breaks the pipeline |
| 33 | What if API is down? | Tenacity retries 3x → Airflow retries 3x with 5-min gaps → final fail → Slack alert → task clears and resumes when API recovers |
| 34 | How scale 100x? | KubernetesExecutor for dynamic worker pods, PySpark for distributed transforms, larger Snowflake warehouse, S3 already infinite |
| 35 | How test an ETL pipeline? | Mock all external services with unittest.mock, test each function in isolation — runs in seconds with no credentials |
| 36 | Hardest part? | Making the full pipeline idempotent — ensuring every retry produces the same correct result with no duplicates |
| 37 | What would you improve? | Great Expectations data quality task, AWS Secrets Manager, CI/CD with GitHub Actions, dbt models |
| 38 | How add a new data source? | New extract + transform files in `tasks/`, new Snowflake table in SQL, new tasks in the DAG (or a new DAG for different schedule) |
| 39 | How ensure data quality? | Required column validation at start of transform, dropna + dedup, type coercion, NOT NULL DB constraints, audit columns for traceability |
| 40 | What did you learn? | Idempotency is non-negotiable; operational concerns (alerting, retries, audit) take as much design as core logic; Docker eliminates environment drift |
