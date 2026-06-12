# Running This Project — Complete Beginner Guide

This guide assumes you have never used Docker or a terminal before. Every step is explained in full.

---

## Prerequisites (What You Need Installed)

You only need to install **two things** on your computer. Everything else (Python, Airflow, PostgreSQL, Redis) runs automatically inside Docker.

### 1. Docker Desktop
**What it is:** Software that creates isolated mini-computers (called "containers") on your machine. This project runs Airflow, a database, a message queue, and a worker — all inside Docker — so you don't have to install any of them manually.

**Download:** https://www.docker.com/products/docker-desktop

- Windows: download the `.exe` installer and run it. Restart your computer when prompted.
- Mac: download the `.dmg`, drag Docker to Applications, and open it.
- After install: look for the Docker whale icon in your taskbar/menu bar. Wait until it stops animating and shows "Docker Desktop is running" before continuing.

### 2. Git (optional — only if you're cloning from GitHub)
**What it is:** A tool for downloading and tracking code from GitHub.

**Download:** https://git-scm.com/downloads

If you already have the project folder on your computer, you don't need Git.

### 3. A Code Editor
**Recommended:** VS Code — https://code.visualstudio.com/

You'll need this to open and edit `credentials.env`. Any plain text editor works (Notepad on Windows, TextEdit on Mac) but VS Code is more comfortable.

### That's it.
You do not need to install Python, Airflow, PostgreSQL, Redis, or any Python package. Docker handles all of that.

---

## Step-by-Step Setup

### Step 1 — Get the Project on Your Computer

If you received the project as a ZIP file:
1. Unzip it to a location you can find easily, e.g. `C:\Projects\etl_pipeline` on Windows or `~/projects/etl_pipeline` on Mac.

If you're cloning from GitHub:
```bash
git clone https://github.com/your-username/etl_pipeline.git
cd etl_pipeline
```

---

### Step 2 — Open a Terminal and Navigate to the Project

A **terminal** (also called Command Prompt, PowerShell, or Shell) is a text-based window where you type commands. It's how you run programs without clicking buttons.

**On Windows:**
- Press `Windows + R`, type `powershell`, press Enter.
- Or: open VS Code → Terminal menu → New Terminal.

**On Mac:**
- Press `Cmd + Space`, type `terminal`, press Enter.

**The `cd` command** means "change directory" — it moves you into a folder.

```bash
# Replace this path with wherever you unzipped/cloned the project
cd C:\Projects\etl_pipeline        # Windows example
cd ~/projects/etl_pipeline          # Mac/Linux example
```

To check you're in the right place, type `ls` (Mac/Linux) or `dir` (Windows) and press Enter. You should see files like `credentials.env`, `README.md`, `requirements.txt`.

---

### Step 3 — Fill in credentials.env

This is the most important setup step. Open the file `credentials.env` in your code editor.

The file is divided into sections. Here's where to get each value:

---

#### AWS Section
You need a free AWS account to get these.

1. Go to https://aws.amazon.com/ → click "Create a Free Account"
2. Fill in your details (credit card required for verification, but the free tier won't charge you for this usage)
3. Once logged in, go to the **IAM** (Identity and Access Management) service — search for "IAM" in the top search bar
4. Click **Users** → **Create User** → give it a name like `etl-pipeline-user`
5. On the permissions page, choose "Attach policies directly" → search for and select **AmazonS3FullAccess** → click Next → Create User
6. Click the user you just created → go to the **Security credentials** tab → click **Create access key**
7. Choose "Application running outside AWS" → Next → Create access key
8. Copy the **Access key ID** and **Secret access key** into `credentials.env`

For the S3 bucket:
1. Go to the **S3** service in AWS → click **Create bucket**
2. Give it a globally unique name (e.g. `my-etl-pipeline-data-2024`) — bucket names must be unique worldwide
3. Choose your region (use the same one as `AWS_REGION` in credentials.env, default is `ap-south-1`)
4. Leave all other settings as default → Create bucket
5. Paste the bucket name into `S3_BUCKET_NAME` in credentials.env

---

#### Snowflake Section
You need a free Snowflake trial account.

1. Go to https://signup.snowflake.com/ and create a free 30-day trial account
2. Choose **Standard** edition and the **AWS** cloud provider (pick the region closest to you)
3. After signing in, find your **Account Identifier** in the top-left corner of the Snowflake UI (it looks like `abc12345.ap-southeast-1`) → paste into `SNOWFLAKE_ACCOUNT`
4. Your `SNOWFLAKE_USER` is the username you created when signing up
5. Your `SNOWFLAKE_PASSWORD` is that same password

For the warehouse, database, and schema:
1. In Snowflake, go to **Admin → Warehouses → + Warehouse** → name it `ETL_WH` → Create
2. Go to **Data → Databases → + Database** → name it `ETL_DB` → Create
3. Click into `ETL_DB` → **+ Schema** → name it `ETL_SCHEMA` → Create
4. These names are already pre-filled in credentials.env — only change them if you used different names

---

#### Slack Section
You need to create a Slack app to get a Webhook URL.

1. Go to https://api.slack.com/apps → click **Create New App** → choose "From scratch"
2. Give it a name like `ETL Pipeline Bot` and select your Slack workspace → Create
3. In the left sidebar, click **Incoming Webhooks** → toggle it to **On**
4. Scroll down and click **Add New Webhook to Workspace**
5. Choose the channel you want alerts posted to (e.g. `#etl-alerts`) → Allow
6. Copy the **Webhook URL** (starts with `https://hooks.slack.com/services/...`) → paste into `SLACK_WEBHOOK_URL`

---

#### Airflow Section
**Leave all Airflow values exactly as they are.** They are pre-configured to work with the Docker setup and don't need to be changed.

---

### Step 4 — Run the Snowflake SQL Setup (Once)

Before the pipeline can load data into Snowflake, you need to create the tables and stage it will use.

1. Log into Snowflake → click **Worksheets** in the left sidebar → click **+** to open a new worksheet
2. Open the file `sql/create_tables.sql` from this project in your code editor
3. **In that file**, replace the three placeholders:
   - `<YOUR_S3_BUCKET_NAME>` → your actual S3 bucket name
   - `<YOUR_AWS_ACCESS_KEY>` → your AWS Access Key ID
   - `<YOUR_AWS_SECRET_KEY>` → your AWS Secret Access Key
4. Paste the entire modified SQL into the Snowflake worksheet
5. Click **Run All** (the play button, or Ctrl+Enter)

You should see output showing that `POSTS`, `POSTS_STAGING`, and `ETL_STAGE` were created successfully.

---

### Step 5 — Start the Pipeline

Make sure Docker Desktop is open and running (check for the whale icon in your taskbar showing "Docker Desktop is running").

In your terminal, navigate to the `docker` subfolder and start everything:

```bash
cd docker
docker-compose up --build
```

**What this command does:**
- `--build` — builds the custom Docker image for Airflow (installs all Python packages from `requirements.txt`)
- `docker-compose up` — starts all five services: the Airflow webserver, the Airflow scheduler, the Airflow worker, a PostgreSQL database (stores Airflow's own data), and a Redis server (the task queue between scheduler and worker)

This will take **3–5 minutes** the first time because Docker needs to download the base images (~1 GB total) and install Python packages.

**What healthy logs look like:**
```
etl_pipeline-airflow-webserver-1  | [2024-01-15 00:00:01] INFO  airflow.webserver ... Running on http://0.0.0.0:8080
etl_pipeline-airflow-scheduler-1  | [2024-01-15 00:00:05] INFO  dag_processor_manager | Processing dags
etl_pipeline-postgres-1           | ... database system is ready to accept connections
etl_pipeline-redis-1              | * Ready to accept connections
```

**What error logs look like (and what they mean):**
```
# This means Docker can't reach the database yet — just wait 30 more seconds
etl_pipeline-airflow-scheduler-1 | FATAL: the database system is starting up
# This means a Python package failed to install — check requirements.txt
ERROR: Could not find a version that satisfies the requirement ...
```

Leave this terminal window open while using the project. Press `Ctrl + C` to stop all services when you're done.

---

### Step 6 — Open the Airflow UI

Open your web browser and go to:

```
http://localhost:8080
```

`localhost` means "this computer" — port `8080` is where the Airflow web interface is listening.

**Login:**
- Username: `airflow`
- Password: `airflow`

You'll see the Airflow dashboard showing a list of DAGs.

---

### Step 7 — Enable the DAG

1. Find the row labelled **`automated_etl_pipeline`** in the DAG list
2. On the far left of that row, there is a grey toggle switch — click it to turn it **blue/on**
3. The DAG will immediately start running for today's date (and back-fill all past days since January 1, 2024 if `catchup=True` is active)

---

### Step 8 — Watch It Run

Click on the DAG name `automated_etl_pipeline` to open the detail view. Click the **Graph** tab to see the visual representation of the pipeline.

**What each colour means:**

| Colour | Meaning |
|---|---|
| **Dark Green** | Task completed successfully |
| **Light Green / Running** | Task is currently executing |
| **Red** | Task failed (click it → View Log to see why) |
| **Yellow / Queued** | Task is waiting to be picked up by a worker |
| **Orange** | Task is being retried after a failure |
| **Grey** | Task hasn't started yet |

Click any coloured block → click **View Log** to see the full output of that task, including any error messages.

---

## How to Know It Worked

After the pipeline finishes (all blocks turn dark green), verify the results in three places:

### Check Airflow UI
The run should show all four tasks as dark green: `extract → transform → load_s3 → load_snowflake`.

### Check S3
1. Go to the AWS S3 Console → click your bucket
2. Navigate to `data/` → the year folder → month → day
3. You should see a `.parquet` file named with the pipeline's run ID
4. You should also see `raw/` → same date path → `posts.json` (the raw archive)

### Check Snowflake
In a Snowflake worksheet, run:
```sql
SELECT COUNT(*) FROM ETL_DB.ETL_SCHEMA.POSTS;
-- Should return 100 (the number of posts from the API)

SELECT * FROM ETL_DB.ETL_SCHEMA.POSTS ORDER BY ingested_at DESC LIMIT 5;
-- Should show the most recently loaded rows with ingested_at and pipeline_run_id columns
```

### Check Slack
In the Slack channel you connected the webhook to, you should see a green "Pipeline Succeeded" message that includes the DAG name, run ID, and execution date.

---

## Common Errors and Fixes

| Error message | What it means in plain English | How to fix it |
|---|---|---|
| `Missing env var: AWS_ACCESS_KEY_ID — check credentials.env` | The pipeline tried to read an AWS credential but the value is still the placeholder | Open `credentials.env`, find `AWS_ACCESS_KEY_ID`, replace `YOUR_AWS_ACCESS_KEY_HERE` with your real key |
| `Error response from daemon: Cannot connect to the Docker daemon` | Docker Desktop is not running | Open Docker Desktop and wait for the whale icon to stop animating |
| `Error starting userland proxy: listen tcp 0.0.0.0:8080: bind: address already in use` | Something else is already using port 8080 on your computer (another web server, another Airflow instance) | Stop the other application, or change the port in `docker-compose.yml` from `8080:8080` to `8081:8080`, then access the UI at `localhost:8081` |
| `250001 (08001): Failed to connect to DB: ...` (Snowflake error) | Snowflake rejected the connection — wrong account identifier, username, or password | Double-check `SNOWFLAKE_ACCOUNT`, `SNOWFLAKE_USER`, and `SNOWFLAKE_PASSWORD` in credentials.env. Account identifier must look like `abc12345.ap-southeast-1` |
| `An error occurred (AccessDenied) when calling the PutObject operation` | The AWS user doesn't have permission to write to S3 | Go to AWS IAM → your user → Permissions → confirm `AmazonS3FullAccess` is attached. Also confirm the bucket name in credentials.env is spelled exactly right |
| `DAG automated_etl_pipeline not found` | Airflow hasn't finished scanning the DAG file yet | Wait 30 seconds and refresh the page. If still missing, check the scheduler logs for Python syntax errors in `dags/etl_pipeline_dag.py` |
| `No module named 'tasks'` | The Python path inside Docker isn't set correctly | Confirm `PYTHONPATH: /opt/airflow` is in the `environment:` section of `docker-compose.yml` and that the volumes are mounted correctly |

---

## How to Run Tests

The tests don't need any real credentials — all external services (AWS, Snowflake, Slack) are simulated (mocked).

```bash
# Navigate to the project root (not the docker folder)
cd etl_pipeline

# Install dependencies locally (one-time setup)
pip install -r requirements.txt

# Run all tests
pytest tests/ -v
```

**What each test file checks:**

| Test file | What it tests |
|---|---|
| `tests/test_extract.py` | That `extract()` returns the correct data from a simulated API, handles pagination, retries on failure, and skips the API call when data already exists in S3 |
| `tests/test_transform.py` | That `transform()` drops null rows, removes duplicates, renames columns to snake_case, and adds `ingested_at` and `pipeline_run_id` columns |
| `tests/test_load.py` | That the S3 upload functions call `boto3` with the correct arguments, and that Snowflake functions execute the correct `COPY INTO` and `MERGE` SQL |

**What "PASSED" vs "FAILED" means:**
- `PASSED` — the code behaved exactly as expected. Good.
- `FAILED` — the code did something unexpected. Read the output below the test name to see what was expected vs what actually happened.
- `ERROR` — the test itself crashed before it could run (usually a missing import or syntax error in the file being tested).

Aim for all tests to show `PASSED`. A successful run looks like:
```
tests/test_extract.py::TestExtract::test_returns_list_of_records         PASSED
tests/test_extract.py::TestExtract::test_pagination_accumulates_records  PASSED
...
========================= 20 passed in 1.45s =========================
```

---

## How to Backfill (Run for Past Dates)

**What backfill means:**
Running the pipeline for dates in the past that it missed — like catching up on missed homework. For example, if you started the pipeline on January 15, 2024 but want data for all of January, you backfill January 1–14.

The `catchup=True` setting in the DAG means Airflow will automatically backfill all past dates since the DAG's start date (2024-01-01) when you first enable it. But if you need to manually trigger a specific date range:

```bash
# Make the script executable (Mac/Linux only)
chmod +x scripts/backfill.sh

# Run backfill for a date range
./scripts/backfill.sh 2024-01-01 2024-01-31
```

On Windows PowerShell, run the command directly (bash scripts need WSL or Git Bash):
```bash
# In Git Bash or WSL on Windows:
bash scripts/backfill.sh 2024-01-01 2024-01-31
```

Or trigger manually from the Airflow UI:
1. Go to `http://localhost:8080`
2. Click on `automated_etl_pipeline`
3. Click the **Trigger DAG** button (play icon with a wrench)
4. Set the logical date (execution date) you want to reprocess
5. Click Trigger

---

## Stopping the Project

To stop all services:
```bash
# Press Ctrl+C in the terminal where docker-compose is running
# Then clean up the containers:
docker-compose down
```

To stop and also delete all stored data (Airflow logs, PostgreSQL data):
```bash
docker-compose down --volumes
```

**Warning:** `--volumes` deletes the Airflow run history. Only use it if you want a completely fresh start.
