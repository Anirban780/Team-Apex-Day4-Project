import time
import json
import io
import re
import boto3
import pandas as pd
import streamlit as st

# ─────────────────────────────────────────────
# CONSTANTS
# ─────────────────────────────────────────────
BUCKET        = "sigma-apex-bucket-4291"
GLUE_JOB      = "sigma-apex-etl"
ATHENA_DB     = "sigma_apex_db_1"
TABLE_ORDERS  = "sigma_apex_orders"
TABLE_CUST    = "sigma_apex_customers"
TABLE_PROD    = "sigma_apex_products"
GLUE_ROLE     = "SigmaGlueServiceRole"
REGION        = "us-east-1"
BEDROCK_MODEL = "us.amazon.nova-lite-v1:0"
ACCENT        = "#FF006E"

DAY_MAP = {
    "Day 1 — 2026-05-01": ("2026-05-01", "orders_day1.csv"),
    "Day 2 — 2026-05-02": ("2026-05-02", "orders_day2.csv"),
    "Day 3 — 2026-05-03": ("2026-05-03", "orders_day3.csv"),
    "Day 4 — 2026-05-04": ("2026-05-04", "orders_day4.csv"),
    "Day 5 — 2026-05-05": ("2026-05-05", "orders_day5.csv"),
}

QUICK_QUESTIONS = [
    "Top 5 cities by revenue",
    "Daily order trend",
    "High value orders per day",
    "Top 3 payment methods by order count",
    "Average order amount by city",
]

# ─────────────────────────────────────────────
# PAGE CONFIG + CSS
# ─────────────────────────────────────────────
st.set_page_config(page_title="Sigma SigmaPay Dashboard", layout="wide")

st.markdown(f"""
<style>
@import url('https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700;800;900&display=swap');

html, body, [class*="css"] {{
    font-family: 'Inter', sans-serif;
    font-size: 16px;
}}

/* ── Accent colour overrides ── */
h1, h2, h3 {{
    color: {ACCENT} !important;
    font-weight: 800 !important;
    letter-spacing: -0.5px;
}}

/* Tabs styling */
.stTabs [data-baseweb="tab-list"] {{
    gap: 8px;
    background: rgba(255,0,110,0.06);
    border-radius: 12px;
    padding: 6px;
}}
.stTabs [data-baseweb="tab"] {{
    border-radius: 8px;
    font-weight: 600;
    font-size: 15px;
    padding: 10px 20px;
}}
.stTabs [aria-selected="true"] {{
    background: {ACCENT} !important;
    color: white !important;
    border-radius: 8px;
    box-shadow: 0 4px 14px rgba(255,0,110,0.35);
}}

/* Metric cards */
[data-testid="stMetric"] {{
    background: linear-gradient(135deg, rgba(255,0,110,0.08) 0%, rgba(255,0,110,0.02) 100%);
    border: 1px solid rgba(255,0,110,0.15);
    border-radius: 14px;
    padding: 18px 22px;
    box-shadow: 0 2px 12px rgba(0,0,0,0.08);
}}
[data-testid="stMetricLabel"] {{
    color: {ACCENT} !important;
    font-weight: 700 !important;
    font-size: 14px !important;
    text-transform: uppercase;
    letter-spacing: 0.5px;
}}
[data-testid="stMetricValue"] {{
    font-size: 28px !important;
    font-weight: 800 !important;
}}

/* Buttons */
.stButton > button {{
    background: linear-gradient(135deg, {ACCENT} 0%, #d4005c 100%) !important;
    color: white !important;
    border: none !important;
    border-radius: 10px !important;
    font-weight: 700 !important;
    font-size: 15px !important;
    padding: 10px 28px !important;
    box-shadow: 0 4px 16px rgba(255,0,110,0.3) !important;
    transition: all 0.3s ease !important;
}}
.stButton > button:hover {{
    transform: translateY(-2px) !important;
    box-shadow: 0 6px 24px rgba(255,0,110,0.45) !important;
}}

/* Success / error / warning boxes */
.stSuccess {{ border-left: 4px solid {ACCENT} !important; }}
.stWarning {{ border-left: 4px solid #F4A261 !important; }}
.stError   {{ border-left: 4px solid #E63946 !important; }}

/* Dataframe styling */
[data-testid="stDataFrame"] {{
    border-radius: 12px;
    overflow: hidden;
    border: 1px solid rgba(255,0,110,0.12);
}}

/* Hero banner */
.hero-banner {{
    background: linear-gradient(135deg, {ACCENT} 0%, #9b0046 60%, #4a0022 100%);
    padding: 32px 40px;
    border-radius: 18px;
    margin-bottom: 28px;
    box-shadow: 0 8px 32px rgba(255,0,110,0.25);
}}
.hero-banner h1 {{
    color: white !important;
    font-size: 2.2rem !important;
    margin: 0 !important;
}}
.hero-banner p {{
    color: rgba(255,255,255,0.85);
    font-size: 1.1rem;
    margin: 8px 0 0 0;
}}

/* Step status cards */
.step-card {{
    background: rgba(255,255,255,0.04);
    border: 1px solid rgba(255,0,110,0.1);
    border-radius: 10px;
    padding: 12px 18px;
    margin: 6px 0;
    font-size: 15px;
}}
</style>
""", unsafe_allow_html=True)

# Hero banner
st.markdown("""
<div class="hero-banner">
    <h1>⚡ Sigma SigmaPay — AI Pipeline Dashboard</h1>
    <p>Fintech · Payment Transactions · Real-time Data Quality & Insights</p>
</div>
""", unsafe_allow_html=True)

# ─────────────────────────────────────────────
# AWS CLIENTS
# ─────────────────────────────────────────────
@st.cache_resource
def get_clients():
    return {
        "s3":       boto3.client("s3",               region_name=REGION),
        "glue":     boto3.client("glue",             region_name=REGION),
        "athena":   boto3.client("athena",           region_name=REGION),
        "bedrock":  boto3.client("bedrock-runtime",  region_name=REGION),
    }

clients = get_clients()
s3      = clients["s3"]
glue    = clients["glue"]
athena  = clients["athena"]
bedrock = clients["bedrock"]


# ─────────────────────────────────────────────
# HELPERS
# ─────────────────────────────────────────────
def call_bedrock(prompt: str) -> str:
    response = bedrock.converse(
        modelId=BEDROCK_MODEL,
        messages=[{"role": "user", "content": [{"text": prompt}]}],
        inferenceConfig={"maxTokens": 500, "temperature": 0.0},
    )
    return response["output"]["message"]["content"][0]["text"].strip()


def run_athena(sql: str, database: str = ATHENA_DB) -> pd.DataFrame:
    execution = athena.start_query_execution(
        QueryString=sql,
        QueryExecutionContext={"Database": database},
        ResultConfiguration={"OutputLocation": f"s3://{BUCKET}/athena-results/"},
    )
    eid = execution["QueryExecutionId"]
    while True:
        status = athena.get_query_execution(QueryExecutionId=eid)
        state  = status["QueryExecution"]["Status"]["State"]
        if state in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        time.sleep(2)
    if state != "SUCCEEDED":
        reason = status["QueryExecution"]["Status"].get("StateChangeReason", "Unknown error")
        st.error(f"Athena query failed: {reason}")
        return pd.DataFrame()
    results = athena.get_query_results(QueryExecutionId=eid)
    cols = [c["Label"] for c in results["ResultSet"]["ResultSetMetadata"]["ColumnInfo"]]
    # DDL statements (MSCK REPAIR, CREATE, DROP) return data but 0 columns — skip
    if not cols:
        return pd.DataFrame()
    
    all_rows = results["ResultSet"]["Rows"]
    # Unconditionally skip header row for SELECT queries, else detect dynamically for SHOW/DESCRIBE
    if sql.strip().upper().startswith("SELECT") and all_rows:
        all_rows = all_rows[1:]
    elif all_rows and [f.get("VarCharValue", "") for f in all_rows[0]["Data"]] == cols:
        all_rows = all_rows[1:]
        
    data = [[field.get("VarCharValue", "") for field in row["Data"]] for row in all_rows]
    return pd.DataFrame(data, columns=cols)


def format_inr(x):
    """Format a value as Indian Rupees with comma separation, no decimals."""
    try:
        return f"₹{int(round(float(x))):,}"
    except (ValueError, TypeError):
        return x


# ─────────────────────────────────────────────
# TABS
# ─────────────────────────────────────────────
tab1, tab2, tab3, tab4 = st.tabs([
    "🔧 Setup Pipeline",
    "📦 Daily Load",
    "🔍 Ask Your Data",
    "📊 Pipeline Health",
])

# ═════════════════════════════════════════════
# TAB 1 — Setup Pipeline
# ═════════════════════════════════════════════
with tab1:
    st.header("🔧 Sigma SigmaPay — Pipeline Setup")
    st.markdown("Deploy all AWS resources (S3, Glue, Athena) with a single click.")
    if st.button("🚀 Deploy Pipeline", key="deploy_btn"):
        steps = {}

        # Step 1 — S3 bucket
        with st.spinner("Step 1/8 — Creating S3 bucket…"):
            try:
                s3.create_bucket(Bucket=BUCKET)
                steps["1 · S3 Bucket"] = "✅"
            except s3.exceptions.BucketAlreadyOwnedByYou:
                steps["1 · S3 Bucket"] = "✅ (already exists)"
            except Exception as e:
                steps["1 · S3 Bucket"] = f"❌ {e}"

        # Step 2 — Upload Glue script
        with st.spinner("Step 2/8 — Uploading Glue script…"):
            try:
                with open("glue_scripts/etl.py", "rb") as f:
                    s3.put_object(Bucket=BUCKET, Key="glue-scripts/etl.py", Body=f.read())
                steps["2 · Glue Script Upload"] = "✅"
            except Exception as e:
                steps["2 · Glue Script Upload"] = f"❌ {e}"

        # Step 3 — Upload reference data
        with st.spinner("Step 3/8 — Uploading reference data…"):
            try:
                for fname in ["customers.csv", "products.csv"]:
                    with open(f"data/{fname}", "rb") as f:
                        body = f.read()
                    # Upload to raw/
                    s3.put_object(Bucket=BUCKET, Key=f"raw/{fname}", Body=body)
                    # Upload to processed/ for Athena
                    folder = fname.replace(".csv", "")
                    s3.put_object(Bucket=BUCKET, Key=f"processed/{folder}/{fname}", Body=body)
                steps["3 · Reference Data"] = "✅"
            except Exception as e:
                steps["3 · Reference Data"] = f"❌ {e}"

        # Step 4 — Create Glue job
        with st.spinner("Step 4/8 — Creating Glue job…"):
            try:
                if GLUE_JOB in glue.list_jobs()["JobNames"]:
                    glue.delete_job(JobName=GLUE_JOB)
                glue.create_job(
                    Name=GLUE_JOB,
                    Role=GLUE_ROLE,
                    Command={
                        "Name": "pythonshell",
                        "ScriptLocation": f"s3://{BUCKET}/glue-scripts/etl.py",
                        "PythonVersion": "3.9",
                    },
                    GlueVersion="1.0",
                    MaxCapacity=0.0625,
                    MaxRetries=0,
                    Timeout=10,
                    ExecutionProperty={"MaxConcurrentRuns": 5},
                    DefaultArguments={"--additional-python-modules": "pandas"},
                )
                steps["4 · Glue Job"] = "✅"
            except Exception as e:
                steps["4 · Glue Job"] = f"❌ {e}"

        # Step 5 — Athena database
        with st.spinner("Step 5/8 — Creating Athena database…"):
            try:
                run_athena(f"CREATE DATABASE IF NOT EXISTS {ATHENA_DB}", database="default")
                steps["5 · Athena Database"] = "✅"
            except Exception as e:
                steps["5 · Athena Database"] = f"❌ {e}"

        # Step 6 — Orders table
        with st.spinner("Step 6/8 — Creating orders table…"):
            try:
                run_athena(f"""
                    CREATE EXTERNAL TABLE IF NOT EXISTS {ATHENA_DB}.{TABLE_ORDERS} (
                        order_id STRING, customer_id STRING, product_id STRING,
                        quantity INT, amount DOUBLE, status STRING,
                        payment_method STRING, city STRING, created_at STRING,
                        processed_at STRING, is_high_value STRING
                    )
                    PARTITIONED BY (date STRING)
                    ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
                    STORED AS TEXTFILE
                    LOCATION 's3://{BUCKET}/processed/orders/'
                    TBLPROPERTIES ('skip.header.line.count'='1')
                """)
                steps["6 · Orders Table"] = "✅"
            except Exception as e:
                steps["6 · Orders Table"] = f"❌ {e}"

        # Step 7 — Customers table
        with st.spinner("Step 7/8 — Creating customers table…"):
            try:
                run_athena(f"DROP TABLE IF EXISTS {ATHENA_DB}.{TABLE_CUST}")
                run_athena(f"""
                    CREATE EXTERNAL TABLE {ATHENA_DB}.{TABLE_CUST} (
                        customer_id STRING, name STRING, email STRING, phone STRING,
                        city STRING, tier STRING, signup_date STRING
                    )
                    ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
                    STORED AS TEXTFILE
                    LOCATION 's3://{BUCKET}/processed/customers/'
                    TBLPROPERTIES ('skip.header.line.count'='1')
                """)
                steps["7 · Customers Table"] = "✅"
            except Exception as e:
                steps["7 · Customers Table"] = f"❌ {e}"

        # Step 8 — Products table
        with st.spinner("Step 8/8 — Creating products table…"):
            try:
                run_athena(f"DROP TABLE IF EXISTS {ATHENA_DB}.{TABLE_PROD}")
                run_athena(f"""
                    CREATE EXTERNAL TABLE {ATHENA_DB}.{TABLE_PROD} (
                        product_id STRING, name STRING, category STRING,
                        price DOUBLE, stock_quantity INT, is_active STRING
                    )
                    ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
                    STORED AS TEXTFILE
                    LOCATION 's3://{BUCKET}/processed/products/'
                    TBLPROPERTIES ('skip.header.line.count'='1')
                """)
                steps["8 · Products Table"] = "✅"
            except Exception as e:
                steps["8 · Products Table"] = f"❌ {e}"

        # Show results
        st.markdown("### Deployment Results")
        for step, status in steps.items():
            icon = "✅" if "✅" in status else "❌"
            st.markdown(f'<div class="step-card">{icon} &nbsp; <strong>{step}</strong> — {status}</div>', unsafe_allow_html=True)

        if all("✅" in v for v in steps.values()):
            st.success("🎉 Pipeline deployed successfully! Head to **Daily Load** to start processing data.")
        else:
            st.error("Some steps failed. Review the errors above and retry.")


# ═════════════════════════════════════════════
# TAB 2 — Daily Load
# ═════════════════════════════════════════════
with tab2:
    st.header("📦 Daily Load — Run ETL Jobs")

    selected_day = st.selectbox("Select a day to load:", list(DAY_MAP.keys()), key="day_select")
    date_part, local_file = DAY_MAP[selected_day]

    if st.button(f"▶️ Run ETL for {selected_day}", key="run_etl_btn"):
        # Upload raw file
        with st.spinner("Uploading raw orders file…"):
            try:
                with open(f"data/{local_file}", "rb") as f:
                    s3.put_object(
                        Bucket=BUCKET,
                        Key=f"raw/orders/date={date_part}/orders.csv",
                        Body=f.read(),
                    )
                st.success(f"✅ Uploaded {local_file} → raw/orders/date={date_part}/")
            except Exception as e:
                st.error(f"❌ Upload failed: {e}")
                st.stop()

        # Trigger Glue job
        with st.spinner("Triggering Glue ETL job…"):
            try:
                run_resp = glue.start_job_run(
                    JobName=GLUE_JOB,
                    Arguments={
                        "--job_type": "orders",
                        "--bucket_name": BUCKET,
                        "--date_partition": date_part,
                    },
                )
                run_id = run_resp["JobRunId"]
                st.info(f"🚀 Glue job started — Run ID: `{run_id}`")
            except Exception as e:
                st.error(f"❌ Glue job trigger failed: {e}")
                st.stop()

        # Poll for completion
        progress_bar = st.progress(0)
        status_text  = st.empty()
        max_polls    = 40
        for i in range(max_polls):
            time.sleep(3)
            progress_bar.progress(min((i + 1) / max_polls, 1.0))
            run_status = glue.get_job_run(JobName=GLUE_JOB, RunId=run_id)
            state = run_status["JobRun"]["JobRunState"]
            status_text.markdown(f"**Job status:** `{state}` — poll {i+1}/{max_polls}")
            if state == "SUCCEEDED":
                st.success("✅ Glue ETL job completed successfully!")
                break
            elif state == "FAILED":
                err = run_status["JobRun"].get("ErrorMessage", "No error message available")
                st.error(f"❌ Glue job FAILED: {err}")
                st.stop()
        else:
            st.warning("⏳ Job still running after max polls. Check AWS console.")
            st.stop()

        # Explicit Partition Registration
        with st.spinner("Registering Athena partition…"):
            run_athena(f"""
                ALTER TABLE {ATHENA_DB}.{TABLE_ORDERS}
                ADD IF NOT EXISTS PARTITION (date='{date_part}')
                LOCATION 's3://{BUCKET}/processed/orders/date={date_part}/'
            """)
            st.success(f"✅ Partition date={date_part} registered in Athena.")

        # Quality report
        with st.spinner("Loading quality report…"):
            try:
                obj = s3.get_object(Bucket=BUCKET, Key=f"reports/quality_report_{date_part}.json")
                report = json.loads(obj["Body"].read().decode("utf-8"))

                st.markdown("### 📋 Data Quality Report")
                c1, c2, c3 = st.columns(3)
                c1.metric("Input Rows",  report.get("input_rows", 0))
                c2.metric("Output Rows", report.get("output_rows", 0))
                c3.metric("Rows Dropped", report.get("rows_dropped", 0))

                c4, c5, c6 = st.columns(3)
                c4.metric("Null Customer IDs",  report.get("null_customer_ids", 0))
                c5.metric("Negative Amounts",   report.get("negative_amounts", 0))
                c6.metric("Duplicate Order IDs", report.get("duplicate_order_ids", 0))

                total_issues = (
                    report.get("null_customer_ids", 0)
                    + report.get("negative_amounts", 0)
                    + report.get("duplicate_order_ids", 0)
                )
                if total_issues > 0:
                    st.warning("⚠️ Data quality issues detected — see metrics above.")

                # Bedrock AI analysis
                with st.spinner("🤖 AI analysing quality report…"):
                    ai_prompt = (
                        f"You are a senior data engineer at SigmaPay, a Fintech company. "
                        f"Analyse this data quality report and return exactly: "
                        f"HEALTHY, WARNING, or CRITICAL followed by one recommendation (max 80 words). "
                        f"Report: {json.dumps(report)}"
                    )
                    ai_text = call_bedrock(ai_prompt)
                    st.markdown(f"### 🤖 AI Assessment")
                    st.info(ai_text)
            except Exception as e:
                st.error(f"❌ Could not load quality report: {e}")


# ═════════════════════════════════════════════
# TAB 3 — Ask Your Data
# ═════════════════════════════════════════════
with tab3:
    st.header("🔍 Ask Your Data — Natural Language to SQL")

    # Quick-question staging pattern
    if "_qq_value" in st.session_state:
        st.session_state["nl_question_input"] = st.session_state.pop("_qq_value")

    st.markdown("**Quick questions:**")
    qq_cols = st.columns(len(QUICK_QUESTIONS))
    for i, qq in enumerate(QUICK_QUESTIONS):
        if qq_cols[i].button(qq, key=f"qq_{i}"):
            st.session_state["_qq_value"] = qq
            st.rerun()

    user_question = st.text_input(
        "💬 Ask a business question about your data:",
        key="nl_question_input",
        placeholder="e.g. What is the total revenue by city?",
    )

    if user_question:
        # Generate SQL
        with st.spinner("🤖 Generating SQL…"):
            sql_prompt = f"""You are a SQL expert for Amazon Athena. Generate a single Athena SQL query for this question: "{user_question}"

Available tables and schemas:
1. {ATHENA_DB}.{TABLE_ORDERS} — order_id STRING, customer_id STRING, product_id STRING, quantity INT, amount DOUBLE, status STRING, payment_method STRING, city STRING, created_at STRING, processed_at STRING, is_high_value STRING, date STRING (partition column)
2. {ATHENA_DB}.{TABLE_CUST} — customer_id STRING, name STRING, email STRING, phone STRING, city STRING, tier STRING, signup_date STRING
3. {ATHENA_DB}.{TABLE_PROD} — product_id STRING, name STRING, category STRING, price DOUBLE, stock_quantity INT, is_active STRING

Rules:
- For SELECT queries: add LIMIT 100
- For aggregation queries with GROUP BY / SUM / COUNT: do NOT add LIMIT
- For SHOW / DESCRIBE / DDL queries: NEVER add LIMIT
- Always wrap SUM(amount) or AVG(amount) in CAST(ROUND(...) AS BIGINT) to avoid scientific notation
- Output raw SQL only — no markdown fences, no backticks, no explanation
"""
            generated_sql = call_bedrock(sql_prompt).strip()
            # Strip markdown fences if present
            generated_sql = generated_sql.replace("```sql", "").replace("```", "").strip()

        # Post-process: strip rogue LIMIT from non-SELECT
        first_word = generated_sql.split()[0].upper() if generated_sql.split() else ""
        if first_word != "SELECT":
            generated_sql = re.sub(r'\bLIMIT\s+\d+\b', '', generated_sql, flags=re.IGNORECASE).strip()

        st.markdown("### 📝 Generated SQL")
        st.code(generated_sql, language="sql")

        # Run on Athena
        if st.button("▶️ Run on Athena", key="run_athena_btn"):
            with st.spinner("Running query on Athena…"):
                df_result = run_athena(generated_sql)

            if not df_result.empty:
                # Format monetary columns
                money_keywords = ["amount", "revenue", "total_sales", "avg_amount", "total_amount", "sum_amount"]
                for col in df_result.columns:
                    if any(kw in col.lower() for kw in money_keywords):
                        df_result[col] = df_result[col].apply(format_inr)

                st.markdown("### 📊 Query Results")
                st.dataframe(df_result, use_container_width=True)

                # AI explanation
                with st.spinner("🤖 Explaining results…"):
                    explain_prompt = (
                        f"You are a data analyst at SigmaPay (Fintech). "
                        f"Explain these query results in one plain-English sentence. "
                        f"Question: {user_question}\n"
                        f"Results:\n{df_result.to_string(index=False)}"
                    )
                    explanation = call_bedrock(explain_prompt)
                    st.markdown("### 💡 AI Insight")
                    st.info(explanation)
            else:
                st.warning("Query returned no results.")


# ═════════════════════════════════════════════
# TAB 4 — Pipeline Health
# ═════════════════════════════════════════════
with tab4:
    st.header("📊 Pipeline Health Dashboard")

    if st.button("🔄 Load Health Dashboard", key="health_btn"):
        with st.spinner("Refreshing partitions…"):
            run_athena(f"MSCK REPAIR TABLE {ATHENA_DB}.{TABLE_ORDERS}")
            df_parts = run_athena(f"SHOW PARTITIONS {ATHENA_DB}.{TABLE_ORDERS}")
            if df_parts.empty:
                st.error("⚠️ No partitions found in Athena — re-run ETL days from the Daily Load tab.")
                st.stop()
            st.caption(f"Found {len(df_parts)} partition(s): {df_parts.iloc[:,0].tolist()}")

        with st.spinner("Querying pipeline metrics…"):
            df_health = run_athena(f"""
                SELECT "date" AS day,
                       COUNT(*) AS orders,
                       CAST(ROUND(SUM(amount)) AS BIGINT) AS revenue
                FROM {ATHENA_DB}.{TABLE_ORDERS}
                GROUP BY "date"
                ORDER BY "date"
            """)

        if not df_health.empty:
            # Convert to numeric
            df_health["orders"]  = pd.to_numeric(df_health["orders"], errors="coerce").fillna(0).astype(int)
            df_health["revenue"] = pd.to_numeric(df_health["revenue"], errors="coerce").fillna(0).astype(int)

            total_orders  = df_health["orders"].sum()
            total_revenue = df_health["revenue"].sum()
            days_loaded   = len(df_health)

            st.markdown("### 📈 Key Metrics")
            m1, m2, m3 = st.columns(3)
            m1.metric("Total Orders",  f"{total_orders:,}")
            m2.metric("Total Revenue", f"₹{total_revenue:,}")
            m3.metric("Days Loaded",   days_loaded)

            st.markdown("### 💰 Daily Revenue")
            st.bar_chart(df_health.set_index("day")["revenue"])

            st.markdown("### 📦 Daily Order Volume")
            st.bar_chart(df_health.set_index("day")["orders"])

            # Bedrock executive summary
            with st.spinner("🤖 Generating executive summary…"):
                health_prompt = (
                    f"You are a senior data analyst at SigmaPay (Fintech). "
                    f"Write a 3-sentence executive summary of the pipeline health. "
                    f"Data: {df_health.to_dict(orient='records')}. "
                    f"Total orders: {total_orders}, Total revenue: ₹{total_revenue:,}, Days loaded: {days_loaded}."
                )
                summary = call_bedrock(health_prompt)
                st.markdown("### 🤖 Executive Summary")
                st.info(summary)
        else:
            st.warning("No data found. Please load at least one day in the **Daily Load** tab first.")
