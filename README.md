# E-Commerce Analytics Pipeline — Azure Synapse Analytics

A simple end-to-end analytics pipeline using **Azure Synapse Analytics** that transforms e-commerce order data with a **PySpark Spark Notebook**, writes results as **Parquet** to **ADLS Gen2**, and queries them with **Serverless SQL** — all within a single Synapse workspace.

## What is Azure Synapse Analytics?

**Azure Synapse** is Azure's unified analytics platform that combines:
- **Spark Pools** — Run PySpark notebooks for data transformation (like Databricks/EMR)
- **Serverless SQL** — Query files (CSV, Parquet, JSON) directly in the Data Lake without loading them
- **Dedicated SQL Pools** — Full data warehouse (like Snowflake/Redshift) — not used in this project
- **Pipelines** — Built-in orchestration (same engine as Azure Data Factory) — not used in this project
- **Synapse Studio** — One web UI for SQL, Spark, Pipelines, and Monitoring

**Key advantage:** You can query Parquet files directly with SQL — no need to load into a database first.

## Architecture

```
DummyJSON API (free)                  Azure Cloud (Synapse Workspace)
┌──────────┐      ┌──────────────────────────────────────────────────────────┐
│ Products │      │                                                          │
│ & Users  │      │  ┌────────────────┐       ┌──────────────────┐          │
│ (JSON)   │─────▶│  │ ADLS Gen2      │──────▶│ Synapse Spark    │          │
│          │      │  │ (raw-data/     │ read  │ Notebook         │          │
└──────────┘      │  │  orders.csv)   │       │ (PySpark)        │          │
                  │  └────────────────┘       └────────┬─────────┘          │
 fetch_data.py    │     ▲ manual upload                │ write Parquet      │
 (local Python)   │     │                              ▼                    │
                  │  ┌──┴──────────┐       ┌──────────────────┐             │
                  │  │ Your        │       │ ADLS Gen2        │             │
                  │  │ Machine     │       │ (processed-data/ │             │
                  │  └─────────────┘       │  *.parquet)      │             │
                  │                        └────────┬─────────┘             │
                  │                                 │                       │
                  │                                 ▼                       │
                  │                        ┌──────────────────┐             │
                  │                        │ Serverless SQL   │             │
                  │                        │ (query Parquet   │             │
                  │                        │  via OPENROWSET) │             │
                  │                        └────────┬─────────┘             │
                  │                                 │                       │
                  │                                 ▼                       │
                  │                        ┌──────────────────┐             │
                  │                        │ BI / Reporting   │             │
                  │                        └──────────────────┘             │
                  └──────────────────────────────────────────────────────────┘
```

## What the Pipeline Does

### 1. **Fetch & Generate** (Python → local CSV)
- Fetches **real product data** (50 products) and **real user data** (30 users) from `dummyjson.com`
- Generates realistic e-commerce orders (configurable count, default 500)
- Saves as a CSV file locally — you then **manually upload** it to ADLS Gen2

### 2. **Transform** (Synapse Spark Notebook)
- Reads raw CSV from ADLS Gen2
- Casts column types (strings → dates, integers, decimals)
- Adds enrichment columns:
  - `order_year`, `order_month`, `order_day`, `day_name`
  - `price_tier` (Budget / Mid-Range / Premium / Luxury)
  - `order_size` (Single / Small / Bulk)
  - `has_discount`, `profit_estimate`, `rating_tier`
- Produces **4 Parquet outputs**:
  - `enriched-orders/` — full enriched fact table (partitioned by category, status)
  - `daily-summary/` — aggregated by date, category, region
  - `category-summary/` — aggregated by category
  - `product-summary/` — aggregated by product

### 3. **Query** (Serverless SQL)
- Creates SQL views on top of the Parquet files using `OPENROWSET`
- Query with standard SQL — no data loading needed
- Run analytics queries (top products, revenue trends, return rates, etc.)

## Data Source

Uses the **[DummyJSON API](https://dummyjson.com/)** — a free REST API:
- **No API key required**
- `/products` — 50 real-looking products across 20+ categories
- `/users` — 30 users with names, addresses, and cities

## Prerequisites

- An **Azure account** (free tier — [sign up](https://azure.microsoft.com/free/))
- **Python 3.11+** on your local machine (just for generating the CSV)

## Project Structure

```
azure-synapse-pipeline/
├── fetch_data.py                        # Python: DummyJSON API → local CSV
├── notebooks/
│   └── transform_orders.py              # PySpark notebook (paste into Synapse Studio)
├── sql/
│   ├── create_views.sql                 # Serverless SQL views on Parquet output
│   └── analytics_queries.sql            # Sample analytics queries
├── requirements.txt                     # Python dependencies (just requests)
└── README.md
```

---

# Step-by-Step Setup (Azure Portal)

## Step 1: Create an Azure Account

1. Go to https://azure.microsoft.com/free/ and click **"Start free"**
2. You get **$200 free credit** for 30 days
3. Sign in to the **Azure Portal** at https://portal.azure.com/

---

## Step 2: Create a Resource Group

1. Search **"Resource groups"** → **"+ Create"**
2. Fill in:
   - **Resource group name**: `synapse-demo-rg`
   - **Region**: `East US`
3. Click **"Review + create"** → **"Create"**

---

## Step 3: Create a Storage Account (ADLS Gen2)

Synapse needs **Azure Data Lake Storage Gen2** (ADLS Gen2) — this is just a Storage Account with hierarchical namespace enabled.

1. Search **"Storage accounts"** → **"+ Create"**
2. Fill in:
   - **Resource group**: `synapse-demo-rg`
   - **Storage account name**: `synapsedemodata` (must be globally unique — add your initials)
   - **Region**: `East US`
   - **Performance**: Standard
   - **Redundancy**: LRS
3. Go to the **"Advanced"** tab:
   - **Enable hierarchical namespace**: **✅ Check this** (this makes it ADLS Gen2)
4. Click **"Review + create"** → **"Create"**

### Create Containers

1. Go to the storage account → **"Containers"** (left sidebar)
2. Click **"+ Container"** → Name: `synapse-data` → **"Create"**

---

## Step 4: Create the Synapse Workspace

1. Search **"Azure Synapse Analytics"** → **"+ Create"**
2. Fill in:
   - **Resource group**: `synapse-demo-rg`
   - **Workspace name**: `synapse-demo-ws` (must be globally unique)
   - **Region**: `East US`
   - **Data Lake Storage Gen2**:
     - **Account name**: Select your storage account (`synapsedemodata`)
     - **File system name**: `synapse-data`
3. **Security** tab:
   - **SQL administrator login**: `sqladmin`
   - **Password**: Choose a password (save it — needed for serverless SQL)
4. Click **"Review + create"** → **"Create"**
5. Wait ~2-3 minutes for deployment

### Open Synapse Studio

1. Go to the Synapse workspace resource
2. Click **"Open Synapse Studio"** (or go to https://web.azuresynapse.net/)

---

## Step 5: Create a Spark Pool

The Spark Pool runs PySpark notebooks.

1. In **Synapse Studio** → click **"Manage"** (toolbox icon, left sidebar)
2. Click **"Apache Spark pools"** → **"+ New"**
3. Fill in:
   - **Name**: `sparkpool`
   - **Node size**: **Small (4 vCores / 32 GB)** — cheapest
   - **Number of nodes**: Autoscale **ON**, min **3**, max **3**
4. Go to **"Additional settings"** tab:
   - **Apache Spark version**: 3.4 (or latest)
   - **Automatic pausing**: **Enabled**, idle timeout: **5 minutes** (saves cost!)
5. Click **"Review + create"** → **"Create"**

> The Spark Pool auto-pauses after 5 minutes of idle time. You only pay when it's running.

---

## Step 6: Generate and Upload Data

### Generate the CSV (on your local machine)

```bash
# Install dependencies
pip install -r requirements.txt

# Generate 500 orders
python fetch_data.py --orders 500

# Output: data/orders_<timestamp>.csv
```

### Upload to ADLS Gen2 (via Azure Portal)

1. Go to **Azure Portal** → your storage account (`synapsedemodata`)
2. Click **"Containers"** → click `synapse-data`
3. Click **"+ Add Directory"** → Name: `raw-data` → **"Save"**
4. Click into `raw-data/` → **"+ Add Directory"** → Name: `orders` → **"Save"**
5. Click into `orders/` → click **"Upload"**
6. Select your `data/orders_*.csv` file → click **"Upload"**

Your data is now at: `synapse-data/raw-data/orders/orders_*.csv`

---

## Step 7: Run the Spark Notebook

### Create the Notebook

1. In **Synapse Studio** → click **"Develop"** (code icon, left sidebar)
2. Click **"+"** → **"Notebook"**
3. Name it: `transform_orders`
4. **Attach to**: Select `sparkpool`
5. **Language**: PySpark

### Add the Cells

Open `notebooks/transform_orders.py` from this project. Copy each cell section (separated by the `# Cell N` comments) into a new cell in the Synapse notebook:

- **Cell 1**: Configuration — update `STORAGE_ACCOUNT` and `CONTAINER` with your values
- **Cell 2**: Read raw CSV from ADLS Gen2
- **Cell 3**: Cast types
- **Cell 4**: Add derived/enrichment columns
- **Cell 5**: Aggregate — Daily Summary
- **Cell 6**: Aggregate — Category Summary
- **Cell 7**: Aggregate — Product Summary
- **Cell 8**: Write all outputs as Parquet to ADLS Gen2

### Run It

1. Update **Cell 1** with your storage account and container names:
   ```python
   STORAGE_ACCOUNT = "synapsedemodata"  # your storage account
   CONTAINER = "synapse-data"            # your container
   ```
2. Click **"Run all"** (or run each cell individually)
3. The first run takes ~2-3 minutes (Spark Pool needs to start up)
4. You should see output like:
   ```
   Loaded 500 raw orders
   Enriched DataFrame: 500 rows, 29 columns
   Daily Summary: ~150 rows
   Category Summary: ~20 rows
   Product Summary: ~50 rows
   Wrote enriched-orders/
   Wrote daily-summary/
   Wrote category-summary/
   Wrote product-summary/
   ```

### Verify Parquet Output

1. Go to **Synapse Studio** → **"Data"** (database icon) → **"Linked"** tab
2. Expand your storage account → `synapse-data` → `processed-data/`
3. You should see 4 folders with `.parquet` files inside

---

## Step 8: Query with Serverless SQL

### Create Views

1. In **Synapse Studio** → **"Develop"** → **"+"** → **"SQL script"**
2. **Connect to**: `Built-in` (serverless SQL pool)
3. Open `sql/create_views.sql` from this project
4. **Replace** `<your-storage-account>` and `<your-container>` with your values
5. Run the script

This creates 4 SQL views that point directly to the Parquet files — no data loading needed.

### Run Analytics Queries

1. Create another SQL script (or continue in the same one)
2. Paste queries from `sql/analytics_queries.sql`
3. Make sure to run `USE ecommerce_analytics;` first
4. Run each query to see results

Example results:
```
-- Top 5 products by revenue
product_name          | category    | orders | revenue
iPhone 9              | smartphones | 42     | 23,450.00
Samsung Galaxy S21    | smartphones | 38     | 19,200.00
...
```

---

## Step 9: Verify Everything

### Check Parquet Files

1. **Synapse Studio** → **"Data"** → **"Linked"** → your storage → `processed-data/`
2. You should see:
   - `enriched-orders/` (partitioned by `category/` and `order_status/`)
   - `daily-summary/` (partitioned by `category/`)
   - `category-summary/`
   - `product-summary/`

### Check SQL Views

```sql
USE ecommerce_analytics;

SELECT 'enriched_orders' AS tbl, COUNT(*) AS cnt FROM enriched_orders
UNION ALL SELECT 'daily_summary', COUNT(*) FROM daily_summary
UNION ALL SELECT 'category_summary', COUNT(*) FROM category_summary
UNION ALL SELECT 'product_summary', COUNT(*) FROM product_summary;
```

### Check Spark Pool

1. **Synapse Studio** → **"Monitor"** → **"Apache Spark applications"**
2. You should see your notebook run with status "Succeeded"

---

## Cleanup (After Demo)

Delete the **Resource Group** — this deletes everything:

1. Go to **Azure Portal** → **"Resource groups"**
2. Click `synapse-demo-rg`
3. Click **"Delete resource group"**
4. Type the name to confirm → **"Delete"**

> **Important:** Also check for any lingering resources. Synapse creates some managed resources that may need manual cleanup.

## Cost Estimate

| Service | Pricing | Est. Demo Cost |
|---------|---------|----------------|
| **ADLS Gen2** (storage) | ~$0.02/GB/month | ~$0 (tiny data) |
| **Spark Pool** (Small, 3 nodes) | ~$0.60/node-hour | ~$0.50 for 15 min run |
| **Serverless SQL** | $5/TB scanned | ~$0.01 (tiny data) |
| **Synapse Workspace** | Free (no charge for workspace itself) | $0 |
| **Total** | | **~$0.50 for a full demo** |

> **Tip:** The Spark Pool auto-pauses after 5 minutes. Make sure it pauses between runs. Delete the resource group as soon as you're done.

## Key Synapse Concepts for Students

| Concept | What It Is | In This Project |
|---------|-----------|-----------------|
| **Synapse Workspace** | Central hub for all analytics | Contains Spark pool, SQL, storage link |
| **ADLS Gen2** | Data Lake storage (files + folders) | Stores raw CSV and processed Parquet |
| **Spark Pool** | Managed Apache Spark cluster | Runs the PySpark transformation notebook |
| **Notebook** | Interactive PySpark/Scala/SQL code | `transform_orders` — transforms and enriches data |
| **Serverless SQL** | Query engine for files (no loading) | Queries Parquet files via `OPENROWSET` views |
| **OPENROWSET** | SQL function to read files directly | `SELECT * FROM OPENROWSET(BULK '...', FORMAT='PARQUET')` |
| **Parquet** | Columnar file format (compressed, fast) | Output format for all transformed data |
| **Auto-pause** | Spark Pool stops when idle | Saves cost — pool pauses after 5 min |
