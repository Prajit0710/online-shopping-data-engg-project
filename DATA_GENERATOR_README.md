# CRM & E-commerce Data Generator

This tool provides a comprehensive, **incremental data generation suite** that simulates a realistic, heterogeneous data engineering landscape. It generates interconnected datasets representing various business functions (Sales, CRM, Web Logs, Inventory, etc.) in multiple file formats to mimic real-world data ingestion challenges.

## 🎯 Key Features

- ✅ **Hybrid Data Strategy**: Master data varies per run (truly new), transactional data incremental
- ✅ **Auto-Incrementing Run Counter**: Tracks run history with persistent `run_counter.json`
- ✅ **Time-Based Scaling**: Data volume scales with elapsed time since last run
- ✅ **No ID Collisions**: Realistic ID sharding (100K per run) prevents duplicate IDs with natural-looking ID ranges
- ✅ **Manifest Files**: Each run generates metadata including strategy and date ranges
- ✅ **Semantic Consistency**: Data relationships maintained across all entities

## 🚀 Usage

To generate the datasets, run the Python script:

```bash
python spark/customer_data\ copy.py
```

### Output Structure
Data is organized by run in timestamped directories:
```
data/
├── run_20260123_010139/  (Run 1)
│   ├── crm_customers.csv
│   ├── ecommerce_orders.csv
│   ├── manifest.json
│   └── ...
├── run_20260123_010156/  (Run 2)
│   └── ...
```

## 📊 Data Landscape & Source Simulation

The generator produces data imitating different source systems, each with its own "native" export format:

| Dataset | File Name | Real-World Source | Format | Why? |
| :--- | :--- | :--- | :--- | :--- |
| **E-commerce Orders** | `ecommerce_orders.csv` | Transactional DB (SQL) | **CSV** | Daily full/incremental dump from relational database. Contains nested JSON for line items. |
| **CRM Customers** | `crm_customers.csv` | CRM (Salesforce) | **CSV** | Bulk export from SaaS CRM platform. Flat tabular format. |
| **Web Server Logs** | `web_server_logs.log` | Web Servers (Apache/Nginx) | **.LOG** | Raw unstructured logs. Requires parsing to extract fields. |
| **Product Catalog** | `product_catalog.xml` | Legacy ERP / PIM | **XML** | Master data from legacy systems with strict schema. |
| **Inventory Snapshots** | `inventory_snapshots.csv` | WMS | **CSV** | Periodic inventory reports across warehouses. |
| **Marketing Campaigns** | `marketing_campaigns.csv` | Excel / Manual | **CSV** | Ad-hoc marketing data. |
| **Shipments** | `shipments.json` | Logistics API | **JSON** | 3rd party API responses (FedEx, UPS, etc.). |
| **Returns** | `returns.json` | Returns Portal API | **JSON** | Event data from customer-facing returns portal. |
| **Support Tickets** | `customer_support_tickets.json` | Helpdesk SaaS (Zendesk) | **JSON** | Ticket data fetched via REST API. |

## 🔄 Data Generation Strategy

This tool implements a **hybrid approach combining Option 2 and Option 3**:

### Master Data (Option 3: New Each Run)
**Customers, Products, Locations, Warehouses** - Generate completely NEW data each run via seed variation

- Seed varies per run: `SEED = 7 + RUN_NUMBER`
- Run 1: Seed=8 → Different customers than Run 2
- Run 2: Seed=9 → Different customers than Run 3
- **Result**: Accumulating master data represents growing business (new customers, products added over time)

### Transactional Data (Option 2: Incremental Recent Window)
**Orders, Shipments, Returns, Tickets, Web Logs** - Generate ONLY NEW records for recent time window

- Lookback window calculated from elapsed time: `LOOKBACK_DAYS = int(elapsed_hours / 24) + 1`
- If 5 hours elapsed: Generate data for last 1 day
- If 48 hours elapsed: Generate data for last 2 days
- **Result**: Realistic incremental loads simulating daily/hourly batch jobs

### Inventory (Option 2: Recent Window Only)
**Inventory Snapshots** - Only generate snapshots for the lookback period

## 📈 Scaling & Time-Based Generation

Data volume scales automatically based on **elapsed time since last run**:

```
BASE_CUSTOMERS_PER_DAY = 500
BASE_ORDERS_PER_DAY = 15,000
BASE_CLICKSTREAM_PER_DAY = 60,000

SCALE_FACTOR = elapsed_hours / 24
NUM_CUSTOMERS = max(int(BASE_CUSTOMERS_PER_DAY * SCALE_FACTOR), 1)
```

**Examples:**
| Elapsed Time | Scale Factor | Customers | Orders | Clickstream |
|---|---|---|---|---|
| 15 minutes | 0.01 | 5 | 156 | 625 |
| 1 hour | 0.04 | 21 | 630 | 2,520 |
| 6 hours | 0.25 | 125 | 3,750 | 15,000 |
| 24 hours | 1.0 | 500 | 15,000 | 60,000 |
| 7 days | 7.0 | 3,500 | 105,000 | 420,000 |

## 🆔 ID Management

### Auto-Incrementing Run Counter
- Stored in `run_counter.json`
- Increments automatically after each run
- Persists run metadata: run_id, last_run timestamp, elapsed hours, scale factor

### ID Offset (Realistic Sharding Strategy)

IDs use a realistic distributed approach instead of unrealistic 100M gaps:

```
BASE_ID = 1,000,000              # Start from 1 million
RUN_SHARD_SIZE = 100,000         # Each run gets 100k ID block
ID_OFFSET = BASE_ID + (RUN_NUMBER - 1) * RUN_SHARD_SIZE
```

**Rationale**: Real databases use smaller ID ranges per source shard. This approach:
- Keeps IDs in realistic ranges (7-digit numbers like real systems)
- Allows many runs without IDs becoming unreasonably large
- Better represents actual database behavior with sharded data sources

| Run | RUN_NUMBER | ID_OFFSET | Customer ID Range | Order ID Offset |
|---|---|---|---|---|
| 1 | 1 | 1,000,000 | 1,000,001 - 1,000,500 | 1,100,000+ |
| 2 | 2 | 1,100,000 | 1,100,001 - 1,100,500 | 1,200,000+ |
| 3 | 3 | 1,200,000 | 1,200,001 - 1,200,500 | 1,300,000+ |
| 8 | 8 | 1,700,000 | 1,700,001 - 1,700,500 | 1,800,000+ |
| 100 | 100 | 10,900,000 | 10,900,001 - 10,900,500 | 11,000,000+ |

**Previous Approach** (100M gaps):
```
ID_OFFSET = (RUN_NUMBER - 1) * 100_000_000
Run 1: 0, Run 2: 100M, Run 8: 700M  ❌ Unrealistic
```

**Current Approach** (100K shards):
```
ID_OFFSET = 1,000,000 + (RUN_NUMBER - 1) * 100,000
Run 1: 1M, Run 2: 1.1M, Run 8: 1.7M  ✅ Realistic
```

## 📋 Manifest File

Each run generates `manifest.json` with complete metadata:

```json
{
  "run_id": "20260123_015601",
  "run_number": 8,
  "id_offset": 1700000,
  "data_strategy": {
    "master_data_approach": "Option 3 - New via Seed Variation",
    "transactional_approach": "Option 2 - Incremental Recent Window",
    "seed_per_run": 14,
    "lookback_days": 1,
    "transaction_date_range": {
      "start": "2026-01-22",
      "end": "2026-01-23"
    }
  },
  "scaling_info": {
    "elapsed_hours": 0.25,
    "scale_factor": 0.0104,
    "generated_counts": {
      "num_customers": 5,
      "num_orders": 156,
      "num_clickstream": 625
    }
  }
}
```

## 🛠️ Configuration & Overrides

### Environment Variables

```bash
# Override run number (default: auto-increment)
RUN_NUMBER=5 python spark/customer_data\ copy.py

# Override data volumes (default: scaled by elapsed time)
NUM_CUSTOMERS=100 NUM_ORDERS=5000 python spark/customer_data\ copy.py

# Custom date range
START_DATE=2024-06-01 DAYS=180 python spark/customer_data\ copy.py
```

### Default Configuration

- `NUM_CUSTOMERS`: Auto-scaled (base: 500/day)
- `NUM_ORDERS`: Auto-scaled (base: 15,000/day)
- `NUM_CLICKSTREAM`: Auto-scaled (base: 60,000/day)
- `START_DATE`: 2024-01-01 (historical baseline)
- `DAYS`: 365 (span for master data)
- `SEED`: 7 + RUN_NUMBER (varies per run for new master data)

## 🔗 Data Relationships

The data is **semantically consistent** and interconnected:
- **Orders** linked to valid **Customers** and occur after registration
- **Support Tickets** smartly generated:
    - Refund tickets linked to actual **Return** records
    - Delivery tickets linked to specific **Shipments**
- **Web Logs** simulate realistic funnels: `view` → `add_to_cart` → `purchase` matching order timestamps
- **Shipments** and **Inventories** respect defined **Warehouses** and **Locations**

## 📊 Run Counter Tracking

The `run_counter.json` tracks execution history and enables auto-incrementing:

```json
{
  "run_number": 8,
  "run_id": "20260123_015601",
  "last_run": "2026-01-23T01:56:01.891234",
  "previous_run_timestamp": "2026-01-23T01:37:56.211594",
  "elapsed_hours": 0.30,
  "scale_factor": 0.0125
}
```

**Note**: After each run, `run_number` is automatically incremented for the next execution. The script saves `CURRENT_RUN_NUMBER + 1` to ensure proper auto-increment on subsequent runs.

## 🎓 Example Workflow

```bash
# Run 1: Generate initial dataset
python spark/customer_data\ copy.py
# Output: data/run_20260123_010139/
# RUN_NUMBER=1, Seed=8, ID_OFFSET=0

# Wait a few hours...

# Run 2: Generate incremental data with new master entities
python spark/customer_data\ copy.py
# Output: data/run_20260123_050156/
# RUN_NUMBER=2, Seed=9, ID_OFFSET=1,100,000
# Only orders from last 4 hours included

# Upstream systems can:
# - Deduplicate orders by order_id + run_id
# - Merge new customers with existing master data
# - Append inventory snapshots to time-series
```

## 📝 Notes

- Each run takes ~30 seconds for 500 customers, 15K orders
- Manifest file provides complete auditability for each run
- Data relationships maintained across master and transactional entities
- Ready for lakehouse/medallion architecture (Bronze → Silver → Gold)

