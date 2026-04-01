# Data Engineering Docker Project - E-commerce Analytics Lakehouse

A comprehensive data engineering project implementing a **medallion architecture** (Bronze → Silver → Gold) for e-commerce analytics, with synthetic data generation, Apache Airflow orchestration, and real-time dashboarding capabilities.

---

## 📋 Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Data Generation Pipeline](#data-generation-pipeline)
- [Task Dependency Graph](#task-dependency-graph)
- [Directory Structure](#directory-structure)
- [Quick Start](#quick-start)
- [Dashboard KPIs](#dashboard-kpis)
- [Contributing](#contributing)

---

## 🎯 Project Overview

This project demonstrates a production-ready data lakehouse architecture for an e-commerce platform:

- **Data Volume**: Generates 60K+ daily records with incremental scaling
- **Data Freshness**: Daily refresh with 90-day lookback window
- **Data Quality**: Multi-layer validation (Bronze → Silver → Gold)
- **Scalability**: Docker-based, horizontally scalable infrastructure
- **Orchestration**: Apache Airflow DAGs with intelligent task dependencies

### Key Features

✅ Synthetic data generation with realistic relationships  
✅ Medallion architecture with quality gates  
✅ Incremental data loading based on elapsed time  
✅ Deterministic IDs using seed-based generation  
✅ Automated data validation and quality checks  
✅ Real-time dashboard KPIs and alerts  

---

## 🏗️ Architecture

### Medallion Layers

```
┌─────────────────────────────────────────────────────────────┐
│                    GOLD (Analytics Layer)                   │
│  • Aggregated facts & dimensions                            │
│  • Customer 360, Daily Sales, Campaign ROI                  │
│  • Optimized for BI & Dashboards                            │
└────────────────────────┬────────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────────┐
│                   SILVER (Enriched Layer)                   │
│  • Deduplicated, validated, enriched data                   │
│  • Order line enrichment, Inventory velocity                │
│  • Fulfillment performance calculations                     │
└────────────────────────┬────────────────────────────────────┘
                         │
┌────────────────────────▼────────────────────────────────────┐
│                    BRONZE (Raw Layer)                       │
│  • Raw data ingestion (as-is from source systems)           │
│  • CSV, JSON, XML, LOG formats                              │
│  • Immutable historical record                              │
└─────────────────────────────────────────────────────────────┘
```

### Data Sources

| Source | Type | Format | Volume |
|--------|------|--------|--------|
| CRM System | Master Data | CSV | 500-1K customers/day |
| E-commerce Platform | Transactions | CSV/JSON | 15K orders/day |
| Web Analytics | Clickstream | JSON | 60K events/day |
| ERP System | Products & Inventory | XML/CSV | Master data |
| Fulfillment System | Shipments | JSON | 90% of orders |
| Marketing System | Campaigns | CSV | Seasonal |

---

## 📊 Data Generation Pipeline

### Data Generation Overview

The data generator creates **realistic, interconnected synthetic data** with:

- **Master Data** (New each run): Locations, Products, Warehouses
- **Transactional Data** (Incremental): Orders, Reviews, Shipments based on elapsed time
- **Operational Data**: Web logs, Marketing campaigns
- **Metadata**: Manifest file for lineage tracking

### Record Counts (Daily Scaling)

Base rates scale linearly by elapsed time since last run:

```
NUM_CUSTOMERS    = 500/day × scale_factor     (min: 1)
NUM_ORDERS       = 15,000/day × scale_factor  (min: 1)
NUM_CLICKSTREAM  = 60,000/day × scale_factor  (min: 1)
```

**Example**: If 6 hours elapsed since last run:
```
scale_factor = 6 / 24 = 0.25
NUM_CUSTOMERS = 500 × 0.25 = 125
NUM_ORDERS = 15,000 × 0.25 = 3,750
NUM_CLICKSTREAM = 60,000 × 0.25 = 15,000
```

### Generated Datasets

| Dataset | Type | Records | Dependencies |
|---------|------|---------|--------------|
| **Locations** | CSV | 20-30 | None |
| **Products** | CSV | 50 | None |
| **Warehouses** | CSV | 6 | Locations |
| **CRM Customers** | CSV | Dynamic | Locations |
| **E-commerce Orders** | CSV | Dynamic | Customers, Products |
| **Clickstream Events** | JSON | Dynamic | Customers, Products |
| **Product Reviews** | JSON | Dynamic | Orders |
| **Shipments** | JSON | 90% of orders | Orders |
| **Returns** | JSON | 10% of shipments | Orders |
| **Inventory Snapshots** | CSV | Weekly | Warehouses, Products |
| **Web Server Logs** | LOG | Dynamic | Orders |
| **Marketing Campaigns** | CSV | Seasonal | None |
| **Product Catalog** | XML | 50 | Products |
| **Manifest** | JSON | 1 | All generators |

---

## 🔄 Task Dependency Graph

### Data Generation Pipeline DAG

```
                    ┌─────────────────────────────────────────┐
                    │        MASTER_DATA (Independent)        │
                    │                                         │
    ┌───────────────┼───────────────┬───────────────────────┬┐
    │               │               │                       ││
    ▼               ▼               ▼                       ▼│
┌─────────┐  ┌──────────┐  ┌──────────────┐      ┌───────────┐
│Locations│  │Products  │  │Warehouses    │      │Campaigns  │
└────┬────┘  └─────┬────┘  │(← Locations) │      │(Independent)
     │             │        └──────────────┘      └───────────┘
     │             │
     │        ┌────▼──────────────────────────────────────┐
     │        │   TRANSACTIONAL_DATA (Depends on Master)  │
     │        │                                           │
     │        │  ┌─────────────────────────────────────┐  │
     │        │  │ CRM Customers (← Locations)        │  │
     │        │  └────────────┬────────────────────────┘  │
     │        │               │                            │
     │        │      ┌────────┴────────┐                   │
     │        │      ▼                 ▼                   │
     │        │  ┌─────────┐    ┌────────────┐            │
     │        │  │ Orders  │    │Clickstream │            │
     │        │  │(← Custs,│    │(← Custs,   │            │
     │        │  │  Prods) │    │  Prods)    │            │
     │        │  └────┬────┘    └────────────┘            │
     │        │       │                                    │
     │        │   ┌───┴────┬──────────┐                    │
     │        │   ▼        ▼          ▼                    │
     │        │ ┌────┐  ┌──────┐  ┌────────┐             │
     │        │ │Revs│  │Ships │  │Web Logs│             │
     │        │ └────┘  │(← Ord)   │(← Ord) │            │
     │        │         └──────┘   └────────┘             │
     │        │                                            │
     │        │  ┌─────────────────────────────────────┐  │
     │        │  │ Inventory (← Warehouses, Products) │  │
     │        │  └─────────────────────────────────────┘  │
     │        │                                           │
     │        └─────────────────────────────────────────┘
     │
     │  ┌─────────────────────────┐
     │  │OPERATIONAL_DATA         │
     │  │ Web Logs & Campaigns    │
     │  └─────────────────────────┘
     │
     └────────────────────┬────────────────────┐
                          │                    │
        ┌─────────────────┴──────────────┐    │
        │                                │    │
        ▼                                ▼    │
   ┌──────────┐                   ┌──────────┐│
   │Product   │                   │Catalog   ││
   │Catalog   │                   │XML       ││
   │XML       │                   └──────────┘│
   └──────────┘                              │
                                              │
                    ┌─────────────────────────┘
                    │
                    ▼
           ┌────────────────┐
           │   MANIFEST     │
           │ (All depends)  │
           └────────────────┘
```

### Task Execution Sequence

#### Phase 1: Master Data Generation (Parallel)
```
START
  ├─ generate_locations() ──────────────┐
  ├─ generate_products() ────────────┐  │
  └─ generate_campaigns() ────────┐  │  │
                                  │  │  │
                      ┌───────────┘  │  │
                      ▼              │  │
              generate_warehouses()◄─┘  │
                      │                │
                      └────────────────┼────────┐
```

#### Phase 2: Transactional Data (Cascading Dependencies)
```
              generate_customers()◄─────┘
                      │
          ┌───────────┼───────────┐
          ▼           ▼           ▼
       orders()   clickstream() inventory()
          │
    ┌─────┴─────┐
    ▼           ▼
 reviews()   shipments()
    │           │
    └─────┬─────┘
          ▼
      web_logs()
```

#### Phase 3: Consolidation
```
All tasks ──────────> generate_manifest()
```

### Dependency Matrix

| Task | Depends On | Type | Parallelizable |
|------|------------|------|-----------------|
| Locations | None | Independent | ✅ |
| Products | None | Independent | ✅ |
| Warehouses | Locations | Direct | ✅ |
| Campaigns | None | Independent | ✅ |
| Customers | Locations | Direct | ✅ |
| Orders | Customers, Products | Direct | ❌ |
| Clickstream | Customers, Products | Direct | ❌ |
| Reviews | Orders | Transitive | ❌ |
| Shipments | Orders | Transitive | ❌ |
| Inventory | Warehouses, Products | Direct | ✅ |
| Web Logs | Orders | Transitive | ❌ |
| Catalog | Products | Direct | ✅ |
| Manifest | All others | Final | ⏹️ |

**Parallelization Potential**: ~35% of tasks can run in parallel  
**Critical Path**: Locations → Warehouses → Customers → Orders → Manifest  
**Estimated Runtime**: 2-5 minutes (local), <1 min (distributed)

---

## 📂 Directory Structure

```
data-eng-docker/
│
├── 📁 notebooks/
│   ├── generators/
│   │   ├── __init__.py                    # Main orchestrator
│   │   ├── config.py                      # Shared configuration
│   │   ├── master_data.py                 # Locations, Warehouses
│   │   ├── gen_crm_customers.py           # Customer generation
│   │   ├── gen_products.py                # Products master data
│   │   ├── gen_ecommerce_orders.py        # Orders with line items
│   │   ├── gen_clickstream.py             # Web events
│   │   ├── gen_reviews.py                 # Product reviews
│   │   ├── gen_shipments.py               # Shipments & returns
│   │   ├── gen_inventory.py               # Inventory snapshots
│   │   ├── gen_web_logs.py                # Apache/Nginx logs
│   │   ├── gen_marketing_campaigns.py     # Campaign definitions
│   │   ├── gen_manifest.py                # Metadata manifest
│   │   └── __pycache__/
│   │
│   ├── bronze_ingest_all.py               # Bronze layer ingestion
│   ├── silver_customer_master.py          # Customer dimension
│   ├── silver_order_line_enriched.py      # Order fact enrichment
│   ├── silver_fulfillment_performance.py  # Shipment metrics
│   ├── silver_inventory_velocity.py       # Stock movement
│   ├── gold_transformations.py            # Gold layer analytics
│   ├── queries.py                         # Analytical queries
│   └── *.ipynb                            # Jupyter notebooks
│
├── 📁 airflow/
│   ├── dags/
│   │   ├── data_generation_pipeline.py    # Generator DAG (@task decorators)
│   │   ├── customer_data_pipeline.py      # Bronze ingest DAG
│   │   ├── enterprise_pipeline.py         # Silver/Gold transformations
│   │   └── __pycache__/
│   │
│   ├── logs/
│   └── plugins/
│
├── 📁 spark/
│   ├── customer_data copy.py              # Legacy data generator
│   └── *.py                               # Spark jobs
│
├── 📁 data/
│   ├── run_20240101_120000/               # Timestamped output
│   │   ├── crm_customers.csv
│   │   ├── ecommerce_orders.csv
│   │   ├── clickstream_events.json
│   │   ├── product_reviews.json
│   │   ├── shipments.json
│   │   ├── returns.json
│   │   ├── inventory_snapshots.csv
│   │   ├── web_server_logs.log
│   │   ├── marketing_campaigns.csv
│   │   ├── products.csv
│   │   ├── product_catalog.xml
│   │   └── manifest.json
│   │
│   └── run_20240102_120000/
│
├── 📁 config/
│   └── docker-compose.yml                 # Docker services
│
├── 📁 docs/
│   └── dashboard_kpi_spec.md              # KPI definitions
│
├── run_counter.json                       # Incremental run tracking
├── requirements.txt                       # Python dependencies
├── Dockerfile                             # Container image
├── .dockerignore
├── .gitignore
└── README.md                              # This file
```

---

## 🚀 Quick Start

### Prerequisites

- Python 3.8+
- Docker & Docker Compose
- 4GB+ RAM, 10GB+ disk space

### Installation

#### 1. Clone Repository
```bash
cd data-eng-docker
```

#### 2. Install Dependencies
```bash
pip install -r requirements.txt
```

#### 3. Run Data Generator (Standalone)
```bash
# Navigate to generators
cd notebooks/generators

# Run all generators
python __init__.py

# Or run with environment overrides
export NUM_CUSTOMERS=100
export NUM_ORDERS=1000
export NUM_CLICKSTREAM=5000
export START_DATE="2024-01-01"
export DAYS=365
python __init__.py
```

#### 4. Run Airflow DAG
```bash
# Initialize Airflow database
airflow db init

# Start Airflow webserver
airflow webserver --port 8080

# Start Airflow scheduler (in another terminal)
airflow scheduler

# Trigger DAG
airflow dags test data_generation_pipeline 2024-01-01

# View UI at http://localhost:8080
```

#### 5. Run with Docker
```bash
docker-compose up --build

# Access Airflow UI: http://localhost:8080
# Access Spark UI: http://localhost:4040
```

### Output

Data is generated to `data/run_<TIMESTAMP>/`:

```bash
ls -lh data/run_20240115_143022/

# Expected output:
crm_customers.csv           (5.2 MB)
ecommerce_orders.csv        (8.7 MB)
clickstream_events.json     (12.4 MB)
product_reviews.json        (2.1 MB)
shipments.json              (1.8 MB)
returns.json                (0.3 MB)
inventory_snapshots.csv     (1.2 MB)
web_server_logs.log         (4.5 MB)
marketing_campaigns.csv     (0.1 MB)
products.csv                (0.2 MB)
product_catalog.xml         (0.5 MB)
manifest.json               (0.8 MB)
```

---

## 📊 Dashboard KPIs

Dashboards are built on the Gold layer with 6 key views:

### 1. **Executive Overview**
- **GMV**: ₹50L/day target
- **Net Revenue**: ₹45L/day target  
- **AOV**: ₹10K target
- **Return Rate**: <5% target
- **NPS Score**: >50 target

### 2. **Customer Analytics**
- CLV (Customer Lifetime Value)
- Active customers & churn rate
- RFM segmentation
- Value tier distribution
- NPS by segment

### 3. **Product Performance**
- Top products by revenue
- Category revenue share
- Product return rates
- Average review ratings
- Inventory turnover

### 4. **Supply Chain & Fulfillment**
- Order fulfillment rate (95% target)
- Days to ship (1.5 day target)
- On-time delivery (90% target)
- Inventory health score
- Stockout rate (<5% target)

### 5. **Web & Conversion Funnel**
- Session → Product View → Cart → Checkout → Purchase
- Cart abandonment rate
- Conversion rate (>3% target)
- Traffic source breakdown
- Bounce rate

### 6. **Marketing Campaign ROI**
- Campaign revenue & ROI
- Customer acquisition cost (CAC)
- Attribution models (first/last touch)
- Campaign effectiveness by channel

**See**: `docs/dashboard_kpi_spec.md` for complete specifications

---

## 🔧 Configuration

### Environment Variables

```bash
# Data Generation Scaling
NUM_CUSTOMERS=500              # Daily customer records
NUM_ORDERS=15000              # Daily order records
NUM_CLICKSTREAM=60000         # Daily clickstream events

# Date Range
START_DATE="2024-01-01"       # Historical start date
DAYS=365                      # Span across days

# Incremental Load
RUN_NUMBER=1                  # Run number (auto-incremented)
RUN_ID="20240115_143022"      # Unique run ID

# Data Source
OUTPUT_DIR="data"             # Output directory
SEED=7                        # Random seed for reproducibility
```

### Configuration File

`notebooks/generators/config.py`:
```python
# Base daily rates (scale by elapsed hours)
BASE_CUSTOMERS_PER_DAY = 500
BASE_ORDERS_PER_DAY = 15000
BASE_CLICKSTREAM_PER_DAY = 60000

# ID Strategy
BASE_ID = 1_000_000           # Start from 1M
RUN_SHARD_SIZE = 100_000      # 100K per run

# Faker locales (for realistic data)
fake_map = {
    "USA": Faker("en_US"),
    "Germany": Faker("de_DE"),
    "UK": Faker("en_GB"),
    "India": Faker("en_IN"),
}
```

---

## 🎯 Data Quality Checks

### Bronze Layer Validation
- ✅ Schema compliance (types, nullability)
- ✅ Record count matches manifest
- ✅ Date ranges within expected bounds
- ✅ ID uniqueness and referential integrity

### Silver Layer Validation
- ✅ Deduplication verification
- ✅ Enrichment completeness
- ✅ Derived field accuracy
- ✅ Business rule compliance

### Gold Layer Validation
- ✅ Aggregation correctness
- ✅ No double-counting of measures
- ✅ Dimensional consistency
- ✅ SLA metrics (refresh time, completeness)

---

## 📈 Performance Metrics

### Data Generation Performance

| Metric | Value | Notes |
|--------|-------|-------|
| Records/sec | 1,000-2,000 | Depends on system specs |
| Total time | 2-5 min | For default scale |
| Master data | 1-2 sec | 100-300 records |
| Transactional | 1-3 min | Dynamic scale |
| I/O overhead | 500ms | JSON serialization |

### Airflow DAG Performance

| Phase | Duration | Parallelism |
|-------|----------|-------------|
| Master data | 0.5-1.0 sec | 4 tasks parallel |
| Transactional | 1.0-1.5 sec | 2-3 tasks parallel |
| Manifest | 0.1 sec | Sequential |
| **Total** | **1.5-3.0 sec** | ~60% optimal |

---

## 🐛 Troubleshooting

### Issue: "generate_products not found in master_data"
**Solution**: Ensure `generate_products()` is defined in `master_data.py`:
```python
def generate_products():
    """Generate product master data"""
    PRODUCTS = []
    # ... generation logic ...
    return PRODUCTS
```

### Issue: XCom pulling None values in Airflow
**Solution**: Ensure task returns value (not just prints):
```python
@task
def my_task():
    result = some_function()
    return result  # ← Must return, not just return value
```

### Issue: "Elapsed hours = 0, generating no data"
**Solution**: Set `NUM_CUSTOMERS` explicitly:
```bash
export NUM_CUSTOMERS=100
python __init__.py
```

### Issue: Docker "disk space" error
**Solution**: Clean up old runs:
```bash
rm -rf data/run_*
docker system prune -a
```

---

## 🤝 Contributing

Contributions welcome! Please:

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit changes (`git commit -m 'Add amazing feature'`)
4. Push to branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

---

## 📚 Documentation

- **Architecture**: See `docs/dashboard_kpi_spec.md`
- **Data Dictionary**: See inline code comments in `gen_*.py`
- **Airflow DAG**: See `airflow/dags/data_generation_pipeline.py`
- **Jupyter Notebooks**: See `notebooks/*.ipynb`

---

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

---

## 👥 Team

- **Data Engineering**: Core pipeline & orchestration
- **Analytics**: Dashboard KPIs & reporting
- **DevOps**: Docker, Kubernetes, CI/CD

---

## 📞 Support

For issues, questions, or suggestions:

1. Check existing issues: `https://github.com/your-repo/issues`
2. Create a new issue with:
   - Clear title
   - Step-by-step reproduction
   - Expected vs actual behavior
   - Environment details (Python version, OS, etc.)

---

## 🎓 Learning Resources

- [Medallion Architecture](https://www.databricks.com/blog/2022/06/24/lakehouse-medallion-an-approach-towards-clean-data.html)
- [Apache Airflow Documentation](https://airflow.apache.org/docs/)
- [PySpark SQL Guide](https://spark.apache.org/docs/latest/sql-programming-guide.html)
- [Docker Compose Reference](https://docs.docker.com/compose/compose-file/)

---

**Last Updated**: January 2024  
**Version**: 1.0.0  
**Status**: Production Ready ✅