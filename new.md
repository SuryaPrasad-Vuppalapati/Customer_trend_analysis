# Great Expectations Configuration & Data Validation Documentation

## Table of Contents
1. [Configuration Overview](#configuration-overview)
2. [Stores Configuration](#stores-configuration)
3. [Data Docs](#data-docs)
4. [Fluent Datasources](#fluent-datasources)
5. [What We're Validating](#what-were-validating)
6. [Validation Flow](#validation-flow)
7. [Integration with Airflow DAG](#integration-with-airflow-dag)

---

## Configuration Overview

### Purpose
Great Expectations (GX) v1.x is a data validation framework that ensures **data quality** before it enters your machine learning pipeline. It validates incoming cloud outage incident reports against a set of defined expectations (rules).

### Key Configuration
```yaml
config_version: 4.0
```
- Latest GX v1.x syntax
- Enables modern fluent datasource API and validation definitions

### Environment Configuration
```yaml
config_variables_file_path: uncommitted/config_variables.yml
```
- Stores sensitive credentials (database passwords, API keys)
- Kept in `uncommitted/` directory (not version controlled for security)
- Supports environment variable substitution: `${MY_VARIABLE}`

### Custom Extensions
```yaml
plugins_directory: plugins/
```
- Optional: Custom Python modules for extending GX behavior
- Useful for custom expectations or validators specific to your domain

---

## Stores Configuration

Stores are persistent file locations where GX artifacts and results are saved.

### 1. Expectations Store

```yaml
expectations_store:
  class_name: ExpectationsStore
  store_backend:
    class_name: TupleFilesystemStoreBackend
    base_directory: expectations/
```

**Purpose**: Persists expectation suite definitions

**Storage Location**: `gx/expectations/`

**What's Stored**:
- JSON files containing validation rules
- Example filename: `ingestion_suite__20260326.json`

**Content Example**:
```json
{
  "name": "ingestion_suite",
  "expectations": [
    {
      "type": "expect_column_to_exist",
      "kwargs": {"column": "cloud_provider"}
    },
    {
      "type": "expect_column_values_to_not_be_null",
      "kwargs": {"column": "number_of_customers_affected"}
    },
    {
      "type": "expect_column_values_to_be_between",
      "kwargs": {
        "column": "ticket_count",
        "min_value": 0
      }
    }
  ]
}
```

---

### 2. Validation Results Store

```yaml
validation_results_store:
  class_name: ValidationResultsStore
  store_backend:
    class_name: TupleFilesystemStoreBackend
    base_directory: uncommitted/validations/
```

**Purpose**: Stores results from each validation run

**Storage Location**: `gx/uncommitted/validations/`

**Why `uncommitted/`?**: Results are ephemeral and change with each run. No need to version control.

**What's Stored**:
- Pass/fail counts for each expectation
- Individual row-level failures
- Validation timestamps and execution metadata

**Result Example**:
```json
{
  "meta": {
    "run_id": "batch_019_20260326_142530",
    "batch_definition_name": "whole"
  },
  "statistics": {
    "evaluated_expectations": 8,
    "successful_expectations": 7,
    "unsuccessful_expectations": 1,
    "success_percentage": 87.5
  },
  "results": [
    {
      "expectation_config": {
        "expectation_type": "expect_column_values_to_not_be_null",
        "kwargs": {"column": "ticket_count"}
      },
      "success": false,
      "result": {
        "element_count": 1500,
        "unexpected_count": 45,
        "unexpected_percent": 3.0
      }
    }
  ]
}
```

---

### 3. Checkpoint Store

```yaml
checkpoint_store:
  class_name: CheckpointStore
  store_backend:
    class_name: TupleFilesystemStoreBackend
    suppress_store_backend_id: true
    base_directory: checkpoints/
```

**Purpose**: Stores reusable checkpoint configurations

**Storage Location**: `gx/checkpoints/`

**What's a Checkpoint?**: A checkpoint is a bundled validation configuration that:
- Specifies **which data** to validate (batch definition)
- Specifies **which rules** to apply (expectation suite)
- Defines **post-validation actions** (build docs, send alerts, etc.)

**Example Checkpoint Created in Your DAG**:
```yaml
name: outage_data_checkpoint_batch_019
validation_definitions:
  - ingestion_validation_def_batch_019

# Actions executed after validation:
actions:
  - name: store_validation_result
  - name: build_data_docs
  - name: send_alert_on_failure  # Custom action
```

---

### 4. Validation Definition Store

```yaml
validation_definition_store:
  class_name: ValidationDefinitionStore
  store_backend:
    class_name: TupleFilesystemStoreBackend
    base_directory: validation_definitions/
```

**Purpose**: Stores validation definition objects

**Storage Location**: `gx/validation_definitions/`

**What's a Validation Definition?**: Links:
- A **batch of data** (your incoming CSV)
- An **expectation suite** (the rules to check)
- Acts as input to checkpoints

**Example Structure**:
```yaml
name: ingestion_validation_def_batch_019
data:
  datasource_name: ingestion_pandas
  asset_name: batch_batch_019.csv
  batch_definition: whole
suite: ingestion_suite
```

---

### 5. Store Registration

```yaml
expectations_store_name: expectations_store
validation_results_store_name: validation_results_store
checkpoint_store_name: checkpoint_store
```

These lines tell GX which stores to use by default when you run validations.

---

## Data Docs

```yaml
data_docs_sites:
  local_site:
    class_name: SiteBuilder
    show_how_to_buttons: true
    store_backend:
      class_name: TupleFilesystemStoreBackend
      base_directory: uncommitted/data_docs/local_site/
    site_index_builder:
      class_name: DefaultSiteIndexBuilder
```

### Purpose
Generates **interactive HTML reports** for data quality visualization

### Generated Content
- Expectation suite documentation (all validation rules)
- Validation result reports (pass/fail counts per batch)
- Data quality metrics and historical trends
- Profiling statistics (min, max, mean, etc.)

### Location
`gx/uncommitted/data_docs/local_site/`

### Access
[http://localhost:8090](http://localhost:8090) (via documentation server)

### Generated File Structure
```
data_docs/local_site/
├── index.html                          # Main dashboard
├── expectations/
│   └── ingestion_suite.html           # All validation rules
├── validations/
│   ├── batch_019_20260326.html        # Run results (2026-03-26)
│   ├── batch_020_20260327.html        # Run results (2026-03-27)
│   └── batch_021_20260328.html        # Run results (2026-03-28)
└── profiling/
    └── ingestion_pandas.html          # Data statistics
```

### Example Data Docs Page
```html
<!-- Expectation Suite Documentation -->
<h1>ingestion_suite</h1>

<table>
  <thead>
    <tr>
      <th>Expectation</th>
      <th>Column</th>
      <th>Status</th>
      <th>Last Run</th>
    </tr>
  </thead>
  <tbody>
    <tr>
      <td>expect_column_to_exist</td>
      <td>cloud_provider</td>
      <td>✓ PASS</td>
      <td>2026-03-26 14:25</td>
    </tr>
    <tr>
      <td>expect_column_values_to_not_be_null</td>
      <td>ticket_count</td>
      <td>✗ FAIL (3% null)</td>
      <td>2026-03-26 14:25</td>
    </tr>
  </tbody>
</table>
```

---

## Fluent Datasources

```yaml
fluent_datasources:
  ingestion_pandas:
    type: pandas
    id: 18c021fa-05a2-4741-b424-07469ad7bd8c
    assets:
      batch_batch_019.csv:
        type: dataframe
        id: c8d7ab8c-3bf3-4828-a282-4fceffa91b7b
        batch_metadata: {}
        batch_definitions:
          whole:
            id: a0a680ee-15dc-47bb-bb2b-41cbf9970d2e
            partitioner:
```

### Purpose
Defines how GX connects to and registers your data

### Structure Hierarchy

```
Datasource: ingestion_pandas
  ├── Type: pandas (in-memory DataFrames)
  ├── ID: 18c021fa-05a2-4741-b424-07469ad7bd8c
  │
  └── Asset: batch_batch_019.csv
      ├── Type: dataframe
      ├── ID: c8d7ab8c-3bf3-4828-a282-4fceffa91b7b
      │
      └── Batch Definition: whole
          ├── ID: a0a680ee-15dc-47bb-bb2b-41cbf9970d2e
          └── Partitioner: (validate entire dataset at once)
```

### How It Works in Your Pipeline

1. **CSV arrives** → `data/raw/outage_data_batch_019.csv`
2. **DAG loads it** → `df = pd.read_csv(...)`
3. **GX registers it** → Creates new asset in `ingestion_pandas` datasource
4. **Batch created** → Links dataframe to batch definition
5. **Validation runs** → Applies `ingestion_suite` expectations
6. **Results stored** → `uncommitted/validations/`

### Context ID
```yaml
data_context_id: 1b3b4b5d-c079-4340-81a9-faea1263772a
```
- Unique identifier for your GX project
- Used for telemetry and tracking

---

## What We're Validating

### Overview
Your pipeline validates **incoming cloud outage incident reports** before they enter the ML prediction model. This ensures clean, consistent data for training and inference.

---

### Validation 1: Column Existence ✓

**Rule**: All required columns must be present

**Code**:
```python
expectations = [
    ExpectColumnToExist(column=col) 
    for col in REQUIRED_COLUMNS
]
```

**Required Columns**:
- `incident_id` — Unique incident identifier
- `cloud_provider` — Which cloud (AWS, Azure, GCP, etc.)
- `start_time` — When outage began
- `end_time` — When outage resolved
- `duration_minutes` — Total outage duration
- `service_affected` — Which service was down
- `number_of_customers_affected` — Impact scale
- `ticket_count` — Support tickets created
- `status` — Current status (ongoing, resolved)

**Failure Scenario**:
```
✗ FAIL: Column "cloud_provider" does not exist
```

**Why It Matters**: 
- Downstream ML models expect these columns
- Missing data breaks feature engineering
- Early detection prevents pipeline crashes

**Example Data**:
```
Batch Data:
| incident_id | cloud_provider | start_time | ... |
|-------------|----------------|------------|-----|
| INC-001     | AWS            | 2026-03-26 | ... | ✓ PASS
| INC-002     | Azure          | 2026-03-26 | ... | ✓ PASS

Missing column: "ticket_count"
Result: ✗ FAIL
```

---

### Validation 2: Non-Null Values ✓

**Rule**: Critical columns cannot contain NULL/missing values

**Code**:
```python
if "number_of_customers_affected" in columns:
    expectations.append(
        ExpectColumnValuesToNotBeNull(
            column="number_of_customers_affected"
        )
    )
```

**Columns Checked**:
- `number_of_customers_affected` — Cannot be unknown
- `ticket_count` — Must know support volume

**Failure Scenario**:
```
✗ FAIL: 3% of ticket_count values are NULL (45 out of 1500 rows)
```

**Example Data**:
```
Batch Data:
| incident_id | number_of_customers_affected |
|-------------|------------------------------|
| INC-001     | 1500                         | ✓ PASS
| INC-002     | NULL                         | ✗ FAIL (missing data)
| INC-003     | 2300                         | ✓ PASS
```

**Why It Matters**:
- A NULL customer count breaks ML feature engineering
- Can't predict impact without knowing affected users
- Indicates incomplete data entry

---

### Validation 3: Valid Value Ranges ✓

**Rule**: Numeric values must fall within logical bounds

**Code**:
```python
if "ticket_count" in columns:
    expectations.append(
        ExpectColumnValuesToBeBetween(
            column="ticket_count", 
            min_value=0
        )
    )
```

**Range Checks**:
| Column | Min | Max | Logic |
|--------|-----|-----|-------|
| `ticket_count` | 0 | ∞ | Can't have negative tickets |
| `duration_minutes` | 0 | 100,000 | Max ~69 days (unrealistic beyond) |
| `number_of_customers_affected` | 0 | ∞ | Can't affect negative customers |

**Failure Scenario**:
```
✗ FAIL: ticket_count has values < 0 (min allowed: 0)
  Unexpected values: [-10, -5, -1]
  Count: 3 rows
```

**Example Data**:
```
Batch Data:
| incident_id | ticket_count | duration_minutes |
|-------------|--------------|------------------|
| INC-001     | 45           | 120              | ✓ PASS
| INC-002     | -10          | 80               | ✗ FAIL (negative)
| INC-003     | 0            | 150,000          | ✗ FAIL (too long)
| INC-004     | 67           | 45               | ✓ PASS
```

**Why It Matters**:
- Ticket counts can't be negative (physical impossibility)
- Outlier durations indicate sensor errors or data corruption
- Prevents garbage data from poisoning ML model

---

### Validation 4: Categorical Validity ✓

**Rule**: Categorical columns must contain only approved values

**Code**:
```python
if "cloud_provider" in columns:
    expectations.append(
        ExpectColumnValuesToBeInSet(
            column="cloud_provider",
            value_set=list(VALID_CLOUD_PROVIDERS),
        )
    )
```

**Valid Cloud Providers**:
- `AWS` — Amazon Web Services
- `Azure` — Microsoft Azure
- `GCP` — Google Cloud Platform
- `DigitalOcean` — DigitalOcean
- `On-Premises` — Self-hosted

**Failure Scenario**:
```
✗ FAIL: cloud_provider contains invalid values
  Unexpected values: ['CloudFlare', 'Heroku', 'IBM Cloud']
  Count: 7 rows
```

**Example Data**:
```
Batch Data:
| incident_id | cloud_provider  |
|-------------|-----------------|
| INC-001     | AWS             | ✓ PASS
| INC-002     | Azure           | ✓ PASS
| INC-003     | CloudFlare      | ✗ FAIL (not in valid set)
| INC-004     | aws             | ✗ FAIL (case mismatch)
| INC-005     | GCP             | ✓ PASS
```

**Why It Matters**:
- Your ML model only knows 5 cloud providers
- Unknown provider breaks feature encoding
- Prevents one-hot encoding from creating unexpected dimensions
- Maintains consistent feature space across all batches

---

### Validation 5: Data Type Validation ✓

**Rule**: Columns must contain correct data types

**Code** (custom row-level check):
```python
# Check if numeric columns are actually numeric
for col in numeric_cols:
    if df[col].dtype not in ['int64', 'float64']:
        return False, f"Column '{col}' is not numeric"
```

**Type Expectations**:
| Column | Expected Type | Example |
|--------|---------------|---------|
| `ticket_count` | Integer | `45` (not `"45"`) |
| `duration_minutes` | Float | `120.5` |
| `start_time` | DateTime | `2026-03-26 14:25:00` |
| `cloud_provider` | String | `"AWS"` |

**Failure Scenario**:
```
✗ FAIL: ticket_count contains non-numeric values
  Sample: ['forty-five', '3.5.2', 'N/A']
```

**Example Data**:
```
Batch Data:
| incident_id | ticket_count |
|-------------|--------------|
| INC-001     | 45           | ✓ PASS (integer)
| INC-002     | "forty-five"  | ✗ FAIL (string)
| INC-003     | 3.7          | ✓ PASS (float)
| INC-004     | NULL         | ✗ FAIL (null)
```

**Why It Matters**:
- ML models expect numeric inputs for math operations
- A string value breaks matrix multiplication
- Type mismatches cause runtime exceptions

---

### Validation 6: Outlier Detection ✓

**Rule**: Statistical anomalies are flagged for review

**Code** (custom statistical check):
```python
# Flag values > mean + 3 standard deviations
mean = df['duration_minutes'].mean()
std = df['duration_minutes'].std()
threshold = mean + (3 * std)

if (df['duration_minutes'] > threshold).any():
    return False, f"Outliers detected (threshold: {threshold})"
```

**Why Check for Outliers?**
- Sensor malfunctions
- Data entry typos (150 → 15000)
- Actual rare events (legitimate but noteworthy)

**Example Data** (based on historical stats):
```
Historical distribution:
  Mean: 120 minutes
  Std Dev: 45 minutes
  Threshold (mean + 3σ): 120 + 135 = 255 minutes

Current batch:
| incident_id | duration_minutes |
|-------------|------------------|
| INC-001     | 45               | ✓ PASS (normal)
| INC-002     | 15,000           | ⚠️ WARN (extreme outlier: 58x mean)
| INC-003     | 250              | ✓ PASS (within threshold)
```

**Interpretation**:
- INC-002's 15,000-minute outage = **~10.4 days**
- Statistically rare (only 0.15% chance under normal distribution)
- Likely causes:
  - Data entry error: `150` → `15000` (misplaced decimal)
  - Sensor malfunction: stuck at maximum value
  - Legitimate but catastrophic outage (investigate!)

**Why It Matters**:
- Prevents garbage data from skewing ML predictions
- Alerts analysts to potential data quality issues
- Enables manual review of suspicious records

---

## Validation Flow

### Complete Validation Pipeline

```
┌────────────────────────────────────────┐
│  1. RAW DATA ARRIVES                   │
│  File: data/raw/batch_019.csv          │
│  ~1500 rows of outage incidents        │
└──────────────┬─────────────────────────┘
               │
               ▼
┌────────────────────────────────────────┐
│  2. LOAD INTO PANDAS                   │
│  df = pd.read_csv('batch_019.csv')     │
│  Shape: (1500, 9) columns              │
└──────────────┬─────────────────────────┘
               │
               ▼
┌────────────────────────────────────────┐
│  3. ROW-LEVEL VALIDATION               │
│  (Custom Python checks)                │
│                                        │
│  ✓ Completeness check                  │
│  ✓ Type validation                     │
│  ✓ Range validation                    │
│  ✓ Categorical checks                  │
│  ✓ Outlier detection                   │
└──────────────┬─────────────────────────┘
               │
        ┌──────┴──────────┐
        ▼                 ▼
    ✓ PASS          ✗ FAIL (95 rows)
    (1405 rows)          │
        │                ▼
        │         ┌─────────────────────┐
        │         │ Save to:            │
        │         │ bad_data/           │
        │         │ batch_019_reject.   │
        │         │ parquet             │
        │         │                     │
        │         │ (for review)        │
        │         └─────────────────────┘
        │
        ▼
┌────────────────────────────────────────┐
│  4. INITIALIZE GX CONTEXT              │
│  context = gx.get_context(...)         │
│  datasource = ingestion_pandas         │
└──────────────┬─────────────────────────┘
               │
               ▼
┌────────────────────────────────────────┐
│  5. REGISTER DATA WITH GX              │
│  asset = datasource.add_dataframe_     │
│          asset(name=batch_019)         │
│  batch_def = asset.add_batch_          │
│              definition_whole()        │
└──────────────┬─────────────────────────┘
               │
               ▼
┌────────────────────────────────────────┐
│  6. CREATE EXPECTATION SUITE           │
│  suite = ExpectationSuite(             │
│    name="ingestion_suite"              │
│  )                                     │
│  suite.expectations = [                │
│    expect_column_to_exist(...),        │
│    expect_column_values_to_not_be_null │
│    ...                                 │
│  ]                                     │
└──────────────┬─────────────────────────┘
               │
               ▼
┌────────────────────────────────────────┐
│  7. CREATE VALIDATION DEFINITION       │
│  vd = ValidationDefinition(            │
│    name="batch_019_validation",        │
│    data=batch_def,                     │
│    suite=suite                         │
│  )                                     │
└──────────────┬─────────────────────────┘
               │
               ▼
┌────────────────────────────────────────┐
│  8. CREATE CHECKPOINT                  │
│  checkpoint = Checkpoint(              │
│    name="batch_019_checkpoint",        │
│    validation_definitions=[vd]         │
│  )                                     │
└──────────────┬─────────────────────────┘
               │
               ▼
┌────────────────────────────────────────┐
│  9. RUN CHECKPOINT                     │
│  result = checkpoint.run(              │
│    batch_parameters={                  │
│      "dataframe": df                   │
│    }                                   │
│  )                                     │
└──────────────┬─────────────────────────┘
               │
               ▼
┌────────────────────────────────────────┐
│  10. EVALUATE RESULTS                  │
│  success = result.success              │
│  (bool: all expectations passed?)      │
└──────────────┬─────────────────────────┘
               │
        ┌──────┴──────────────────┐
        ▼                         ▼
    ✓ SUCCESS            ✗ FAILURE
    (All 8 pass)         (≥1 failed)
        │                     │
        ▼                     ▼
┌──────────────────┐  ┌────────────────────┐
│ Store in:        │  │ ALERT TRIGGERED    │
│ good_data/       │  │                    │
│ batch_019.       │  │ ⚠️ Send Teams msg  │
│ parquet          │  │ ⚠️ Log to Airflow  │
│                  │  │ ⚠️ Email analysts  │
│ (ready for ML)   │  │ ⚠️ Create JIRA    │
│                  │  │    ticket          │
└────────┬─────────┘  └────────┬───────────┘
         │                     │
         ▼                     ▼
┌──────────────────┐  ┌────────────────────┐
│ 11. VALIDATION   │  │ 11. VALIDATION     │
│     RESULTS      │  │     RESULTS        │
│ → validation_    │  │ → validation_      │
│   results_store/ │  │   results_store/   │
│   (JSON)         │  │   (JSON)           │
└────────┬─────────┘  └────────┬───────────┘
         │                     │
         ▼                     ▼
┌──────────────────┐  ┌────────────────────┐
│ 12. BUILD DATA   │  │ 12. BUILD DATA     │
│     DOCS         │  │     DOCS           │
│ → data_docs/     │  │ → data_docs/       │
│   local_site/    │  │   local_site/      │
│ (HTML report)    │  │ (HTML report)      │
└────────┬─────────┘  └────────┬───────────┘
         │                     │
         ▼                     ▼
┌──────────────────┐  ┌────────────────────┐
│ 13. ML PIPELINE  │  │ 13. MANUAL REVIEW  │
│ Proceed to       │  │ Data scientist     │
│ training/        │  │ investigates       │
│ prediction       │  │ failures           │
│ (1405 valid rows)│  │ and corrects       │
└──────────────────┘  └────────────────────┘
```

---

## Integration with Airflow DAG

### Complete `validate_data()` Task Implementation

```python
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime
import pandas as pd
import great_expectations as gx
from great_expectations.expectations import (
    ExpectColumnToExist,
    ExpectColumnValuesToBeBetween,
    ExpectColumnValuesToBeInSet,
    ExpectColumnValuesToNotBeNull,
)

# Configuration
GX_ROOT_DIR = "/path/to/gx"
REQUIRED_COLUMNS = [
    "incident_id", "cloud_provider", "start_time", "end_time",
    "duration_minutes", "service_affected", "number_of_customers_affected",
    "ticket_count", "status"
]
VALID_CLOUD_PROVIDERS = {"AWS", "Azure", "GCP", "DigitalOcean", "On-Premises"}

@task()
def validate_data(file_info: dict) -> dict:
    """
    Validate incoming cloud outage data using Great Expectations.
    
    Args:
        file_info: Dict with keys:
            - 'filename': 'batch_019.csv'
            - 'file_path': '/data/raw/batch_019.csv'
            - 'data_json': JSON string of data
    
    Returns:
        Dict with validation metadata:
            - 'valid_count': rows passed validation
            - 'invalid_count': rows failed validation
            - 'success': boolean (all expectations passed?)
            - 'validation_result_url': link to data docs
    """
    
    # Extract inputs
    filename = file_info['filename']
    data_json = file_info['data_json']
    
    # ============================================================
    # STEP 1: Load data
    # ============================================================
    df = pd.read_json(data_json, orient="records")
    print(f"Loaded {len(df)} rows from {filename}")
    
    # ============================================================
    # STEP 2: Row-level validation (completeness, type, range)
    # ============================================================
    invalid_rows = []
    
    for idx, row in df.iterrows():
        errors = []
        
        # Completeness check
        for col in REQUIRED_COLUMNS:
            if col not in df.columns:
                errors.append(f"Missing column: {col}")
            elif pd.isna(row.get(col)):
                errors.append(f"Null value in {col}")
        
        # Type validation
        if "ticket_count" in df.columns:
            try:
                float(row["ticket_count"])
            except (ValueError, TypeError):
                errors.append("ticket_count not numeric")
        
        # Range validation
        if "ticket_count" in df.columns and pd.notna(row["ticket_count"]):
            if float(row["ticket_count"]) < 0:
                errors.append("ticket_count < 0")
        
        if "duration_minutes" in df.columns and pd.notna(row["duration_minutes"]):
            duration = float(row["duration_minutes"])
            if duration < 0 or duration > 100000:
                errors.append(f"duration_minutes out of range: {duration}")
        
        # Categorical validation
        if "cloud_provider" in df.columns:
            if row["cloud_provider"] not in VALID_CLOUD_PROVIDERS:
                errors.append(f"Invalid cloud_provider: {row['cloud_provider']}")
        
        # Outlier detection
        if "duration_minutes" in df.columns:
            mean = df["duration_minutes"].astype(float).mean()
            std = df["duration_minutes"].astype(float).std()
            if pd.notna(row["duration_minutes"]):
                val = float(row["duration_minutes"])
                if val > mean + (3 * std):
                    errors.append(f"Outlier: duration_minutes = {val}")
        
        if errors:
            invalid_rows.append({
                "row_index": idx,
                "incident_id": row.get("incident_id"),
                "errors": errors
            })
    
    valid_count = len(df) - len(invalid_rows)
    invalid_count = len(invalid_rows)
    
    print(f"Row-level validation: {valid_count} valid, {invalid_count} invalid")
    
    # ============================================================
    # STEP 3: Initialize Great Expectations context
    # ============================================================
    context = gx.get_context(mode="file", project_root_dir=GX_ROOT_DIR)
    
    # ============================================================
    # STEP 4: Register data with GX
    # ============================================================
    datasource = context.data_sources.add_or_update_pandas(
        name="ingestion_pandas"
    )
    asset = datasource.add_dataframe_asset(
        name=f"batch_{filename.split('_')[-1].split('.')[0]}"
    )
    batch_def = asset.add_batch_definition_whole_dataframe(name="whole")
    
    # ============================================================
    # STEP 5: Define expectations suite
    # ============================================================
    expectations = []
    
    # Expectation 1: Column existence
    for col in REQUIRED_COLUMNS:
        expectations.append(ExpectColumnToExist(column=col))
    
    # Expectation 2: Non-null values (for critical columns)
    if "number_of_customers_affected" in df.columns:
        expectations.append(
            ExpectColumnValuesToNotBeNull(column="number_of_customers_affected")
        )
    
    if "ticket_count" in df.columns:
        expectations.append(
            ExpectColumnValuesToNotBeNull(column="ticket_count")
        )
    
    # Expectation 3: Value ranges
    if "ticket_count" in df.columns:
        expectations.append(
            ExpectColumnValuesToBeBetween(
                column="ticket_count",
                min_value=0,
                strict_min=False
            )
        )
    
    if "duration_minutes" in df.columns:
        expectations.append(
            ExpectColumnValuesToBeBetween(
                column="duration_minutes",
                min_value=0,
                max_value=100000,
                strict_min=False,
                strict_max=False
            )
        )
    
    # Expectation 4: Categorical values
    if "cloud_provider" in df.columns:
        expectations.append(
            ExpectColumnValuesToBeInSet(
                column="cloud_provider",
                value_set=list(VALID_CLOUD_PROVIDERS)
            )
        )
    
    # Create and save suite
    suite = gx.ExpectationSuite(name="ingestion_suite")
    suite.expectations = expectations
    suite = context.suites.add_or_update(suite)
    
    # ============================================================
    # STEP 6: Create validation definition
    # ============================================================
    vd_name = f"ingestion_validation_def_{filename.split('_')[-1].split('.')[0]}"
    vd = context.validation_definitions.add(
        gx.ValidationDefinition(
            name=vd_name,
            data=batch_def,
            suite=suite
        )
    )
    
    # ============================================================
    # STEP 7: Create checkpoint
    # ============================================================
    cp_name = f"outage_data_checkpoint_{filename.split('_')[-1].split('.')[0]}"
    checkpoint = context.checkpoints.add(
        gx.Checkpoint(
            name=cp_name,
            validation_definitions=[vd]
        )
    )
    
    # ============================================================
    # STEP 8: Run checkpoint
    # ============================================================
    checkpoint_result = checkpoint.run(
        batch_parameters={"dataframe": df}
    )
    
    # ============================================================
    # STEP 9: Evaluate results
    # ============================================================
    gx_success = checkpoint_result.success
    
    print(f"GX Validation Result: {'PASS' if gx_success else 'FAIL'}")
    
    # ============================================================
    # STEP 10: Build Data Docs (HTML reports)
    # ============================================================
    context.build_data_docs()
    docs_sites = context.get_docs_sites_urls()
    report_url = docs_sites[0].get("site_url", "") if docs_sites else ""
    
    # ============================================================
    # STEP 11: Prepare summary statistics
    # ============================================================
    summary = {
        "filename": filename,
        "total_rows": len(df),
        "valid_rows": valid_count,
        "invalid_rows": invalid_count,
        "validity_percentage": round((valid_count / len(df) * 100), 2),
        "gx_success": gx_success,
        "gx_expectations_total": len(expectations),
        "validation_report_url": report_url,
        "timestamp": datetime.now().isoformat()
    }
    
    # ============================================================
    # STEP 12: Save invalid rows for review
    # ============================================================
    if invalid_rows:
        invalid_df = pd.DataFrame(invalid_rows)
        invalid_df.to_parquet(
            f"/data/bad_data/{filename.split('.')[0]}_rejected.parquet"
        )
        print(f"Saved {len(invalid_rows)} invalid rows for review")
    
    # ============================================================
    # STEP 13: Save statistics to PostgreSQL
    # ============================================================
    pg_hook = PostgresHook(postgres_conn_id="postgres_default")
    
    insert_sql = """
    INSERT INTO data_validation_stats 
    (filename, total_rows, valid_rows, invalid_rows, 
     validity_percentage, gx_success, validation_timestamp)
    VALUES 
    (%s, %s, %s, %s, %s, %s, %s)
    """
    
    pg_hook.run(
        insert_sql,
        parameters=(
            filename,
            summary["total_rows"],
            summary["valid_rows"],
            summary["invalid_rows"],
            summary["validity_percentage"],
            summary["gx_success"],
            summary["timestamp"]
        )
    )
    
    print(f"Saved validation stats to PostgreSQL")
    
    return summary
```

### Integration with Downstream Tasks

```python
@task
def send_alerts(validation_summary: dict) -> None:
    """Send Teams notification if validation fails."""
    
    if not validation_summary["gx_success"]:
        message = f"""
        ⚠️ DATA VALIDATION FAILED
        
        File: {validation_summary['filename']}
        Valid: {validation_summary['valid_rows']} rows
        Invalid: {validation_summary['invalid_rows']} rows
        Success Rate: {validation_summary['validity_percentage']}%
        
        Review: {validation_summary['validation_report_url']}
        """
        
        teams_hook.send_message(message, priority="high")


@task
def split_and_save_data(validation_summary: dict, file_info: dict) -> None:
    """Route valid data to ML pipeline, invalid to review."""
    
    df = pd.read_json(file_info['data_json'], orient="records")
    
    if validation_summary["gx_success"]:
        # All data is good, save to ML input folder
        df.to_parquet("/data/good_data/{filename}.parquet")
    else:
        # Split into good/bad and save separately
        # Good data → ML pipeline
        # Bad data → Data quality review team
        pass
```

### Complete DAG Definition

```python
from airflow import DAG
from airflow.decorators import dag

@dag(
    dag_id="cloud_outage_prediction_dag",
    schedule_interval="@daily",
    start_date=datetime(2026, 3, 1),
    catchup=False,
    tags=["data-pipeline", "great-expectations"]
)
def cloud_outage_pipeline():
    
    # Load data from external source
    load_task = load_data()
    
    # Validate with GX
    validation = validate_data(load_task)
    
    # Send alerts if needed
    alerts = send_alerts(validation)
    
    # Split and save
    save_task = split_and_save_data(validation, load_task)
    
    # Continue to ML pipeline
    ml_task = train_or_predict_model(save_task)
    
    # Set dependencies
    load_task >> validation >> [alerts, save_task] >> ml_task

cloud_outage_dag = cloud_outage_pipeline()
```

---

## Summary Table

| Component | Purpose | Location | Example |
|-----------|---------|----------|---------|
| **Expectation Suite** | Validation rules | `expectations/` | `ingestion_suite.json` |
| **Validation Results** | Run outcomes | `uncommitted/validations/` | `batch_019.json` |
| **Checkpoints** | Reusable validations | `checkpoints/` | `outage_data_checkpoint_019.yml` |
| **Validation Definitions** | Data + Suite link | `validation_definitions/` | `ingestion_validation_def_019.yml` |
| **Data Docs** | HTML reports | `uncommitted/data_docs/` | `http://localhost:8090` |
| **Pandas Datasource** | Data connection | `great_expectations.yml` | `ingestion_pandas` |

---

## Key Takeaways

✅ **Column Existence** — Ensures required fields are present  
✅ **Non-Null Checks** — Prevents incomplete records  
✅ **Range Validation** — Catches physically impossible values  
✅ **Categorical Checks** — Enforces valid values (e.g., only 5 cloud providers)  
✅ **Type Validation** — Confirms numeric columns are actually numeric  
✅ **Outlier Detection** — Flags statistical anomalies  

**Result**: Only clean, validated data reaches your ML model → More accurate predictions 🎯
