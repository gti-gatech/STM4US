# SQL to Neptune Exporter - Implementation Summary

## Overview

A containerized Python application that continuously exports sidewalk and asset/defect data from MySQL to AWS Neptune-compatible CSV format. Runs as a daemon with scheduled daily updates at midnight.

## What Was Built

### 1. Core Application (`app.py`)
- **Continuous daemon process** with while loop running forever
- **Scheduled execution** at midnight daily using `schedule` library
- **Incremental updates** based on table timestamps
- **Full load support** via `FULL_LOAD` environment variable
- **Comprehensive error handling and logging** to `/app/aws.log`
- **Automatic S3 upload** using boto3

### 2. Configuration (``)
- **dbconfig.py**: MySQL connection settings and AWS configuration
- **neptuneconfig.py**: Neptune edge labels, node labels, and type annotations

### 3. SQL Queries (``)
Six query modules for different data types:
- **sidewalk.py**: `stm_ped_link` table queries
- **defects.py**: `stm_asset_defect_report` table queries
- **ramps.py**: `stm_ramps` table queries  
- **querycurbcuts.py**: `stm_curb_cut` table queries
- **crossings.py**: `stm_crossing` table queries
- **querybusstops.py**: `stm_bus_stop` table queries

Each has both full and incremental query variants.

### 4. Data Transformers (``)
- **linkidnormalizer.py**: Ports `normalize_link_id()` from Lambda
  - Converts link IDs: float → int → string
  - Maps asset link IDs to sidewalk link IDs
  
- **neptuneformatter.py**: Transforms SQL data to Neptune CSV format
  - `format_nodes()`: Creates OSM-NODE vertices from sidewalks
  - `format_sidewalk_edges()`: Creates bidirectional sidewalk edges
  - `format_defect_nodes_and_edges()`: Creates defect nodes and edges
  - Similar functions for ramps, curb cuts, crossings, bus stops

### 5. Utilities (``)
- **utiltimestamptracker.py**: Manages incremental update state
  - Stores last sync times in `/app/lastsynctimestamps.json`
  - Tracks timestamps per table
  
- **logger.py**: Configures logging
  - Writes to `/app/aws.log`
  - 10MB max size with 5 backup files (rotation)
  - Also outputs to console
  
- **utils3uploader.py**: Handles S3 uploads
  - Uses boto3 to upload CSVs
  - Configurable bucket and prefix

### 6. Container Setup
- **Dockerfile**: Python 3.11-slim based container
- **docker-compose.yml**: Easy deployment configuration
- **requirements.txt**: All Python dependencies

## Data Model

### Graph Structure
Pattern: `(sidewalk)-[RELATIONSHIP]->(asset_node)`

### Nodes Created:
1. **AdaPathNode**: Sidewalk intersection nodes
   - Properties: latitude, longitude
   - Extracted from sidewalk data (nodeA, nodeB)

2. **Asset Nodes**: One node per asset/defect
   - DefectNode
   - CurbNode
   - CurbCutNode
   - CrossingNode
   - BusStopNode

### Edges Created:
1. **GT/CE-SIDEWALK**: Sidewalk links (bidirectional)
   - Format: `sw{linkID}-{fromNode}-{toNode}`
   - Properties: length, type, dataset, timestamp

2. **Asset Edges**: From sidewalk to asset (following Lambda pattern)
   - GT/CE-SIDEWALK-DEFECT
   - GT/CE-SIDEWALK-CURB
   - GT/CE-SIDEWALK-CURB-CUT
   - GT/CE-SIDEWALK-CROSSING
   - GT/CE-SIDEWALK-BUS-STOP

## Key Features

### 1. Link ID Normalization
Replicates Lambda's `normalize_link_id()` function:
```python
def normalize_link_id(series):
    return series.astype('float').fillna(0).astype('int').astype('str')
```

Maps different asset link ID columns to sidewalk link IDs:
- `stmAssetDefectReportPedLinkID` → `stmAdaPathLinkID`
- `stmCurbPedLinkID` → `stmAdaPathLinkID`
- `stmCurbCutPedLinkID` → `stmAdaPathLinkID`
- `stmCrossingLinkID` → `stmAdaPathLinkID`
- `stmBusStopPedLinkID` → `stmAdaPathLinkID`

### 2. Incremental Updates
Tracks `created_at` or `LastUpdate` timestamps per table:
- Only queries rows with timestamps > last sync
- Updates timestamp file after successful export
- Configurable via `FULL_LOAD` environment variable

### 3. Neptune CSV Format
Follows Neptune bulk load requirements:
- Type annotations: `:String(single)`, `:Double(single)`, etc.
- Special columns: `~id`, `~from`, `~to`, `~label`
- Dataset ID: `area-1` (configurable)
- Timestamp: ISO format string

### 4. Bidirectional Sidewalk Edges
Each sidewalk link creates TWO edges:
- A→B: `sw{linkID}-{nodeA}-{nodeB}`
- B→A: `sw{linkID}-{nodeB}-{nodeA}`

### 5. Scheduled Execution
- Runs continuously as daemon
- Uses `schedule` library
- Executes at 00:00 (midnight) daily
- Timezone configurable via `TZ` environment variable

### 6. Error Handling & Logging
- Try/except blocks around all major operations
- Logs errors with full stack traces to `/app/aws.log`
- Continues running even if one export fails
- Log rotation to prevent disk fill

## Configuration

### Required Environment Variables
```bash
# MySQL
MYSQL_HOST=<database-host>
MYSQL_USER=username
MYSQL_PASSWORD=password
MYSQL_DATABASE=wheelchair_playback

# AWS
AWS_REGION=<aws-region>
S3_BUCKETS=<destination-bucket-1>,<destination-bucket-2>
S3_PREFIX=sql-neptune-import/

# Application
DATASET_ID=area-1
FULL_LOAD=false  # true for initial load
```

### AWS Credentials
Handled via standard boto3 credential chain:
- Environment variables (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`)
- IAM role (if running on EC2/ECS)
- AWS credentials file

## Deployment

### Using Podman (Recommended for your setup)
```bash
# Build
podman build -t sql-to-neptune-exporter .

# Run
podman run -d \
  --name neptune-exporter \
  -v $(pwd)/.env:/app/.env:Z \
  -v $(pwd)/output:/app/output:Z \
  sql-to-neptune-exporter

# View logs
podman logs -f neptune-exporter
```

### Using Docker
```bash
docker-compose up -d
docker-compose logs -f
```

## Output Files

Generated in `/app/output/`:
1. **nodes.csv**: All unique nodes
2. **edges.csv**: All relationships

Automatically uploaded to every configured bucket:
```
s3://{S3_BUCKET}/{S3_PREFIX}{YYYYMMDD}/nodes.csv
s3://{S3_BUCKET}/{S3_PREFIX}{YYYYMMDD}/edges.csv
```

The exporter requires every configured destination upload to succeed before
updating its incremental sync timestamps.

## Testing

Run test script to verify setup:
```bash
python testconnection.py
```

Tests:
- Module imports
- Database connectivity
- Query execution
- Data fetching

## Monitoring

### Check Application Status
```bash
podman ps | grep neptune-exporter
```

### View Logs
```bash
# Real-time logs
podman logs -f neptune-exporter

# Last 100 lines
podman logs --tail 100 neptune-exporter

# From specific time
podman logs --since 2024-01-15T10:00:00 neptune-exporter
```

### Check Sync Status
```bash
podman exec neptune-exporter cat /app/lastsynctimestamps.json
```

### Manual Trigger
```bash
podman restart neptune-exporter
```

## Maintenance

### Reset to Full Load
```bash
# Stop container
podman stop neptune-exporter

# Remove timestamp file
podman exec neptune-exporter rm /app/lastsynctimestamps.json

# Update environment
echo "FULL_LOAD=true" >> .env

# Restart
podman restart neptune-exporter
```

### Update Container
```bash
podman stop neptune-exporter
podman rm neptune-exporter
podman build -t sql-to-neptune-exporter .
podman run -d ... (same run command)
```

## Files Created

```
sql_to_neptune_exporter/
├── app.py                          # Main application (daemon + scheduler)
├── Dockerfile                      # Container definition
├── docker-compose.yml              # Docker Compose config
├── requirements.txt                # Python dependencies
├── .env.example                    # Environment template
├── .gitignore                      # Git ignore rules
├── README.md                       # User documentation
├── IMPLEMENTATION.md               # This file
├── testconnection.py              # Test script
├── its4us_gtce_schema.sql          # Schema reference
├── 
│   ├── (none; flat module layout)
│   ├── dbconfig.py               # MySQL & AWS config
│   └── neptuneconfig.py          # Neptune labels/types
├── 
│   ├── (none; flat module layout)
│   ├── sidewalk.py                # Sidewalk queries
│   ├── defects.py                 # Defect queries
│   ├── ramps.py                   # Ramp queries
│   ├── querycurbcuts.py               # Curb cut queries
│   ├── crossings.py               # Crossing queries
│   └── querybusstops.py               # Bus stop queries
├── 
│   ├── (none; flat module layout)
│   ├── linkidnormalizer.py     # Link ID normalization
│   └── neptuneformatter.py      # Neptune CSV formatting
└── 
    ├── (none; flat module layout)
    ├── utiltimestamptracker.py       # Incremental update tracking
    ├── logger.py                  # Logging setup
    └── utils3uploader.py             # S3 upload utilities
```

## Next Steps

1. **Configure environment variables** in `.env` file
2. **Test database connection**: `python testconnection.py`
3. **Build container**: `podman build -t sql-to-neptune-exporter .`
4. **Run initial full load**: Set `FULL_LOAD=true` and start container
5. **Verify output**: Check `/app/output/` and S3 bucket
6. **Monitor logs**: `podman logs -f neptune-exporter`
7. **Set up Neptune bulk load** to consume the S3 CSVs

## Notes

- Ramp queries were intentionally excluded per user request
- Asset linking follows the pattern verified in base_impedance_calculation Lambda
- All link IDs are normalized to match sidewalk link ID format
- Dataset ID is hardcoded to "area-1" but configurable via environment
- The application will continue running indefinitely until stopped
- Daily exports happen at midnight (00:00) in the container's timezone
