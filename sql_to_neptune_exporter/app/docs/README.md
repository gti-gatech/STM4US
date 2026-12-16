# SQL to Neptune Data Exporter

Export sidewalk and asset/defect data from MySQL to AWS Neptune-compatible CSV format for bulk loading.

## Features

- **Incremental Updates**: Tracks last sync timestamps for each table, only exports changed data
- **Full Load Support**: Can perform full data export on demand
- **Scheduled Execution**: Runs daily at midnight automatically
- **Asset Linking**: Creates graph structure with sidewalk nodes and asset nodes (defects, ramps, curb cuts, crossings, bus stops)
- **S3 Integration**: Automatically uploads generated CSVs to S3 bucket
- **Logging**: Comprehensive logging to `/app/aws.log` with rotation

## Architecture

### Data Model

The exporter creates a graph structure following the pattern `(sidewalk)-[RELATIONSHIP]->(asset)`:

- **Nodes**:
  - `OSM-NODE`: Sidewalk intersection nodes with lat/lon
  - `GT/CE-SIDEWALK-DEFECT`: Defect/issue nodes
  - `GT/CE-PED-RAMP`: Pedestrian ramp nodes
  - `GT/CE-SIDEWALK-CURB-CUT`: Curb cut nodes
  - `GT/CE-SIDEWALK-CROSSING`: Crossing nodes
  - `GT/CE-SIDEWALK-BUS-STOP`: Bus stop nodes

- **Edges**:
  - `GT/CE-SIDEWALK`: Sidewalk links (bidirectional) between OSM nodes
  - `GT/CE-SIDEWALK-DEFECT`: Links from sidewalk to defect nodes
  - `GT/CE-PED-RAMP`: Links from crossing/ped link to ramp nodes
  - `GT/CE-SIDEWALK-CURB-CUT`: Links from sidewalk to curb cut nodes
  - `GT/CE-SIDEWALK-CROSSING`: Links from sidewalk to crossing nodes
  - `GT/CE-SIDEWALK-BUS-STOP`: Links from sidewalk to bus stop nodes

## Setup

### Configuration

Edit the configuration files directly:

**`dbconfig.py`:**
```python
DB_CONFIG = {
    'host': 'your-host',
    'user': 'your_username',
    'password': 'your_password',
    'database': 'wheelchair_playback',
    ...
}

AWS_CONFIG = {
    'region': '<aws-region>',
    's3_buckets': (
        '<destination-bucket-1>',
        '<destination-bucket-2>',
    ),
    's3_prefix': 'sql-neptune-import/'
}

# Set to True for initial full load
FULL_LOAD = False
```

**`neptuneconfig.py`:**
```python
DATASET_ID = 'area-1'
```

**Environment Variables (`.env`):**
```bash
# AWS credentials and exporter configuration
AWS_ACCESS_KEY_ID=your_key
AWS_SECRET_ACCESS_KEY=your_secret
AWS_REGION=<aws-region>
S3_BUCKETS=<destination-bucket-1>,<destination-bucket-2>
S3_PREFIX=sql-neptune-import/
```

## Usage

### Initial Full Load

Set `FULL_LOAD=True` in `dbconfig.py` for the first run to export all data.

After the initial load completes, manually set `FULL_LOAD=False` and restart.

### Incremental Updates

With `FULL_LOAD=False`, the application only exports data that has changed since the last successful sync. Timestamps are tracked in `/app/lastsynctimestamps.json`.

### Scheduled Execution

The application runs continuously and executes data export at midnight (00:00) every day. The schedule can be modified in `app.py` if needed.

### Manual Trigger

To manually trigger an export, restart the container:

```bash
podman restart neptune-exporter
```

## Output

The application generates CSV files split by entity type in the `/app/output` directory:

**Nodes:**
1. **`osmnodes.csv`**: OSM intersection nodes (label: `OSM-NODE`)
2. **`defectnodes.csv`**: Defect/issue nodes (label: `GT/CE-SIDEWALK-DEFECT`)
3. **`rampnodes.csv`**: Ramp nodes (label: `GT/CE-PED-RAMP`)
4. **`curbcutnodes.csv`**: Curb cut nodes (label: `GT/CE-SIDEWALK-CURB-CUT`)
5. **`crossingnodes.csv`**: Crossing nodes (label: `GT/CE-SIDEWALK-CROSSING`)
6. **`busstopnodes.csv`**: Bus stop nodes (label: `GT/CE-SIDEWALK-BUS-STOP`)

**Edges:**
1. **`sidewalkedges.csv`**: One directed A→B sidewalk edge per link (label: `GT/CE-SIDEWALK`), with ID `s<stmAdaPathLinkID>`
2. **`defectedges.csv`**: Links from sidewalks to defects
3. **`rampedges.csv`**: Links from sidewalks to ramps
4. **`curbcutedges.csv`**: Links from sidewalks to curb cuts
5. **`crossingedges.csv`**: Links from sidewalks to crossings
6. **`busstopedges.csv`**: Links from sidewalks to bus stops

Files are automatically uploaded to all configured S3 buckets in a dated folder:
```
s3://{S3_BUCKET}/{S3_PREFIX}{YYYYMMDD}/
```

The default destinations are `S3_BUCKETS`. Set `S3_BUCKETS` to a comma-separated list to override them.
The exporter considers an upload successful only when every configured bucket
receives every generated file. Incremental sync timestamps are updated only
after that complete fan-out succeeds.

**Benefits of splitting by label:**
- Better organization and debugging
- Parallel loading in Neptune
- Easier to reload specific entity types
- Clear error isolation

### Neptune Bulk Load Format

The CSVs follow Neptune's bulk load format requirements:

- Column headers include type annotations (e.g., `:String(single)`, `:Double(single)`)
- Special columns: `~id`, `~from`, `~to`, `~label`
- Each row represents a node or edge with its properties
- All generated nodes and edges carry the configured dataset ID. The default
  dataset ID is `area-1`; set `DATASET_ID` to override it.

Incremental export currently uses timestamp watermarks and does not fully
define update, deletion, or snapshot semantics. Treat those behaviors as a
TODO until the exporter has a durable compound cursor and explicit deletion
handling.

Example nodes.csv:
```csv
~id,~label,latitude:Double(single),longitude:Double(single)
123,AdaPathNode,33.7490,-84.3880
defect-456,DefectNode,,
```

Example edges.csv:
```csv
~id,~from,~to,~label,__datasetid:String(single),Timestamp:String(single)
sw12345-123-124,123,124,GT/CE-SIDEWALK,area-1,2024-01-15 10:30:00
def-456,12345,defect-456,GT/CE-SIDEWALK-DEFECT,area-1,2024-01-15 10:30:00
```

## Logging

Logs are written to `/app/aws.log` with automatic rotation:

- Max file size: 10MB
- Backup count: 5 files
- Format: `timestamp - logger - level - message`

View logs:
```bash
# Docker/Podman
podman logs -f neptune-exporter

# Direct file access (if volume mounted)
tail -f output/../aws.log
```

## Troubleshooting

### Database Connection Issues

Check your MySQL credentials and network connectivity:
```bash
podman exec -it neptune-exporter python -c "import pymysql; from dbconfig import DB_CONFIG; pymysql.connect(**DB_CONFIG)"
```

### S3 Upload Failures

Ensure AWS credentials are configured (via environment variables or IAM role):
```bash
export AWS_ACCESS_KEY_ID=your_key
export AWS_SECRET_ACCESS_KEY=your_secret
```

Or use IAM role if running on EC2/ECS.

### No Data Exported

Check the timestamp tracker:
```bash
podman exec -it neptune-exporter cat /app/lastsynctimestamps.json
```

Reset timestamps by deleting the file and setting `FULL_LOAD=true`.

## Project Structure

```
sql_to_neptune_exporter/
├── app.py                      # Main application with scheduler
├── Dockerfile                  # Container definition
├── requirements.txt            # Python dependencies
├── .env.example               # Environment variable template
├── dbconfig.py                # MySQL and AWS configuration
├── neptuneconfig.py           # Neptune labels and types
├── querysidewalk.py           # Sidewalk SQL queries
├── querydefects.py            # Defect SQL queries
├── queryramps.py              # Ramp SQL queries
├── querycurbcuts.py           # Curb cut SQL queries
├── querycrossings.py          # Crossing SQL queries
├── querybusstops.py           # Bus stop SQL queries
├── linkidnormalizer.py        # Link ID normalization
├── neptuneformatter.py        # Neptune CSV formatting
├── utiltimestamptracker.py    # Incremental update tracking
├── utillogger.py              # Logging configuration
└── utils3uploader.py          # S3 upload utilities
```

## Development

### Adding New Asset Types

1. Create query file in `` (e.g., `newasset.py`)
2. Add formatter functions in `neptuneformatter.py`:
   - `format_new_asset_nodes_and_edges()`
3. Update `app.py` to include new asset in export process
4. Add new label to `neptuneconfig.py`

### Testing

```bash
# Test database connection
python -c "from dbconfig import DB_CONFIG; import pymysql; pymysql.connect(**DB_CONFIG)"

# Test query execution
python -c "import pandas as pd; import pymysql; from dbconfig import DB_CONFIG; import querysidewalk as sidewalk; conn = pymysql.connect(**DB_CONFIG); df = pd.read_sql(sidewalk.SIDEWALK_QUERY_FULL, conn); print(f'Rows: {len(df)}')"

# Run single export
FULL_LOAD=true python app.py
```

## License

This project is licensed under CC0 1.0.

## Support

For issues or questions, contact the ITS4US development team.
