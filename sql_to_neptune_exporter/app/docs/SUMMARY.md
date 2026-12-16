# SQL to Neptune Exporter - Complete Summary

## Overview
Containerized Python daemon that exports sidewalk and asset data from MySQL to Neptune-compatible CSV files, split by label for optimal bulk loading.

## Key Features

### ✅ Format Compliance
- Matches existing Neptune data format exactly
- IDs follow established patterns (e.g., `n{nodeID}`, `s{linkID}-n{from}-n{to}`)
- Timestamp format: `M/D/YY H:MM` (e.g., `8/20/26 12:00`)
- All properties as `:String(single)`

### ✅ Split by Label
**12 output files** organized by entity type:
- 6 node files (OSM, defect, ramp, curb cut, crossing, bus stop)
- 6 edge files (sidewalk, defect, ramp, curb cut, crossing, bus stop)

### ✅ Continuous Operation
- Runs as daemon with infinite loop
- Scheduled daily export at midnight
- Incremental updates based on table timestamps
- Logs to `/app/aws.log` with rotation

### ✅ AWS Integration
- Auto-uploads to S3 with timestamp folders
- Format: `s3://bucket/prefix/YYYYMMDD_HHMMSS/`
- Uses boto3 with standard credential chain

## Output Files

### Nodes (6 files):
```
osmnodes.csv              ~label: OSM-NODE
defectnodes.csv           ~label: GT/CE-SIDEWALK-DEFECT
rampnodes.csv             ~label: GT/CE-PED-RAMP
curbcutnodes.csv         ~label: GT/CE-SIDEWALK-CURB-CUT
crossingnodes.csv         ~label: GT/CE-SIDEWALK-CROSSING
busstopnodes.csv         ~label: GT/CE-SIDEWALK-BUS-STOP
```

### Edges (6 files):
```
sidewalkedges.csv         ~label: GT/CE-SIDEWALK
defectedges.csv           ~label: GT/CE-SIDEWALK-DEFECT
rampedges.csv             ~label: GT/CE-PED-RAMP
curbcutedges.csv         ~label: GT/CE-SIDEWALK-CURB-CUT
crossingedges.csv         ~label: GT/CE-SIDEWALK-CROSSING
busstopedges.csv         ~label: GT/CE-SIDEWALK-BUS-STOP
```

## ID Format Reference

| Entity | Node ID | Edge ID | Edge ~from | Edge ~to |
|--------|---------|---------|------------|----------|
| OSM Node | `n{nodeID}` | N/A | N/A | N/A |
| Sidewalk | N/A | `s{linkID}-n{from}-n{to}` | `n{nodeID}` | `n{nodeID}` |
| Defect | `defect-{linkID}-{defectID}` | `defect-l-{linkID}-{defectID}` | `w{linkID}` | node ID |
| Ramp | `ramp-{linkID}-{rampID}` | `ramp-l-{linkID}-{rampID}` | `w{linkID}` | node ID |
| Curb Cut | `curb-cut-{linkID}-{curbCutID}` | `curb-cut-l-{linkID}-{curbCutID}` | `w{linkID}` | node ID |
| Crossing | `crossing-{linkID}-{seq}` | `crossing-l-{linkID}-{seq}` | `w{linkID}` | node ID |
| Bus Stop | `bus-stop-{linkID}-{seq}` | `bus-stop-l-{linkID}-{seq}` | `w{linkID}` | node ID |

**Note:** 
- `defectID` is `stmAssetDefectReportID`.
- `rampID` is `stmPedRampID`.
- `curbCutID` is `stmCurbCutID`.
- Ramps connect to crossing/ped link IDs (stmCrossingLinkID = stmPedLinkID).

## Quick Start

### 1. Configure Environment
```bash
cp .env.example .env
# Edit .env with your MySQL and AWS credentials
```

### 2. Test Connection
```bash
python testconnection.py
```

### 3. Run Container

### 4. Verify Output
```bash
ls -lh output/
# Should see 12 CSV files
```

## Project Structure

```
sql_to_neptune_exporter/
├── app.py                          # Main daemon (scheduler + export logic)
├── Dockerfile                      # Container definition
├── docker-compose.yml              # Compose config
├── requirements.txt                # Python dependencies
├── .env.example                    # Environment template
├── 
│   ├── dbconfig.py               # MySQL & AWS settings
│   └── neptuneconfig.py          # Labels & types
├── 
│   ├── sidewalk.py                # SQL: stm_ped_link
│   ├── defects.py                 # SQL: stm_asset_defect_report
│   ├── ramps.py                   # SQL: stm_ramps
│   ├── querycurbcuts.py               # SQL: stm_curb_cut
│   ├── crossings.py               # SQL: stm_crossing
│   └── querybusstops.py               # SQL: stm_bus_stop
├── 
│   ├── linkidnormalizer.py     # Link ID normalization
│   └── neptuneformatter.py      # CSV formatting
└── 
    ├── utiltimestamptracker.py       # Incremental update state
    ├── logger.py                  # Logging config
    └── utils3uploader.py             # S3 upload with timestamps
```

## Configuration

### Hardcoded in config files
- MySQL host, database name, credentials (edit `dbconfig.py`)
- AWS region, S3 bucket, prefix (edit `dbconfig.py`)
- Dataset ID (edit `neptuneconfig.py`)
- Full load flag (edit `dbconfig.py`: `FULL_LOAD = True/False`)

### Required Environment Variables
```bash
# AWS Credentials only
AWS_ACCESS_KEY_ID=your_key
AWS_SECRET_ACCESS_KEY=your_secret
```

Boto3 will automatically pick up these credentials for S3 uploads.

## Operation

### Schedule
- Runs at **midnight (00:00)** daily
- Timezone: Container's TZ environment variable (default: UTC)
- Set via: `-e TZ=America/New_York`

### Incremental Updates
Tracks last sync per table in `/app/lastsynctimestamps.json`:
```json
{
  "stm_ped_link": "2026-08-20 12:00:00",
  "stm_asset_defect_report": "2026-08-20 12:00:00",
  "stm_ramps": "2026-08-20 12:00:00",
  "stm_curb_cut": "2026-08-20 12:00:00",
  "stm_crossing": "2026-08-20 12:00:00",
  "stm_bus_stop": "2026-08-20 12:00:00"
}
```

### Logging
- File: `/app/aws.log`
- Max size: 10MB
- Rotation: 5 backups
- Format: `timestamp - logger - level - message`

## Key Files

| File | Purpose |
|------|---------|
| `app.py` | Main daemon with scheduler |
| `neptuneformatter.py` | Format data to Neptune CSV |
| `sidewalk.py` | SQL for stm_ped_link table |
| `neptuneformatter.py` | All formatting logic |
| `.env` | Configuration (not in git) |
| `lastsynctimestamps.json` | Incremental update state |

## Support

For issues:
1. Check logs: `podman logs <container>`
2. Verify `.env` configuration
3. Test connection: `python testconnection.py`
4. Check S3 bucket permissions

---

**Status:** ✅ Ready for deployment
**Version:** 1.0 (August 20, 2026)
**Format:** Matches existing Neptune data exactly
