#!/usr/bin/env python3
"""
SQL to Neptune Data Exporter - Main Application
Runs as a daemon with scheduled daily updates at midnight.
"""

import os
import sys
import logging
import traceback
from pathlib import Path

APP_DIR = Path(__file__).resolve().parent
BOOT_LOG = APP_DIR / 'boot.log'
CRASH_LOG = APP_DIR / 'crash.log'


def _boot(message):
    """Append a boot progress message straight to disk, flushed immediately."""
    try:
        with open(BOOT_LOG, 'w', encoding='utf-8') as handle:
            handle.write(message + '\n')
            handle.flush()
            os.fsync(handle.fileno())
    except Exception:
        pass


def _fatal(stage, error):
    """Record a full traceback to disk, then exit non-zero."""
    try:
        with open(CRASH_LOG, 'w', encoding='utf-8') as handle:
            handle.write('FATAL during %s: %s: %s\n' % (stage, type(error).__name__, error))
            handle.write(traceback.format_exc())
            handle.flush()
            os.fsync(handle.fileno())
    except Exception:
        pass
    sys.exit(1)


_boot('app.py started | python=%s | cwd=%s | app_dir=%s | uid=%s'
      % (sys.version.split()[0], os.getcwd(), APP_DIR, os.getuid()))

logging.basicConfig(
    filename=str(APP_DIR / 'app.log'),
    encoding='utf-8',
    level=logging.DEBUG,
    force=True
)
logging.info('Importing...')

# Add current directory to path for imports
sys.path.insert(0, str(APP_DIR))

OUTPUT_DIR = str(APP_DIR / 'output')
try:
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    _boot('output directory ready: %s' % OUTPUT_DIR)
except BaseException as exc:
    _fatal('creating output directory', exc)

try:
    _boot('importing third-party packages')
    import time
    import schedule
    import pymysql
    import pandas as pd
    from datetime import datetime
    _boot('third-party packages imported | pandas=%s' % pd.__version__)

    _boot('importing local modules')
    _boot(f"dbconfig exists: {os.path.isfile(os.path.join(APP_DIR, 'dbconfig.py'))}")
    from dbconfig import DB_CONFIG
    import querysidewalk as sidewalk
    import querydefects as defects
    import queryramps as ramps
    import querycurbcuts as curb_cuts
    import querycrossings as crossings
    import querybusstops as bus_stops
    from neptuneformatter import (
        format_nodes,
        format_sidewalk_edges,
        format_defect_nodes_and_edges,
        format_ramp_nodes_and_edges,
        format_curb_cut_nodes_and_edges,
        format_crossing_nodes_and_edges,
        format_bus_stop_nodes_and_edges,
        format_timestamp
    )
    from utiltimestamptracker import get_last_sync_timestamp, update_sync_timestamp
    from utillogger import setup_logger
    from utils3uploader import upload_to_s3
    _boot('local modules imported')
except BaseException as exc:
    _fatal('imports', exc)

# Setup logger
try:
    logger = setup_logger()
    _boot('logger initialized')
except BaseException as exc:
    _fatal('logger setup', exc)


def export_data(full_load: bool = False):
    """
    Main data export function.
    
    Args:
        full_load: If True, sync all data. If False, sync only changes since last run.
    """
    logger.info("="*80)
    logger.info(f"Starting {'FULL' if full_load else 'INCREMENTAL'} data export")
    logger.info(f"Timestamp: {datetime.now().isoformat()}")
    logger.info("="*80)
    
    now = datetime.now()
    current_time = format_timestamp(now)  # Format as M/D/YY H:MM
    timestamp_folder = now.strftime('%Y%m%d')  # For S3 folder
    start_time = time.time()
    sync_watermarks = {}
    
    # Separate collections by type
    osm_nodes = []
    sidewalk_edges = []
    
    defect_nodes = []
    defect_edges = []
    
    ramp_nodes = []
    ramp_edges = []
    
    curb_cut_nodes = []
    curb_cut_edges = []
    
    crossing_nodes = []
    crossing_edges = []
    
    bus_stop_nodes = []
    bus_stop_edges = []
    
    files_to_upload = []
    
    try:
        # 1. Connect to MySQL
        logger.info("Connecting to MySQL database...")
        conn = pymysql.connect(**DB_CONFIG)
        logger.info("Database connection established")
        
        # 2. Query and process sidewalks
        logger.info("Fetching sidewalk data...")
        sync_watermarks['stm_ped_link'] = datetime.now()
        last_sidewalk_sync = None if full_load else get_last_sync_timestamp('stm_ped_link')
        
        if full_load:
            logger.info("Running FULL LOAD query (no timestamp filter)")
            sidewalks_df = pd.read_sql(sidewalk.SIDEWALK_QUERY_FULL, conn)
        else:
            logger.info(f"Running INCREMENTAL query with last sync: {last_sidewalk_sync}")
            sidewalks_df = pd.read_sql(sidewalk.SIDEWALK_QUERY, conn, params=[last_sidewalk_sync])
        
        logger.info(f"Raw query returned {len(sidewalks_df)} rows")
        logger.info(f"Fetched {len(sidewalks_df)} sidewalk links")
        
        if len(sidewalks_df) > 0:
            logger.info(f"Sample row: {sidewalks_df.iloc[0].to_dict()}")
            # Generate nodes from sidewalks
            logger.info("Generating OSM nodes...")
            nodes_df = format_nodes(sidewalks_df, current_time)
            logger.info(f"Generated {len(nodes_df)} unique OSM nodes")
            osm_nodes.append(nodes_df)
            
            # Generate sidewalk edges
            logger.info("Generating sidewalk edges...")
            sw_edges_df = format_sidewalk_edges(sidewalks_df, current_time)
            logger.info(f"Generated {len(sw_edges_df)} directional sidewalk edges")
            sidewalk_edges.append(sw_edges_df)
        else:
            logger.warning("No sidewalk data to process!")
        
        # 3. Query and process defects
        logger.info("Fetching defect data...")
        sync_watermarks['stm_asset_defect_report'] = datetime.now()
        last_defects_sync = None if full_load else get_last_sync_timestamp('stm_asset_defect_report')
        
        if full_load:
            defects_df = pd.read_sql(defects.DEFECTS_QUERY_FULL, conn)
        else:
            logger.info(f"Last sync: {last_defects_sync}")
            defects_df = pd.read_sql(defects.DEFECTS_QUERY, conn, params=[last_defects_sync])
        
        logger.info(f"Fetched {len(defects_df)} defects")
        
        if len(defects_df) > 0:
            def_nodes, def_edges = format_defect_nodes_and_edges(defects_df, current_time)
            logger.info(f"Generated {len(def_nodes)} defect nodes and {len(def_edges)} defect edges")
            defect_nodes.append(def_nodes)
            defect_edges.append(def_edges)
        
        # 4. Query and process ramps
        logger.info("Fetching ramp data...")
        sync_watermarks['stm_ramps'] = datetime.now()
        last_ramps_sync = None if full_load else get_last_sync_timestamp('stm_ramps')
        
        if full_load:
            ramps_df = pd.read_sql(ramps.RAMPS_QUERY_FULL, conn)
        else:
            logger.info(f"Last sync: {last_ramps_sync}")
            ramps_df = pd.read_sql(ramps.RAMPS_QUERY, conn, params=[last_ramps_sync])
        
        logger.info(f"Fetched {len(ramps_df)} ramps")
        
        if len(ramps_df) > 0:
            r_nodes, r_edges = format_ramp_nodes_and_edges(ramps_df, current_time)
            logger.info(f"Generated {len(r_nodes)} ramp nodes and {len(r_edges)} ramp edges")
            ramp_nodes.append(r_nodes)
            ramp_edges.append(r_edges)
        
        # 5. Query and process curb cuts
        logger.info("Fetching curb cut data...")
        sync_watermarks['stm_curb_cut'] = datetime.now()
        last_curb_cuts_sync = None if full_load else get_last_sync_timestamp('stm_curb_cut')
        
        if full_load:
            curb_cuts_df = pd.read_sql(curb_cuts.CURB_CUTS_QUERY_FULL, conn)
        else:
            logger.info(f"Last sync: {last_curb_cuts_sync}")
            curb_cuts_df = pd.read_sql(curb_cuts.CURB_CUTS_QUERY, conn, params=[last_curb_cuts_sync])
        
        logger.info(f"Fetched {len(curb_cuts_df)} curb cuts")
        
        if len(curb_cuts_df) > 0:
            cc_nodes, cc_edges = format_curb_cut_nodes_and_edges(curb_cuts_df, current_time)
            logger.info(f"Generated {len(cc_nodes)} curb cut nodes and {len(cc_edges)} curb cut edges")
            curb_cut_nodes.append(cc_nodes)
            curb_cut_edges.append(cc_edges)
        
        # 6. Query and process crossings
        logger.info("Fetching crossing data...")
        sync_watermarks['stm_crossing'] = datetime.now()
        last_crossings_sync = None if full_load else get_last_sync_timestamp('stm_crossing')
        
        if full_load:
            crossings_df = pd.read_sql(crossings.CROSSINGS_QUERY_FULL, conn)
        else:
            logger.info(f"Last sync: {last_crossings_sync}")
            crossings_df = pd.read_sql(crossings.CROSSINGS_QUERY, conn, params=[last_crossings_sync])
        
        logger.info(f"Fetched {len(crossings_df)} crossings")
        
        if len(crossings_df) > 0:
            cross_nodes, cross_edges = format_crossing_nodes_and_edges(crossings_df, current_time)
            logger.info(f"Generated {len(cross_nodes)} crossing nodes and {len(cross_edges)} crossing edges")
            crossing_nodes.append(cross_nodes)
            crossing_edges.append(cross_edges)
        
        # 7. Query and process bus stops
        logger.info("Fetching bus stop data...")
        sync_watermarks['stm_bus_stop'] = datetime.now()
        last_bus_stops_sync = None if full_load else get_last_sync_timestamp('stm_bus_stop')
        
        if full_load:
            bus_stops_df = pd.read_sql(bus_stops.BUS_STOPS_QUERY_FULL, conn)
        else:
            logger.info(f"Last sync: {last_bus_stops_sync}")
            bus_stops_df = pd.read_sql(bus_stops.BUS_STOPS_QUERY, conn, params=[last_bus_stops_sync])
        
        logger.info(f"Fetched {len(bus_stops_df)} bus stops")
        
        if len(bus_stops_df) > 0:
            bs_nodes, bs_edges = format_bus_stop_nodes_and_edges(bus_stops_df, current_time)
            logger.info(f"Generated {len(bs_nodes)} bus stop nodes and {len(bs_edges)} bus stop edges")
            bus_stop_nodes.append(bs_nodes)
            bus_stop_edges.append(bs_edges)
        
        conn.close()
        logger.info("Database connection closed")
        
        # 8. Write output files split by label
        logger.info("Writing output files split by label...")
        
        # OSM Nodes
        if osm_nodes:
            combined = pd.concat(osm_nodes, ignore_index=True)
            combined = combined.drop_duplicates(subset=['~id'])
            file_path = os.path.join(OUTPUT_DIR, 'osmnodes.csv')
            combined.to_csv(file_path, index=False)
            logger.info(f"  ✓ Wrote {len(combined)} OSM nodes to osmnodes.csv")
            files_to_upload.append(file_path)
        
        # Sidewalk Edges
        if sidewalk_edges:
            combined = pd.concat(sidewalk_edges, ignore_index=True)
            file_path = os.path.join(OUTPUT_DIR, 'sidewalkedges.csv')
            combined.to_csv(file_path, index=False)
            logger.info(f"  ✓ Wrote {len(combined)} sidewalk edges to sidewalkedges.csv")
            files_to_upload.append(file_path)
        
        # Defect Nodes
        if defect_nodes:
            combined = pd.concat(defect_nodes, ignore_index=True)
            file_path = os.path.join(OUTPUT_DIR, 'defectnodes.csv')
            combined.to_csv(file_path, index=False)
            logger.info(f"  ✓ Wrote {len(combined)} defect nodes to defectnodes.csv")
            files_to_upload.append(file_path)
        
        # Defect Edges
        if defect_edges:
            combined = pd.concat(defect_edges, ignore_index=True)
            file_path = os.path.join(OUTPUT_DIR, 'defectedges.csv')
            combined.to_csv(file_path, index=False)
            logger.info(f"  ✓ Wrote {len(combined)} defect edges to defectedges.csv")
            files_to_upload.append(file_path)
        
        # Ramp Nodes
        if ramp_nodes:
            combined = pd.concat(ramp_nodes, ignore_index=True)
            file_path = os.path.join(OUTPUT_DIR, 'rampnodes.csv')
            combined.to_csv(file_path, index=False)
            logger.info(f"  ✓ Wrote {len(combined)} ramp nodes to rampnodes.csv")
            files_to_upload.append(file_path)
        
        # Ramp Edges
        if ramp_edges:
            combined = pd.concat(ramp_edges, ignore_index=True)
            file_path = os.path.join(OUTPUT_DIR, 'rampedges.csv')
            combined.to_csv(file_path, index=False)
            logger.info(f"  ✓ Wrote {len(combined)} ramp edges to rampedges.csv")
            files_to_upload.append(file_path)
        
        # Curb Cut Nodes
        if curb_cut_nodes:
            combined = pd.concat(curb_cut_nodes, ignore_index=True)
            file_path = os.path.join(OUTPUT_DIR, 'curbcutnodes.csv')
            combined.to_csv(file_path, index=False)
            logger.info(f"  ✓ Wrote {len(combined)} curb cut nodes to curbcutnodes.csv")
            files_to_upload.append(file_path)
        
        # Curb Cut Edges
        if curb_cut_edges:
            combined = pd.concat(curb_cut_edges, ignore_index=True)
            file_path = os.path.join(OUTPUT_DIR, 'curbcutedges.csv')
            combined.to_csv(file_path, index=False)
            logger.info(f"  ✓ Wrote {len(combined)} curb cut edges to curbcutedges.csv")
            files_to_upload.append(file_path)
        
        # Crossing Nodes
        if crossing_nodes:
            combined = pd.concat(crossing_nodes, ignore_index=True)
            file_path = os.path.join(OUTPUT_DIR, 'crossingnodes.csv')
            combined.to_csv(file_path, index=False)
            logger.info(f"  ✓ Wrote {len(combined)} crossing nodes to crossingnodes.csv")
            files_to_upload.append(file_path)
        
        # Crossing Edges
        if crossing_edges:
            combined = pd.concat(crossing_edges, ignore_index=True)
            file_path = os.path.join(OUTPUT_DIR, 'crossingedges.csv')
            combined.to_csv(file_path, index=False)
            logger.info(f"  ✓ Wrote {len(combined)} crossing edges to crossingedges.csv")
            files_to_upload.append(file_path)
        
        # Bus Stop Nodes
        if bus_stop_nodes:
            combined = pd.concat(bus_stop_nodes, ignore_index=True)
            file_path = os.path.join(OUTPUT_DIR, 'busstopnodes.csv')
            combined.to_csv(file_path, index=False)
            logger.info(f"  ✓ Wrote {len(combined)} bus stop nodes to busstopnodes.csv")
            files_to_upload.append(file_path)
        
        # Bus Stop Edges
        if bus_stop_edges:
            combined = pd.concat(bus_stop_edges, ignore_index=True)
            file_path = os.path.join(OUTPUT_DIR, 'busstopedges.csv')
            combined.to_csv(file_path, index=False)
            logger.info(f"  ✓ Wrote {len(combined)} bus stop edges to busstopedges.csv")
            files_to_upload.append(file_path)
        
        if not files_to_upload:
            logger.warning("No output files generated")
        
        # 9. Upload to S3 with timestamped folder
        if files_to_upload:
            logger.info(f"Uploading files to S3 with timestamp folder: {timestamp_folder}")
            upload_result = upload_to_s3(files_to_upload, logger, timestamp_folder)
            if upload_result['success']:
                logger.info("S3 upload completed successfully")
                logger.info("Updating sync timestamps...")
                for table_name, sync_time in sync_watermarks.items():
                    update_sync_timestamp(table_name, sync_time)
            else:
                raise RuntimeError(
                    f"S3 upload failed for one or more destinations: {upload_result['failures']}"
                )
        
        elapsed_time = time.time() - start_time
        logger.info("="*80)
        logger.info(f"Export completed successfully in {elapsed_time:.2f} seconds")
        logger.info("="*80)
        
    except Exception as e:
        logger.error("="*80)
        logger.error(f"EXPORT FAILED: {e}", exc_info=True)
        logger.error("="*80)
        raise


def run_scheduled_export():
    """Wrapper for scheduled export that handles errors."""
    try:
        # Scheduled runs are always incremental
        export_data(full_load=False)
    except Exception as e:
        logger.error(f"Scheduled export failed: {e}")


def main():
    """
    Main application loop.
    Schedules daily exports at midnight and runs continuously.
    """
    from dbconfig import FULL_LOAD
    
    logger.info("="*80)
    logger.info("SQL to Neptune Data Exporter Started")
    logger.info(f"Version: 1.0")
    logger.info(f"Start time: {datetime.now().isoformat()}")
    logger.info("="*80)
    
    # Check FULL_LOAD config
    if FULL_LOAD:
        logger.info("FULL_LOAD=True in config, running initial full export...")
        try:
            export_data(full_load=True)
            logger.info("Initial full export completed. Set FULL_LOAD=False in config to prevent repeated full loads.")
        except Exception as e:
            logger.error(f"Initial full export failed: {e}")
    
    # Schedule daily export at midnight
    schedule.every().day.at("00:00").do(run_scheduled_export)
    logger.info("Scheduled daily export at 00:00 (midnight)")
    
    # Keep the application running
    logger.info("Entering main loop (Ctrl+C to stop)...")
    
    try:
        while True:
            schedule.run_pending()
            time.sleep(60)  # Check every minute
            
    except KeyboardInterrupt:
        logger.info("="*80)
        logger.info("Application stopped by user")
        logger.info("="*80)
    except Exception as e:
        logger.error("="*80)
        logger.error(f"Application crashed: {e}", exc_info=True)
        logger.error("="*80)
        raise


if __name__ == '__main__':
    try:
        _boot('entering main()')
        main()
        _boot('main() returned')
    except SystemExit:
        raise
    except BaseException as exc:
        _fatal('main()', exc)
