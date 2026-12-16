"""
Neptune CSV formatter - transforms SQL data to Neptune bulk load format.
"""
import pandas as pd
import numpy as np
from datetime import datetime
from neptuneconfig import LABELS, NODE_LABELS, DATASET_ID, NEPTUNE_TYPES
from linkidnormalizer import normalize_link_id, apply_link_id_mapping


def format_numeric_property(series: pd.Series) -> pd.Series:
    """Return numeric values as strings and invalid measurement values as blanks."""
    numeric = pd.to_numeric(series, errors='coerce')
    return numeric.map(lambda value: '' if pd.isna(value) else str(value))


def format_timestamp(dt: datetime = None) -> str:
    """
    Format timestamp for Neptune in M/D/YY H:MM format.
    
    Args:
        dt: datetime object, defaults to now
        
    Returns:
        Formatted timestamp string
    """
    if dt is None:
        dt = datetime.now()
    return dt.strftime('%-m/%-d/%y %-H:%M')


def add_graph_metadata(df: pd.DataFrame, timestamp: str) -> pd.DataFrame:
    df = df.copy()
    df[f'__datasetid{NEPTUNE_TYPES["string"]}'] = DATASET_ID
    df[f'Timestamp{NEPTUNE_TYPES["string"]}'] = timestamp
    return df


def format_nodes(sidewalk_df: pd.DataFrame, timestamp: str) -> pd.DataFrame:
    """
    Extract unique OSM nodes from sidewalk data.
    Format: ~id starts with 'n' prefix, label is 'OSM-NODE'
    
    Args:
        sidewalk_df: DataFrame with sidewalk links
        timestamp: Timestamp string
        
    Returns:
        DataFrame formatted as Neptune nodes CSV
    """
    # Extract nodeA
    nodes_a = sidewalk_df[['stmAdaPathNodeAID', 'stmAdaPathNodeALat', 'stmAdaPathNodeALon']].copy()
    nodes_a.columns = ['node_id', 'latitude', 'longitude']
    
    # Extract nodeB
    nodes_b = sidewalk_df[['stmAdaPathNodeBID', 'stmAdaPathNodeBLat', 'stmAdaPathNodeBLon']].copy()
    nodes_b.columns = ['node_id', 'latitude', 'longitude']
    
    # Combine and deduplicate
    nodes = pd.concat([nodes_a, nodes_b]).drop_duplicates(subset=['node_id'])
    nodes = nodes[nodes['node_id'].notna() & (nodes['node_id'] != 0) & (nodes['node_id'] != '')]
    
    # Convert node_id to int, handling any non-numeric values
    nodes['node_id'] = pd.to_numeric(nodes['node_id'], errors='coerce')
    nodes = nodes[nodes['node_id'].notna()]
    
    # Format for Neptune with 'n' prefix
    nodes['~id'] = 'n' + nodes['node_id'].astype(int).astype(str)
    nodes['~label'] = NODE_LABELS['OSM_NODE']
    nodes[f'lat{NEPTUNE_TYPES["string"]}'] = nodes['latitude'].astype(str)
    nodes[f'lon{NEPTUNE_TYPES["string"]}'] = nodes['longitude'].astype(str)
    nodes[f'id{NEPTUNE_TYPES["string"]}'] = nodes['node_id'].astype(int).astype(str)
    nodes = add_graph_metadata(nodes, timestamp)
    
    return nodes[['~id', '~label', f'lat{NEPTUNE_TYPES["string"]}', f'lon{NEPTUNE_TYPES["string"]}', 
                  f'id{NEPTUNE_TYPES["string"]}', f'__datasetid{NEPTUNE_TYPES["string"]}', 
                  f'Timestamp{NEPTUNE_TYPES["string"]}']]


def format_sidewalk_edges(df: pd.DataFrame, timestamp: str) -> pd.DataFrame:
    """
    Format sidewalk links as Neptune edges.
    Creates one A→B direction.
    Format: ~id = s{linkID}
    
    Args:
        df: DataFrame with sidewalk data
        timestamp: Current timestamp string
        
    Returns:
        DataFrame formatted as Neptune edges CSV
    """
    df = df.copy()
    
    # Clean and filter data first
    df = df[df['stmAdaPathNodeAID'].notna() & df['stmAdaPathNodeBID'].notna()]
    
    # Convert node IDs to numeric, drop any non-numeric values
    df['stmAdaPathNodeAID'] = pd.to_numeric(df['stmAdaPathNodeAID'], errors='coerce')
    df['stmAdaPathNodeBID'] = pd.to_numeric(df['stmAdaPathNodeBID'], errors='coerce')
    df = df[df['stmAdaPathNodeAID'].notna() & df['stmAdaPathNodeBID'].notna() & 
            (df['stmAdaPathNodeAID'] != 0) & (df['stmAdaPathNodeBID'] != 0)]
    
    # Normalize link IDs
    df['stmAdaPathLinkID_str'] = normalize_link_id(df['stmAdaPathLinkID'])
    df['nodeA_str'] = 'n' + df['stmAdaPathNodeAID'].astype(int).astype(str)
    df['nodeB_str'] = 'n' + df['stmAdaPathNodeBID'].astype(int).astype(str)
    
    duplicate_link_ids = df.loc[
        df['stmAdaPathLinkID_str'].duplicated(keep=False),
        'stmAdaPathLinkID_str'
    ].unique()
    if len(duplicate_link_ids) > 0:
        raise ValueError(
            'Duplicate sidewalk link IDs cannot be exported: '
            + ', '.join(duplicate_link_ids.tolist())
        )

    df['~id'] = 's' + df['stmAdaPathLinkID_str']
    df['~from'] = df['nodeA_str']
    df['~to'] = df['nodeB_str']
    df['~label'] = LABELS['SIDEWALK']
    
    df = add_graph_metadata(df, timestamp)
    
    # Build result columns list
    result_cols = ['~id', '~from', '~to', '~label', 
                   f'__datasetid{NEPTUNE_TYPES["string"]}',
                   f'Timestamp{NEPTUNE_TYPES["string"]}']
    
    # Add link ID
    df[f'stmAdaPathLinkID{NEPTUNE_TYPES["string"]}'] = df['stmAdaPathLinkID_str']
    result_cols.append(f'stmAdaPathLinkID{NEPTUNE_TYPES["string"]}')
    
    # Add link type
    if 'stmAdaPathLinkType' in df.columns:
        df[f'stmAdaPathLinkType{NEPTUNE_TYPES["string"]}'] = df['stmAdaPathLinkType'].astype(str)
        result_cols.append(f'stmAdaPathLinkType{NEPTUNE_TYPES["string"]}')
    
    # Add link length
    if 'stmAdaPathLinkLength' in df.columns:
        df[f'stmAdaPathLinkLength{NEPTUNE_TYPES["string"]}'] = format_numeric_property(df['stmAdaPathLinkLength'])
        result_cols.append(f'stmAdaPathLinkLength{NEPTUNE_TYPES["string"]}')
    
    # Add travel time if present
    if 'stmAdaPathLinkTravelTime' in df.columns:
        df[f'stmAdaPathLinkTravelTime{NEPTUNE_TYPES["string"]}'] = format_numeric_property(df['stmAdaPathLinkTravelTime'])
        result_cols.append(f'stmAdaPathLinkTravelTime{NEPTUNE_TYPES["string"]}')
    
    # Add node IDs
    df[f'stmAdaPathNodeAID{NEPTUNE_TYPES["string"]}'] = df['stmAdaPathNodeAID'].astype(int).astype(str)
    df[f'stmAdaPathNodeBID{NEPTUNE_TYPES["string"]}'] = df['stmAdaPathNodeBID'].astype(int).astype(str)
    result_cols.extend([f'stmAdaPathNodeAID{NEPTUNE_TYPES["string"]}', f'stmAdaPathNodeBID{NEPTUNE_TYPES["string"]}'])
    
    # Add node coordinates
    df[f'stmAdaPathNodeALat{NEPTUNE_TYPES["string"]}'] = df['stmAdaPathNodeALat'].astype(str)
    df[f'stmAdaPathNodeALon{NEPTUNE_TYPES["string"]}'] = df['stmAdaPathNodeALon'].astype(str)
    df[f'stmAdaPathNodeBLat{NEPTUNE_TYPES["string"]}'] = df['stmAdaPathNodeBLat'].astype(str)
    df[f'stmAdaPathNodeBLon{NEPTUNE_TYPES["string"]}'] = df['stmAdaPathNodeBLon'].astype(str)
    result_cols.extend([f'stmAdaPathNodeALat{NEPTUNE_TYPES["string"]}', f'stmAdaPathNodeALon{NEPTUNE_TYPES["string"]}',
                       f'stmAdaPathNodeBLat{NEPTUNE_TYPES["string"]}', f'stmAdaPathNodeBLon{NEPTUNE_TYPES["string"]}'])
    
    return df[result_cols].copy()


def format_defect_nodes_and_edges(df: pd.DataFrame, timestamp: str) -> tuple:
    """
    Format defects as nodes and edges from sidewalk to defect node.
    Pattern: (w{linkID})-[DEFECT]->(defect-{linkID}-{defectID})
    Node ID: defect-{linkID}-{defectID}
    Edge ID: defect-l-{linkID}-{defectID}
    ~from: w{linkID}
    
    Args:
        df: DataFrame with defect data
        timestamp: Current timestamp string
        
    Returns:
        Tuple of (nodes_df, edges_df)
    """
    df = df.copy()
    
    # Normalize the link ID to match sidewalk format
    df = apply_link_id_mapping(df, 'stmAssetDefectReportPedLinkID')
    
    # Filter out invalid link IDs
    df = df[(df['stmAdaPathLinkID'] != '0') & (df['stmAdaPathLinkID'].notna())]
    
    # Asset IDs provide stable identifiers across full and incremental loads.
    df = df[pd.to_numeric(df['stmAssetDefectReportID'], errors='coerce').notna()]
    df['defect_id'] = pd.to_numeric(df['stmAssetDefectReportID'], errors='coerce').astype('int64').astype(str)

    # Create defect node IDs: defect-{linkID}-{defectID}
    df['defect_node_id'] = 'defect-' + df['stmAdaPathLinkID'] + '-' + df['defect_id']
    
    # --- NODES ---
    nodes = pd.DataFrame()
    nodes['~id'] = df['defect_node_id']
    nodes['~label'] = NODE_LABELS['DEFECT']
    nodes = add_graph_metadata(nodes, timestamp)
    
    # Add defect ID
    nodes[f'stmAssetDefectReportID{NEPTUNE_TYPES["string"]}'] = df['stmAssetDefectReportID'].astype(str)
    nodes[f'stmAssetDefectReportPedLinkID{NEPTUNE_TYPES["string"]}'] = (
        df['stmAssetDefectReportPedLinkID'].astype(str)
    )
    
    # Add defect properties as strings (matching existing format)
    if 'stmAssetDefectReportType' in df.columns:
        nodes[f'stmAssetDefectReportType{NEPTUNE_TYPES["string"]}'] = df['stmAssetDefectReportType'].astype(str)
    if 'stmAssetDefectReportDesc' in df.columns:
        nodes[f'stmAssetDefectReportDesc{NEPTUNE_TYPES["string"]}'] = df['stmAssetDefectReportDesc'].astype(str)
    if 'stmAssetDefectReportLongitude' in df.columns:
        nodes[f'stmAssetDefectReportLongitude{NEPTUNE_TYPES["string"]}'] = df['stmAssetDefectReportLongitude'].astype(str)
    if 'stmAssetDefectReportLatitude' in df.columns:
        nodes[f'stmAssetDefectReportLatitude{NEPTUNE_TYPES["string"]}'] = df['stmAssetDefectReportLatitude'].astype(str)
    
    # Add all problem columns to nodes
    problem_cols = [col for col in df.columns if 'Problem' in col]
    for col in problem_cols:
        nodes[f'{col}{NEPTUNE_TYPES["string"]}'] = df[col].astype(str)
    
    # --- EDGES ---
    edges = pd.DataFrame()
    # Edge ID: defect-l-{linkID}-{defectID}
    edges['~id'] = 'defect-l-' + df['stmAdaPathLinkID'] + '-' + df['defect_id']
    # From: w{linkID} (OSM way ID format)
    edges['~from'] = 'w' + df['stmAdaPathLinkID']
    # To: defect node
    edges['~to'] = df['defect_node_id']
    edges['~label'] = LABELS['DEFECT']
    edges = add_graph_metadata(edges, timestamp)
    
    return nodes, edges


def format_ramp_nodes_and_edges(df: pd.DataFrame, timestamp: str) -> tuple:
    """
    Format ramps as nodes and edges from crossing link to ramp node.
    Pattern: (w{crossingLinkID})-[RAMP]->(ramp-{crossingLinkID}-{rampID})
    Node ID: ramp-{crossingLinkID}-{rampID}
    Edge ID: ramp-l-{crossingLinkID}-{rampID}
    ~from: w{crossingLinkID}
    """
    df = df.copy()
    
    # Use primary crossing link ID (stmPedRampCrossingLinkID1)
    df = apply_link_id_mapping(df, 'stmPedRampCrossingLinkID1')
    
    # Filter out invalid link IDs
    df = df[(df['stmAdaPathLinkID'] != '0') & (df['stmAdaPathLinkID'].notna())]
    
    # Asset IDs provide stable identifiers across full and incremental loads.
    df = df[pd.to_numeric(df['stmPedRampID'], errors='coerce').notna()]
    df['ramp_id'] = pd.to_numeric(df['stmPedRampID'], errors='coerce').astype('int64').astype(str)

    # Create ramp node IDs: ramp-{linkID}-{rampID}
    df['ramp_node_id'] = 'ramp-' + df['stmAdaPathLinkID'] + '-' + df['ramp_id']
    
    # --- NODES ---
    nodes = pd.DataFrame()
    nodes['~id'] = df['ramp_node_id']
    nodes['~label'] = NODE_LABELS['RAMP']
    nodes = add_graph_metadata(nodes, timestamp)
    
    # Add ramp ID
    nodes[f'stmPedRampID{NEPTUNE_TYPES["string"]}'] = df['stmPedRampID'].astype(str)
    nodes[f'stmPedRampCrossingLinkID1{NEPTUNE_TYPES["string"]}'] = (
        df['stmPedRampCrossingLinkID1'].astype(str)
    )
    
    # Add location data
    if 'stmPedRampLongitudeVideoLinear' in df.columns:
        nodes[f'stmLocationLongitude{NEPTUNE_TYPES["string"]}'] = df['stmPedRampLongitudeVideoLinear'].astype(str)
    if 'stmPedRampLatitudeVideoLinear' in df.columns:
        nodes[f'stmLocationLatitude{NEPTUNE_TYPES["string"]}'] = df['stmPedRampLatitudeVideoLinear'].astype(str)
    if 'stmPedRampType' in df.columns:
        nodes[f'stmPedRampType{NEPTUNE_TYPES["string"]}'] = df['stmPedRampType'].astype(str)
    
    # Add all measurement columns
    measure_cols = ['stmPedRampWidth', 'stmPedRampSlope', 'stmPedRampCrossSlope',
                   'stmPedRampGutterSlope', 'stmPedRampPassingWidth', 'stmPedRampPassingCrossSlope',
                   'stmPedRampFlareSlopeLeft', 'stmPedRampFlareSlopeRight',
                   'stmPedRampTransitionSlopeLeft', 'stmPedRampTransitionCrossSlopeLeft',
                   'stmPedRampTransitionSlopeRight', 'stmPedRampTransitionCrossSlopeRight',
                   'stmPedRampLandingMinimumWidth', 'stmPedRampLandingCrossSlope']
    for col in measure_cols:
        if col in df.columns:
            nodes[f'{col}{NEPTUNE_TYPES["string"]}'] = format_numeric_property(df[col])
    
    # Add condition columns
    condition_cols = ['stmPedRampSmooth', 'stmPedRampFlushAtTop', 'stmPedRampFlushAtBottom',
                     'stmPedRampFlushAtStreet', 'stmPedRampWarningSurfacePresent',
                     'stmPedRampWarningSurfaceCondition']
    for col in condition_cols:
        if col in df.columns:
            nodes[f'{col}{NEPTUNE_TYPES["string"]}'] = df[col].astype(str)
    
    # --- EDGES ---
    edges = pd.DataFrame()
    # Edge ID: ramp-l-{linkID}-{rampID}
    edges['~id'] = 'ramp-l-' + df['stmAdaPathLinkID'] + '-' + df['ramp_id']
    # From: w{linkID} (OSM way ID format for crossing link)
    edges['~from'] = 'w' + df['stmAdaPathLinkID']
    # To: ramp node
    edges['~to'] = df['ramp_node_id']
    edges['~label'] = LABELS['RAMP']
    edges = add_graph_metadata(edges, timestamp)
    
    return nodes, edges


def format_curb_cut_nodes_and_edges(df: pd.DataFrame, timestamp: str) -> tuple:
    """
    Format curb cuts as nodes and edges from sidewalk to curb cut node.
    Pattern: (w{linkID})-[CURB-CUT]->(curb-cut-{linkID}-{curbCutID})
    Node ID: curb-cut-{linkID}-{curbCutID}
    Edge ID: curb-cut-l-{linkID}-{curbCutID}
    ~from: w{linkID}
    """
    df = df.copy()
    df = apply_link_id_mapping(df, 'stmCurbCutPedLinkID')
    df = df[(df['stmAdaPathLinkID'] != '0') & (df['stmAdaPathLinkID'].notna())]
    
    # Asset IDs provide stable identifiers across full and incremental loads.
    df = df[pd.to_numeric(df['stmCurbCutID'], errors='coerce').notna()]
    df['curb_cut_id'] = pd.to_numeric(df['stmCurbCutID'], errors='coerce').astype('int64').astype(str)

    df['curb_cut_node_id'] = 'curb-cut-' + df['stmAdaPathLinkID'] + '-' + df['curb_cut_id']
    
    # NODES
    nodes = pd.DataFrame()
    nodes['~id'] = df['curb_cut_node_id']
    nodes['~label'] = NODE_LABELS['CURB_CUT']
    nodes = add_graph_metadata(nodes, timestamp)
    nodes[f'stmCurbCutID{NEPTUNE_TYPES["string"]}'] = df['stmCurbCutID'].astype(str)
    nodes[f'stmCurbCutPedLinkID{NEPTUNE_TYPES["string"]}'] = (
        df['stmCurbCutPedLinkID'].astype(str)
    )
    if 'stmCurbCutType' in df.columns:
        nodes[f'stmCurbCutType{NEPTUNE_TYPES["string"]}'] = df['stmCurbCutType'].astype(str)
    if 'stmCurbCutLongitude' in df.columns:
        nodes[f'stmLocationLongitude{NEPTUNE_TYPES["string"]}'] = df['stmCurbCutLongitude'].astype(str)
    if 'stmCurbCutLatitude' in df.columns:
        nodes[f'stmLocationLatitude{NEPTUNE_TYPES["string"]}'] = df['stmCurbCutLatitude'].astype(str)
    
    # Add measurements
    measure_cols = ['stmCurbCutWidthTop', 'stmCurbCutWidthBottom', 'stmCurbCutDepth',
                   'stmCurbCutPassingWidth', 
                   'stmCurbCutCrossSlope', 'stmCurbCutFlareSlopeLeft', 'stmCurbCutFlareSlopeRight',
                   'stmCurbCutRampSlopeLeft', 'stmCurbCutRampCrossSlopeLeft',
                   'stmCurbCutRampSlopeRight', 'stmCurbCutRampCrossSlopeRight']
    for col in measure_cols:
        if col in df.columns:
            nodes[f'{col}{NEPTUNE_TYPES["string"]}'] = format_numeric_property(df[col])
    
    # Add problem columns
    problem_cols = [col for col in df.columns if 'Problem' in col]
    for col in problem_cols:
        nodes[f'{col}{NEPTUNE_TYPES["string"]}'] = df[col].astype(str)
    
    # EDGES
    edges = pd.DataFrame()
    edges['~id'] = 'curb-cut-l-' + df['stmAdaPathLinkID'] + '-' + df['curb_cut_id']
    edges['~from'] = 'w' + df['stmAdaPathLinkID']
    edges['~to'] = df['curb_cut_node_id']
    edges['~label'] = LABELS['CURB_CUT']
    edges = add_graph_metadata(edges, timestamp)
    
    return nodes, edges


def format_crossing_nodes_and_edges(df: pd.DataFrame, timestamp: str) -> tuple:
    """Format crossings as nodes and edges from sidewalk to crossing node.
    Pattern: (w{linkID})-[CROSSING]->(crossing-{linkID}-{seq})
    """
    df = df.copy()
    df = apply_link_id_mapping(df, 'stmCrossingLinkID')
    df = df[(df['stmAdaPathLinkID'] != '0') & (df['stmAdaPathLinkID'].notna())]
    
    # Group by link ID to assign sequence numbers
    df = df.sort_values(['stmAdaPathLinkID', 'stmCrossingLinkID'])
    df['seq'] = df.groupby('stmAdaPathLinkID').cumcount() + 1
    
    df['crossing_node_id'] = 'crossing-' + df['stmAdaPathLinkID'] + '-' + df['seq'].astype(str)
    
    # NODES
    nodes = pd.DataFrame()
    nodes['~id'] = df['crossing_node_id']
    nodes['~label'] = NODE_LABELS['CROSSING']
    nodes = add_graph_metadata(nodes, timestamp)
    nodes[f'stmCrossingID{NEPTUNE_TYPES["string"]}'] = df['stmCrossingLinkID'].astype(str)
    nodes[f'stmCrossingLinkID{NEPTUNE_TYPES["string"]}'] = df['stmCrossingLinkID'].astype(str)
    
    # Add crossing attributes
    attr_cols = ['stmCrossingSignalControlledIntersection', 'stmCrossingStopControlledIntersection',
                'stmCrossingCrosswalkPresent', 'stmCrossingCrosswalkComplete',
                'stmCrossingCrosswalkandRampsAligned', 'stmCrossingCrosswalkStyle',
                'stmCrossingCrosswalkPaintConditions']
    for col in attr_cols:
        if col in df.columns:
            nodes[f'{col}{NEPTUNE_TYPES["string"]}'] = df[col].astype(str)
    
    # EDGES
    edges = pd.DataFrame()
    edges['~id'] = 'crossing-l-' + df['stmAdaPathLinkID'] + '-' + df['seq'].astype(str)
    edges['~from'] = 'w' + df['stmAdaPathLinkID']
    edges['~to'] = df['crossing_node_id']
    edges['~label'] = LABELS['CROSSING']
    edges = add_graph_metadata(edges, timestamp)
    
    return nodes, edges


def format_bus_stop_nodes_and_edges(df: pd.DataFrame, timestamp: str) -> tuple:
    """Format bus stops as nodes and edges from sidewalk to bus stop node.
    Pattern: (w{linkID})-[BUS-STOP]->(bus-stop-{linkID}-{seq})
    """
    df = df.copy()
    df = apply_link_id_mapping(df, 'stmBusStopPedLinkID')
    df = df[(df['stmAdaPathLinkID'] != '0') & (df['stmAdaPathLinkID'].notna())]
    
    # Group by link ID to assign sequence numbers
    df = df.sort_values(['stmAdaPathLinkID', 'stmBusStopID'])
    df['seq'] = df.groupby('stmAdaPathLinkID').cumcount() + 1
    
    df['bus_stop_node_id'] = 'bus-stop-' + df['stmAdaPathLinkID'] + '-' + df['seq'].astype(str)
    
    # NODES
    nodes = pd.DataFrame()
    nodes['~id'] = df['bus_stop_node_id']
    nodes['~label'] = NODE_LABELS['BUS_STOP']
    nodes = add_graph_metadata(nodes, timestamp)
    nodes[f'stmBusStopID{NEPTUNE_TYPES["string"]}'] = df['stmBusStopID'].astype(str)
    nodes[f'stmBusStopPedLinkID{NEPTUNE_TYPES["string"]}'] = df['stmBusStopPedLinkID'].astype(str)
    
    if 'stmBusStopNumber' in df.columns:
        nodes[f'stmBusStopNumber{NEPTUNE_TYPES["string"]}'] = df['stmBusStopNumber'].astype(str)
    if 'stmBusStopLongitude' in df.columns:
        nodes[f'stmBusStopLongitude{NEPTUNE_TYPES["string"]}'] = df['stmBusStopLongitude'].astype(str)
    if 'stmBusStopLatitude' in df.columns:
        nodes[f'stmBusStopLatitude{NEPTUNE_TYPES["string"]}'] = df['stmBusStopLatitude'].astype(str)
    
    # Add bus stop attributes
    attr_cols = ['stmBusStopPulloutPresent', 'stmBusStopLandingPadWidth', 
                'stmBusStopLandingPadWidthCrossSlope', 'stmBusStopLandingPadDepth',
                'stmBusStopLandingPadSurfaceCondition', 'stmBusStopLandingPadObstructions',
                'stmBusStopDirectPathToBusDoor', 'stmBusStopCurbRampToBusDoor']
    for col in attr_cols:
        if col in df.columns:
            nodes[f'{col}{NEPTUNE_TYPES["string"]}'] = df[col].astype(str)
    
    # EDGES
    edges = pd.DataFrame()
    edges['~id'] = 'bus-stop-l-' + df['stmAdaPathLinkID'] + '-' + df['seq'].astype(str)
    edges['~from'] = 'w' + df['stmAdaPathLinkID']
    edges['~to'] = df['bus_stop_node_id']
    edges['~label'] = LABELS['BUS_STOP']
    edges = add_graph_metadata(edges, timestamp)
    
    return nodes, edges
