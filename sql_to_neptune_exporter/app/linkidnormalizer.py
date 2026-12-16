"""
Link ID normalizer - ports normalize_link_id() from Lambda.
"""
import pandas as pd
import numpy as np


def normalize_link_id(series: pd.Series) -> pd.Series:
    """
    Normalize link ID series to string format.
    Matches Lambda normalize_link_id() behavior.
    
    Args:
        series: pandas Series with link IDs
        
    Returns:
        Series with normalized string IDs
    """
    # Convert to numeric, coercing errors to NaN
    numeric_series = pd.to_numeric(series, errors='coerce')
    return (
        numeric_series
        .fillna(0)
        .astype('int')
        .astype('str')
    )


def apply_link_id_mapping(df: pd.DataFrame, source_col: str, target_col: str = 'stmAdaPathLinkID') -> pd.DataFrame:
    """
    Create normalized link ID column for joining to sidewalks.
    
    Args:
        df: DataFrame with source link ID column
        source_col: Name of source column (e.g., 'stmAssetDefectReportPedLinkID')
        target_col: Name of target column (default: 'stmAdaPathLinkID')
        
    Returns:
        DataFrame with new normalized column
    """
    df[target_col] = normalize_link_id(df[source_col])
    return df
