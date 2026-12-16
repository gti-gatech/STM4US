"""
Timestamp tracker for incremental updates.
"""
import json
import os
from datetime import datetime
from pathlib import Path

TIMESTAMP_FILE = '/app/lastsynctimestamps.json'


def load_last_sync_timestamps() -> dict:
    """Load last sync timestamps from file."""
    if not os.path.exists(TIMESTAMP_FILE):
        return {}
    
    try:
        with open(TIMESTAMP_FILE, 'r') as f:
            return json.load(f)
    except (json.JSONDecodeError, IOError):
        return {}


def save_last_sync_timestamps(timestamps: dict):
    """Save current sync timestamps to file."""
    try:
        with open(TIMESTAMP_FILE, 'w') as f:
            json.dump(timestamps, f, indent=2, default=str)
    except IOError as e:
        raise Exception(f"Failed to save timestamps: {e}")


def get_last_sync_timestamp(table_name: str) -> str:
    """
    Get last sync timestamp for a table.
    
    Args:
        table_name: Name of the database table
        
    Returns:
        Timestamp string or epoch if never synced
    """
    timestamps = load_last_sync_timestamps()
    # Default to epoch if never synced
    return timestamps.get(table_name, '1970-01-01 00:00:00')


def update_sync_timestamp(table_name: str, timestamp: datetime):
    """
    Update last sync timestamp for a table.
    
    Args:
        table_name: Name of the database table
        timestamp: datetime object of sync time
    """
    timestamps = load_last_sync_timestamps()
    timestamps[table_name] = timestamp.strftime('%Y-%m-%d %H:%M:%S')
    save_last_sync_timestamps(timestamps)
