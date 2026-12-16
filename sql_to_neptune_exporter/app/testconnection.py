#!/usr/bin/env python3
"""
Test script to verify database connectivity and query execution.
"""
import sys
import os

# Add current directory to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dbconfig import DB_CONFIG
import querysidewalk as sidewalk
import pymysql
import pandas as pd

def test_connection():
    """Test MySQL database connection."""
    print("Testing database connection...")
    try:
        conn = pymysql.connect(**DB_CONFIG)
        print("✓ Database connection successful")
        conn.close()
        return True
    except Exception as e:
        print(f"✗ Database connection failed: {e}")
        return False

def test_query():
    """Test sidewalk query execution."""
    print("\nTesting sidewalk query...")
    try:
        conn = pymysql.connect(**DB_CONFIG)
        df = pd.read_sql(sidewalk.SIDEWALK_QUERY_FULL, conn)
        print(f"✓ Query successful - fetched {len(df)} rows")
        print(f"  Columns: {list(df.columns)}")
        if len(df) > 0:
            print(f"  Sample row: {df.iloc[0].to_dict()}")
        conn.close()
        return True
    except Exception as e:
        print(f"✗ Query failed: {e}")
        return False

def test_imports():
    """Test all module imports."""
    print("\nTesting module imports...")
    try:
        from dbconfig import DB_CONFIG
        from neptuneconfig import LABELS, DATASET_ID
        print("✓ Config imports successful")
        
        import querysidewalk, querydefects, queryramps
        print("✓ Query imports successful")
        
        from neptuneformatter import format_nodes, format_sidewalk_edges
        print("✓ Transformer imports successful")
        
        from utillogger import setup_logger
        from utiltimestamptracker import get_last_sync_timestamp
        print("✓ Utils imports successful")
        
        return True
    except Exception as e:
        print(f"✗ Import failed: {e}")
        return False

def main():
    """Run all tests."""
    print("="*60)
    print("SQL to Neptune Exporter - Test Suite")
    print("="*60)
    
    results = []
    results.append(("Imports", test_imports()))
    results.append(("Database Connection", test_connection()))
    results.append(("Query Execution", test_query()))
    
    print("\n" + "="*60)
    print("Test Results:")
    print("="*60)
    
    for name, success in results:
        status = "PASS" if success else "FAIL"
        symbol = "✓" if success else "✗"
        print(f"{symbol} {name}: {status}")
    
    all_passed = all(result[1] for result in results)
    
    print("="*60)
    if all_passed:
        print("All tests passed!")
        return 0
    else:
        print("Some tests failed.")
        return 1

if __name__ == '__main__':
    sys.exit(main())
