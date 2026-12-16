"""SQL queries for bus stop data."""

BUS_STOPS_QUERY = """
SELECT 
    stmBusStopID,
    stmBusStopPedLinkID,
    stmBusStopName,
    stmBusStopLatitude,
    stmBusStopLongitude,
    stmBusStopShelterPresent,
    stmBusStopBenchPresent,
    stmBusStopSignPresent,
    created_at
FROM stm_bus_stop
WHERE created_at > %s
    AND stmBusStopPedLinkID IS NOT NULL
ORDER BY stmBusStopID;
"""

BUS_STOPS_QUERY_FULL = """
SELECT 
    stmBusStopID,
    stmBusStopPedLinkID,
    stmBusStopName,
    stmBusStopLatitude,
    stmBusStopLongitude,
    stmBusStopShelterPresent,
    stmBusStopBenchPresent,
    stmBusStopSignPresent,
    created_at
FROM stm_bus_stop
WHERE stmBusStopPedLinkID IS NOT NULL
ORDER BY stmBusStopID;
"""
