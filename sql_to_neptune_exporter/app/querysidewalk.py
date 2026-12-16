"""SQL queries for sidewalk data."""

SIDEWALK_QUERY = """
SELECT 
    stmPedLinkID,
    stmAdaPathLinkID,
    stmAdaPathLinkType,
    stmAdaPathLinkLength,
    stmAdaPathLinkTravelTime,
    stmAdaPathNodeAID,
    stmAdaPathNodeBID,
    stmAdaPathNodeALat,
    stmAdaPathNodeALon,
    stmAdaPathNodeBLat,
    stmAdaPathNodeBLon,
    created_at
FROM stm_ped_link
WHERE created_at > %s
ORDER BY stmPedLinkID;
"""

SIDEWALK_QUERY_FULL = """
SELECT 
    stmPedLinkID,
    stmAdaPathLinkID,
    stmAdaPathLinkType,
    stmAdaPathLinkLength,
    stmAdaPathLinkTravelTime,
    stmAdaPathNodeAID,
    stmAdaPathNodeBID,
    stmAdaPathNodeALat,
    stmAdaPathNodeALon,
    stmAdaPathNodeBLat,
    stmAdaPathNodeBLon,
    created_at
FROM stm_ped_link
ORDER BY stmPedLinkID;
"""
