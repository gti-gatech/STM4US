"""SQL queries for crossing data."""

CROSSINGS_QUERY = """
SELECT 
    stmCrossingLinkID,
    stmCrossingSignalControlledIntersection,
    stmCrossingStopControlledIntersection,
    stmCrossingCrosswalkPresent,
    stmCrossingCrosswalkComplete,
    stmCrossingCrosswalkandRampsAligned,
    stmCrossingNSRamp,
    stmCrossingNSLanding,
    stmCrossingFSRamp,
    stmCrossingFSLanding,
    created_at
FROM stm_crossing
WHERE created_at > %s
    AND stmCrossingLinkID IS NOT NULL
ORDER BY stmCrossingLinkID;
"""

CROSSINGS_QUERY_FULL = """
SELECT 
    stmCrossingLinkID,
    stmCrossingSignalControlledIntersection,
    stmCrossingStopControlledIntersection,
    stmCrossingCrosswalkPresent,
    stmCrossingCrosswalkComplete,
    stmCrossingCrosswalkandRampsAligned,
    stmCrossingNSRamp,
    stmCrossingNSLanding,
    stmCrossingFSRamp,
    stmCrossingFSLanding,
    created_at
FROM stm_crossing
WHERE stmCrossingLinkID IS NOT NULL
ORDER BY stmCrossingLinkID;
"""
