"""SQL queries for ramp data."""

RAMPS_QUERY = """
SELECT 
    stmPedRampID,
    stmPedRampCrossingLinkID1,
    stmPedRampCrossingLinkID2,
    stmPedRampCrossingLinkID3,
    stmPedRampCrossingLinkID4,
    stmPedRampLongitudeVideoLinear,
    stmPedRampLatitudeVideoLinear,
    stmPedRampWidth,
    stmPedRampSlope,
    stmPedRampCrossSlope,
    stmPedRampGutterSlope,
    stmPedRampPassingWidth,
    stmPedRampPassingCrossSlope,
    stmPedRampFlareSlopeLeft,
    stmPedRampFlareSlopeRight,
    stmPedRampSmooth,
    stmPedRampFlushAtTop,
    stmPedRampFlushAtBottom,
    stmPedRampFlushAtStreet,
    stmPedRampWarningSurfacePresent,
    stmPedRampWarningSurfaceCondition,
    stmPedRampTransitionSlopeLeft,
    stmPedRampTransitionCrossSlopeLeft,
    stmPedRampTransitionSlopeRight,
    stmPedRampTransitionCrossSlopeRight,
    stmPedRampLandingMinimumWidth,
    stmPedRampLandingCrossSlope,
    created_at
FROM stm_ramps
WHERE created_at > %s
ORDER BY stmPedRampID;
"""

RAMPS_QUERY_FULL = """
SELECT 
    stmPedRampID,
    stmPedRampCrossingLinkID1,
    stmPedRampCrossingLinkID2,
    stmPedRampCrossingLinkID3,
    stmPedRampCrossingLinkID4,
    stmPedRampLongitudeVideoLinear,
    stmPedRampLatitudeVideoLinear,
    stmPedRampWidth,
    stmPedRampSlope,
    stmPedRampCrossSlope,
    stmPedRampGutterSlope,
    stmPedRampPassingWidth,
    stmPedRampPassingCrossSlope,
    stmPedRampFlareSlopeLeft,
    stmPedRampFlareSlopeRight,
    stmPedRampSmooth,
    stmPedRampFlushAtTop,
    stmPedRampFlushAtBottom,
    stmPedRampFlushAtStreet,
    stmPedRampWarningSurfacePresent,
    stmPedRampWarningSurfaceCondition,
    stmPedRampTransitionSlopeLeft,
    stmPedRampTransitionCrossSlopeLeft,
    stmPedRampTransitionSlopeRight,
    stmPedRampTransitionCrossSlopeRight,
    stmPedRampLandingMinimumWidth,
    stmPedRampLandingCrossSlope,
    created_at
FROM stm_ramps
ORDER BY stmPedRampID;
"""
