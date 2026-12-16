"""SQL queries for curb cut data."""

CURB_CUTS_QUERY = """
SELECT 
    stmCurbCutID,
    stmCurbCutPedLinkID,
    stmCurbCutType,
    stmCurbCutWidthTop,
    stmCurbCutWidthBottom,
    stmCurbCutDepth,
    stmCurbCutPassingWidth,
    stmCurbCutCrossSlope,
    stmCurbCutFlareSlopeLeft,
    stmCurbCutFlareSlopeRight,
    stmCurbCutRampSlopeLeft,
    stmCurbCutRampCrossSlopeLeft,
    stmCurbCutRampSlopeRight,
    stmCurbCutRampCrossSlopeRight,
    stmCurbCutProblem,
    stmCurbCutLongitude,
    stmCurbCutLatitude,
    stmCurbCutLastUpdate
FROM stm_curb_cut
WHERE stmCurbCutLastUpdate > %s
    AND stmCurbCutPedLinkID IS NOT NULL
ORDER BY stmCurbCutID;
"""

CURB_CUTS_QUERY_FULL = """
SELECT 
    stmCurbCutID,
    stmCurbCutPedLinkID,
    stmCurbCutType,
    stmCurbCutWidthTop,
    stmCurbCutWidthBottom,
    stmCurbCutDepth,
    stmCurbCutPassingWidth,
    stmCurbCutCrossSlope,
    stmCurbCutFlareSlopeLeft,
    stmCurbCutFlareSlopeRight,
    stmCurbCutRampSlopeLeft,
    stmCurbCutRampCrossSlopeLeft,
    stmCurbCutRampSlopeRight,
    stmCurbCutRampCrossSlopeRight,
    stmCurbCutProblem,
    stmCurbCutLongitude,
    stmCurbCutLatitude,
    stmCurbCutLastUpdate
FROM stm_curb_cut
WHERE stmCurbCutPedLinkID IS NOT NULL
ORDER BY stmCurbCutID;
"""
