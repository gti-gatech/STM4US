"""SQL queries for defect data."""

DEFECTS_QUERY = """
SELECT 
    stmAssetDefectReportID,
    stmAssetDefectReportPedLinkID,
    stmAssetDefectReportProblemFeature AS stmAssetDefectReportType,
    stmAssetDefectReportProblemLocationLongitude AS stmAssetDefectReportLongitude,
    stmAssetDefectReportProblemLocationLatitude AS stmAssetDefectReportLatitude,
    stmAssetDefectReportProblemLinkSurfaceRoughness,
    stmAssetDefectReportProblemLinkDisjoint,
    stmAssetDefectReportProblemLinkDebris,
    stmAssetDefectReportProblemLinkPothole,
    stmAssetDefectReportProblemLinkOther,
    created_at
FROM stm_asset_defect_report
WHERE created_at > %s
    AND stmAssetDefectReportPedLinkID IS NOT NULL
ORDER BY stmAssetDefectReportID;
"""

DEFECTS_QUERY_FULL = """
SELECT 
    stmAssetDefectReportID,
    stmAssetDefectReportPedLinkID,
    stmAssetDefectReportProblemFeature AS stmAssetDefectReportType,
    stmAssetDefectReportProblemLocationLongitude AS stmAssetDefectReportLongitude,
    stmAssetDefectReportProblemLocationLatitude AS stmAssetDefectReportLatitude,
    stmAssetDefectReportProblemLinkSurfaceRoughness,
    stmAssetDefectReportProblemLinkDisjoint,
    stmAssetDefectReportProblemLinkDebris,
    stmAssetDefectReportProblemLinkPothole,
    stmAssetDefectReportProblemLinkOther,
    created_at
FROM stm_asset_defect_report
WHERE stmAssetDefectReportPedLinkID IS NOT NULL
ORDER BY stmAssetDefectReportID;
"""
