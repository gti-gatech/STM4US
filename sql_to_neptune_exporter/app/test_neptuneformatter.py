import pandas as pd
import pytest

from neptuneformatter import format_sidewalk_edges


def sidewalk_row(link_id=42):
    return {
        "stmAdaPathLinkID": link_id,
        "stmAdaPathNodeAID": 1,
        "stmAdaPathNodeBID": 2,
        "stmAdaPathNodeALat": 1.0,
        "stmAdaPathNodeALon": 2.0,
        "stmAdaPathNodeBLat": 3.0,
        "stmAdaPathNodeBLon": 4.0,
        "stmAdaPathLinkLength": 0.1,
    }


def test_sidewalk_formatter_emits_one_ordered_edge():
    result = format_sidewalk_edges(pd.DataFrame([sidewalk_row()]), "now")

    assert len(result) == 1
    assert result.iloc[0]["~id"] == "s42"
    assert result.iloc[0]["~from"] == "n1"
    assert result.iloc[0]["~to"] == "n2"
    assert result.iloc[0]["__datasetid:String(single)"] == "area-1"


def test_sidewalk_formatter_rejects_duplicate_link_ids():
    with pytest.raises(ValueError, match="Duplicate sidewalk link IDs"):
        format_sidewalk_edges(
            pd.DataFrame([sidewalk_row(), sidewalk_row()]),
            "now",
        )
