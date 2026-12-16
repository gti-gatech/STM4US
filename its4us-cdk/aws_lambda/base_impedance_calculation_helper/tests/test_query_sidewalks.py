from unittest.mock import MagicMock

import query_sidewalks


def test_queries_are_directed_dataset_scoped_and_parameterized(monkeypatch):
    driver = MagicMock()
    driver.run_query.return_value = []
    monkeypatch.setattr(query_sidewalks, "GraphDatabaseDriver", lambda params: driver)

    params = {
        "ENV": "prod",
        "DATASETID": "area-1",
        "SIDEWALK_LABEL": "GT/CE-SIDEWALK",
        "DEFECT_LABEL": "GT/CE-SIDEWALK-DEFECT",
        "RAMP_LABEL": "GT/CE-SIDEWALK-RAMP",
        "CURB_LABEL": "GT/CE-SIDEWALK-CURB",
        "CURB_CUT_LABEL": "GT/CE-SIDEWALK-CURB-CUT",
        "CROSSING_LABEL": "GT/CE-SIDEWALK-CROSSING",
        "BUS_STOP_LABEL": "GT/CE-SIDEWALK-BUS-STOP",
        "SIDEWALK_LINK_ATTRS": {
            "__datasetid": "__datasetid",
            "stmAdaPathLinkID": "stmAdaPathLinkID",
            "stmAdaPathLinkLength": "stmAdaPathLinkLength",
            "ID(na)": "ID(na)",
            "ID(nb)": "ID(nb)",
        },
    }

    query_sidewalks.query_sidewalks(params)

    assert driver.run_query.call_count == 7
    for call in driver.run_query.call_args_list:
        _, query, attrs = call.args
        assert "]->" in query
        assert "]-(" not in query
        assert "$dataset_id" in query
        assert "'area-1'" not in query
        assert attrs == {"dataset_id": "area-1"}

    feature_queries = [call.args[1] for call in driver.run_query.call_args_list[1:]]
    assert all("RETURN DISTINCT n" in query for query in feature_queries)
