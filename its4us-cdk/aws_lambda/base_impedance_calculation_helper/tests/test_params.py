import json

from params import find_params


def test_missing_dataset_defaults_to_area_one(monkeypatch):
    monkeypatch.delenv("DATASET_ID", raising=False)

    params = find_params({"body": {}})

    assert params["DATASETID"] == "area-1"


def test_dataset_id_is_explicitly_overridable():
    params = find_params({"body": json.dumps({"id": "area-2"})})

    assert params["DATASETID"] == "area-2"


def test_dataset_id_rejects_query_syntax():
    try:
        find_params({"body": {"id": "area-1' RETURN n //"}})
    except ValueError as error:
        assert "unsupported characters" in str(error)
    else:
        raise AssertionError("unsafe dataset ID was accepted")
