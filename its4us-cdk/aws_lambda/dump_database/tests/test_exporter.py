import csv
import io
import json
import pytest

from dump_database_data import (
    serialize_value,
    WholeGraphExporter,
    MultipartCsvWriter,
    validate_part_size,
)
from query_sidewalks import (
    KNOWN_NODE_LABELS,
    KNOWN_RELATIONSHIP_TYPES,
    node_export_query,
    relationship_export_query,
)
from params import find_params


class FakeRecord(dict):
    def data(self):
        return self


class FakeNode:
    def __init__(self, element_id, labels, properties, legacy_id):
        self.element_id = element_id
        self.labels = set(labels)
        self._properties = properties
        self.id = legacy_id

    def items(self):
        return self._properties.items()


class FakeRelationship:
    def __init__(self, element_id, relationship_type, properties, legacy_id):
        self.element_id = element_id
        self.type = relationship_type
        self._properties = properties
        self.id = legacy_id

    def items(self):
        return self._properties.items()


class FakeGraph:
    fetch_size = 2

    def __init__(self):
        self.queries = []
        node_a = FakeNode("n-1", ["FUTURE", "OSM-NODE"], {"__datasetid": "all", "name": "a,b"}, 1)
        node_b = FakeNode("n-2", ["FUTURE"], {"other": "line\nquote\""}, 2)
        relationship = FakeRelationship("r-1", "FUTURE-LINK", {"__datasetid": "all", "speed": 3}, 4)
        self.records = {
            "MATCH (n:`FUTURE`) RETURN n": [FakeRecord(n=node_a), FakeRecord(n=node_b)],
            "MATCH (n:`OSM-NODE`) RETURN n": [FakeRecord(n=node_a)],
            "MATCH (source)-[r:`FUTURE-LINK`]->(target) RETURN r, id(source) AS source_node_element_id, id(target) AS end_node_element_id": [
                FakeRecord(
                    r=relationship,
                    source_node_element_id="n-1",
                    end_node_element_id="n-2",
                ),
            ],
        }

    def stream_query(self, query, parameters=None):
        self.queries.append(query)
        yield from self.records.get(query, [])


class FakeS3:
    def __init__(self):
        self.calls = []
        self.objects = {}
        self.uploads = {}

    def create_multipart_upload(self, **kwargs):
        self.calls.append("create")
        upload_id = str(len(self.uploads) + 1)
        self.uploads[upload_id] = {"key": kwargs["Key"], "parts": {}}
        return {"UploadId": upload_id}

    def upload_part(self, **kwargs):
        self.calls.append("part")
        self.uploads[kwargs["UploadId"]]["parts"][kwargs["PartNumber"]] = kwargs["Body"]
        return {"ETag": str(kwargs["PartNumber"])}

    def complete_multipart_upload(self, **kwargs):
        self.calls.append("complete")
        upload = self.uploads[kwargs["UploadId"]]
        body = b"".join(upload["parts"][number] for number in sorted(upload["parts"]))
        self.objects[upload["key"]] = body

    def abort_multipart_upload(self, **kwargs):
        self.calls.append("abort")

    def put_object(self, **kwargs):
        self.calls.append("manifest")
        self.objects[kwargs["Key"]] = kwargs["Body"]


def test_registered_queries_use_specific_identifiers():
    assert node_export_query("future") == "MATCH (n:`future`) RETURN n"
    assert relationship_export_query("future-link") == (
        "MATCH (source)-[r:`future-link`]->(target) "
        "RETURN r, id(source) AS source_node_element_id, "
        "id(target) AS end_node_element_id"
    )


def test_known_graph_schema_contains_active_and_legacy_types():
    assert {
        "NAVIGATOR-EVENT", "NAVIGATOR-EVENT-COMMENT", "NAVIGATOR-EVENT-PROPERTY", "VDS",
        "SIDEWALK", "CROSSWALK", "GT/CE-SIDEWALK",
    }.issubset(KNOWN_NODE_LABELS)
    assert {
        "link", "NAVIGATOR-EVENT",
        "GT/CE-SIDEWALK", "IMPEDANCE", "BASE-IMPEDANCE", "NODE-A", "NODE-B",
    }.issubset(KNOWN_RELATIONSHIP_TYPES)


def test_serialization_is_deterministic_and_csv_safe():
    assert serialize_value(["x", {"b": 2, "a": 1}]) == '["x",{"a":1,"b":2}]'
    assert serialize_value({"quote": "a,b\n\""}) == '{"quote":"a,b\\n\\\""}'
    output = io.StringIO()
    csv.writer(output, lineterminator="\n").writerow([serialize_value("a,b\n\""), serialize_value(None)])
    assert output.getvalue() == '"a,b\n""",\n'


def test_multipart_configuration_and_abort_are_bounded():
    with pytest.raises(ValueError):
        validate_part_size(1024)
    s3 = FakeS3()
    writer = MultipartCsvWriter(s3, "exports", "dump/file.csv", part_size=5 * 1024 * 1024)
    writer.abort()
    assert "abort" in s3.calls


def test_params_ignore_dataset_input_and_create_distinct_prefixes(monkeypatch):
    monkeypatch.setenv("QUERY_URL", "bolt://database")
    monkeypatch.setenv("ADMIN_LOG_BUCKET", "admin")
    first = find_params({"queryStringParameters": {"id": "one"}})
    second = find_params({"queryStringParameters": {"id": "two"}})
    assert first["EXPORT_PREFIX"] != second["EXPORT_PREFIX"]
    assert first["EXPORT_PREFIX"].startswith("dump/")
    assert "DATASETID" not in first


def test_malformed_events_are_rejected():
    with pytest.raises(ValueError):
        find_params(None)
    with pytest.raises(ValueError):
        find_params({"_dump_worker": True, "export": {}})


def test_export_preserves_labels_properties_and_publishes_manifest_last():
    s3 = FakeS3()
    params = {
        "EXPORT_BUCKET": "admin",
        "EXPORT_PREFIX": "dump/20261209/invocation/",
        "SNAPSHOT_DATE": "20261209",
        "EXPORT_STARTED_AT": "2026-12-09T00:00:00+00:00",
        "MULTIPART_PART_SIZE": 5 * 1024 * 1024,
        "NODE_LABELS": ["FUTURE"],
        "RELATIONSHIP_TYPES": ["FUTURE-LINK"],
    }
    graph = FakeGraph()
    result = WholeGraphExporter(params, s3_client=s3, driver=graph).export()

    assert result["status"] == "COMPLETED"
    assert result["recordCount"] == 3
    assert list(s3.objects)[-1] == "dump/20261209/invocation/manifest.csv"
    future = s3.objects["dump/20261209/invocation/nodes/FUTURE.csv"].decode()
    assert "element_id,legacy_id,labels,__datasetid,properties_json" in future
    future_rows = list(csv.DictReader(io.StringIO(future)))
    assert future_rows[0]["element_id"] == "n-1"
    assert json.loads(future_rows[0]["properties_json"]) == {
        "__datasetid": "all", "name": "a,b"
    }
    relationship = s3.objects[
        "dump/20261209/invocation/relationships/FUTURE-LINK.csv"
    ].decode()
    relationship_rows = list(csv.DictReader(io.StringIO(relationship)))
    assert relationship_rows[0]["element_id"] == "r-1"
    assert json.loads(relationship_rows[0]["properties_json"]) == {
        "__datasetid": "all", "speed": 3
    }
    assert all(query.endswith("RETURN n") or query.endswith(
        "RETURN r, id(source) AS source_node_element_id, id(target) AS end_node_element_id"
    )
               for query in graph.queries)
