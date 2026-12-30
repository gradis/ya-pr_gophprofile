"""Run the API test and verify metrics, correlated logs and spans."""
import base64
import json
import os
import time
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from check import trace_id, bad_trace_id


def query(port, path, **params):
    req = Request(f"http://127.0.0.1:{port}{path}?" + urlencode(params))
    if port == 13000:
        credentials = "admin:" + os.getenv("GF_PASSWORD", "devgrafana")
        req.add_header("Authorization", "Basic " + base64.b64encode(credentials.encode()).decode())
    with urlopen(req, timeout=5) as response:
        return json.load(response)


def verify():
    data = query(16686, "/api/traces/" + trace_id)["data"][0]
    spans = {s["operationName"]: s for s in data["spans"]}
    for name in ("POST /api/v1/avatars", "avatars publish", "avatars consume",
                 "avatars transform", "postgresql query", "s3.put", "s3.get"):
        assert spans[name]["traceID"] == trace_id, name
    # Check actual parent links, not just matching trace IDs.
    for child, parent in (("avatars publish", "POST /api/v1/avatars"),
                          ("avatars consume", "avatars publish"),
                          ("avatars transform", "avatars consume"),
                          ("s3.get", "avatars transform")):
        assert any(ref["spanID"] == spans[parent]["spanID"]
                   for ref in spans[child]["references"]), (child, parent)
    errors = query(13100, "/loki/api/v1/query_range",
                   query='{service="avatar-worker"} | json | level="ERROR" | trace_id="' + bad_trace_id + '"')
    assert errors["data"]["result"], "missing correlated worker error"
    logs = query(13100, "/loki/api/v1/query_range",
                 query='{service=~"avatar-.+"} |= "' + trace_id + '"')["data"]["result"]
    assert {row["stream"]["service"] for row in logs} == {"avatar-api", "avatar-worker"}, logs
    metrics = query(19090, "/api/v1/query", query='avatars_uploads_total{status="success"}')
    assert float(metrics["data"]["result"][0]["value"][1]) >= 1
    for metric in ("avatars_upload_duration_seconds_count", "avatars_storage_bytes",
                   "avatars_db_connections", "avatars_queue_depth"):
        assert query(19090, "/api/v1/query", query=metric)["data"]["result"], metric
    groups = query(19090, "/api/v1/rules")["data"]["groups"]
    assert {"HighResponseTime", "HighErrorRate", "APIUnavailable"} <= {
        rule["name"] for group in groups for rule in group["rules"]}
    assert query(19093, "/api/v2/status")["versionInfo"]["version"]
    assert len(query(13000, "/api/dashboards/uid/gophprofile")["dashboard"]["panels"]) >= 12
    print("Observability OK", trace_id, sorted(spans))


for attempt in range(30):
    try:
        verify()
        break
    except (OSError, KeyError, IndexError, AssertionError, TypeError) as error:
        if attempt == 29:
            raise
        if attempt % 5 == 0:
            print("Waiting for telemetry", repr(error)[:350])
        time.sleep(2)
