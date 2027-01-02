"""Exercise a running Compose stack using an isolated test owner."""
import json
import os
import struct
import time
import urllib.request
import urllib.error
import uuid
import zlib

base = "http://127.0.0.1:" + os.getenv("PORT", "18080")



def request(user,path, method="GET", data=None, expected=200, trace=None):
    headers = {"X-User-ID": user, "Content-Type": "multipart/form-data; boundary=avatar"}
    if trace:
        headers["traceparent"] = f"00-{trace}-1234567890abcdef-01"
    req = urllib.request.Request(base + path, data=data, method=method, headers=headers)
    try:
        response = urllib.request.urlopen(req, timeout=5)
    except urllib.error.HTTPError as error:
        response = error
    with response:
        if trace:
            assert response.headers["X-Trace-ID"] == trace
        body = response.read()
        assert response.status == expected, (path, response.status, body[:200])
        return body


def chunk(kind, data):
    return struct.pack(">I", len(data)) + kind + data + struct.pack(">I", zlib.crc32(kind + data))


def run():
    owner = str(uuid.uuid4())
    trace_id = uuid.uuid4().hex
    bad_trace_id = uuid.uuid4().hex

    def call(*args, user=owner, **kwargs):
        return request(user, *args, **kwargs)

    for _ in range(60):
        try:
            if all(json.loads(call("/health")).values()):
                break
        except (OSError, AssertionError):
            pass
        time.sleep(2)
    else:
        raise RuntimeError("services unavailable")

    png = (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", struct.pack(">IIBBBBB", 1, 1, 8, 2, 0, 0, 0))
           + chunk(b"IDAT", zlib.compress(bytes([0, 255, 0, 0]))) + chunk(b"IEND", b""))
    data = b'--avatar\r\nContent-Disposition: form-data; name="file"; filename="red.png"\r\n\r\n' + png + b"\r\n--avatar--\r\n"
    url = json.loads(call("/api/v1/avatars", "POST", data, 201, trace=trace_id))["url"]
    user_path = "/api/v1/users/" + owner + "/avatar"
    assert call(user_path) == png == call(url)
    assert json.loads(call(user_path + "s"))[0]["url"] == url
    for _ in range(35):
        meta = json.loads(call(url + "/metadata"))
        if meta["status"] == "completed":
            break
        time.sleep(1)
    else:
        raise RuntimeError(meta)
    assert len(meta["thumbnails"]) == 2
    for item in meta["thumbnails"]:
        assert call(item["url"]).startswith(b"\xff\xd8")
    call(url, "DELETE", expected=403, user="other")
    call(url, "DELETE", expected=204)
    call(url, expected=404)
    assert call(user_path).startswith(b"<svg")
    print("GophProfile integration OK", meta["id"])

    # A valid PNG header passes DecodeConfig. Damage the IDAT stream so only
    # the worker sees the failure, then verify the worker rejects it without a retry cycle.
    pos = data.index(b"IDAT") + 4
    broken = data[:pos] + bytes([data[pos] ^ 1]) + data[pos + 1:]
    bad_url = json.loads(call("/api/v1/avatars", "POST", broken, 201, trace=bad_trace_id))["url"]
    for _ in range(20):
        bad = json.loads(call(bad_url + "/metadata"))
        if bad["status"] == "failed":
            break
        time.sleep(1)
    else:
        raise RuntimeError(bad)
    assert bad["thumbnails"] == []
    call(bad_url, "DELETE", expected=204)
    print("GophProfile invalid image rejected", bad["id"])

    return trace_id, bad_trace_id


if __name__ == "__main__":
    run()
