#!/usr/bin/env python3
"""HTTP API for the SQLite WAL compactor (Python standard library only).

Endpoints
---------
POST /v1/wal                     upload one WAL (raw body or multipart file
                                 field "file"); returns the compaction report
                                 (201) or 400 when the WAL header is invalid
GET  /v1/wal                     list jobs
GET  /v1/wal/{id}                job report (JSON)
GET  /v1/wal/{id}/wal            download the compacted standard SQLite WAL
GET  /v1/wal/{id}/mapping        download the frame/commit mapping table (JSON)
GET  /v1/wal/{id}/mapping.csv    download the commit-frame mapping table (CSV)
GET  /healthz                    liveness probe

Configuration via environment: DATA_DIR (default ./data), PORT (default
8080), HOST (default 0.0.0.0), MAX_UPLOAD_BYTES (default 0 = unlimited).
"""

from __future__ import annotations

import json
import os
import re
import shutil
import sys
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlsplit

from walcompact import InvalidWalHeader, compact_wal

CHUNK = 1024 * 1024
DEFAULT_DATA_DIR = os.path.join(os.getcwd(), "data")


def _data_dir() -> str:
    return os.environ.get("DATA_DIR", DEFAULT_DATA_DIR)


def _jobs_dir() -> str:
    return os.path.join(_data_dir(), "jobs")


def _max_upload() -> int:
    return int(os.environ.get("MAX_UPLOAD_BYTES", "0"))


class UploadTooLarge(Exception):
    pass


class BadUpload(Exception):
    pass


def _stream_to_file(reader, length, dst_path, limit) -> int:
    """Read exactly *length* bytes (or until EOF when None) into dst_path."""
    written = 0
    with open(dst_path, "wb") as out:
        while True:
            if length is not None:
                remain = length - written
                if remain <= 0:
                    break
                chunk = reader.read(min(CHUNK, remain))
            else:
                chunk = reader.read(CHUNK)
            if not chunk:
                break
            written += len(chunk)
            if limit and written > limit:
                raise UploadTooLarge("upload exceeds %d bytes" % limit)
            out.write(chunk)
        out.flush()
        os.fsync(out.fileno())
    return written


def _stream_multipart_file(reader, length, boundary: bytes, dst_path,
                           limit) -> int:
    """Stream the first part's content out of a multipart/form-data body."""
    delim = b"--" + boundary
    term = b"\r\n" + delim
    keep = len(term) + 8
    buf = bytearray()
    started = False
    written = 0
    remaining = length
    with open(dst_path, "wb") as out:
        while True:
            if remaining is not None:
                if remaining <= 0:
                    break
                chunk = reader.read(min(CHUNK, remaining))
            else:
                chunk = reader.read(CHUNK)
            if not chunk:
                break
            if remaining is not None:
                remaining -= len(chunk)
            buf += chunk
            if not started:
                i = buf.find(delim)
                if i < 0:
                    if len(buf) > len(delim) + 4096:
                        raise BadUpload("multipart boundary not found")
                    continue
                j = buf.find(b"\r\n\r\n", i)
                if j < 0:
                    if len(buf) > 1024 * 1024:
                        raise BadUpload("multipart part headers too large")
                    continue
                del buf[:j + 4]
                started = True
            k = buf.find(term)
            if k >= 0:
                data = bytes(buf[:k])
                written += len(data)
                if limit and written > limit:
                    raise UploadTooLarge("upload exceeds %d bytes" % limit)
                out.write(data)
                out.flush()
                os.fsync(out.fileno())
                return written
            if len(buf) > keep:
                data = bytes(buf[:-keep])
                del buf[:len(buf) - keep]
                written += len(data)
                if limit and written > limit:
                    raise UploadTooLarge("upload exceeds %d bytes" % limit)
                out.write(data)
    raise BadUpload("multipart terminator not found")


class _ChunkedReader:
    """Decode an HTTP/1.1 chunked request body as a readable stream."""

    def __init__(self, rfile):
        self.rfile = rfile
        self.left = 0
        self.eof = False

    def read(self, n=CHUNK):
        if self.eof:
            return b""
        want = n if n and n > 0 else CHUNK
        out = bytearray()
        while len(out) < want:
            if self.left == 0:
                line = self.rfile.readline(65536)
                if not line:
                    self.eof = True
                    break
                try:
                    size = int(line.strip().split(b";")[0], 16)
                except ValueError:
                    raise BadUpload("malformed chunk size")
                if size == 0:
                    while True:  # consume trailers up to the blank line
                        t = self.rfile.readline(65536)
                        if t in (b"\r\n", b"\n", b""):
                            break
                    self.eof = True
                    break
                self.left = size
            data = self.rfile.read(min(self.left, want - len(out)))
            if not data:
                self.eof = True
                break
            self.left -= len(data)
            out += data
            if self.left == 0:
                self.rfile.read(2)  # trailing CRLF after each chunk
        return bytes(out)


class Handler(BaseHTTPRequestHandler):
    server_version = "WalCompactor/1.0"
    protocol_version = "HTTP/1.1"

    def log_message(self, fmt, *args):
        sys.stderr.write("%s - %s\n" % (self.address_string(), fmt % args))

    # ---------------- response helpers ----------------
    def _send_json(self, code, obj):
        body = json.dumps(obj, indent=2).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _send_file(self, path, ctype, download_name=None):
        if not os.path.isfile(path):
            return self._error(404, "not_found", "artifact missing")
        size = os.path.getsize(path)
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(size))
        if download_name:
            self.send_header("Content-Disposition",
                             'attachment; filename="%s"' % download_name)
        self.end_headers()
        with open(path, "rb") as f:
            shutil.copyfileobj(f, self.wfile, CHUNK)

    def _error(self, code, err, detail):
        self._send_json(code, {"error": err, "detail": detail})

    # ---------------- POST /v1/wal ----------------
    def do_POST(self):
        # The connection is closed after each POST: error paths may leave
        # unread body bytes, and multipart parsing stops at the terminator.
        self.close_connection = True
        path = urlsplit(self.path).path
        if path not in ("/v1/wal", "/v1/jobs"):
            return self._error(404, "not_found", "unknown endpoint")

        ctype = self.headers.get("Content-Type", "")
        clen = self.headers.get("Content-Length")
        length = None
        reader = self.rfile
        if self.headers.get("Transfer-Encoding", "").lower() == "chunked":
            reader = _ChunkedReader(self.rfile)
        elif clen is not None:
            try:
                length = int(clen)
            except ValueError:
                return self._error(400, "bad_request", "invalid Content-Length")
        else:
            return self._error(411, "length_required",
                               "Content-Length or chunked Transfer-Encoding required")

        job_id = uuid.uuid4().hex
        job_dir = os.path.join(_jobs_dir(), job_id)
        os.makedirs(job_dir)
        orig = os.path.join(job_dir, "original.wal")
        try:
            if ctype.startswith("multipart/form-data"):
                m = re.search(r'boundary=(?:"([^"]+)"|([^;]+))', ctype)
                if not m:
                    raise BadUpload("missing multipart boundary")
                boundary = (m.group(1) or m.group(2)).strip().encode()
                _stream_multipart_file(reader, length, boundary, orig,
                                       _max_upload())
            else:
                _stream_to_file(reader, length, orig, _max_upload())
        except UploadTooLarge as e:
            shutil.rmtree(job_dir, ignore_errors=True)
            return self._error(413, "upload_too_large", str(e))
        except (BadUpload, ValueError) as e:
            shutil.rmtree(job_dir, ignore_errors=True)
            return self._error(400, "bad_upload", str(e))

        os.chmod(orig, 0o444)  # the original is immutable from here on

        try:
            report = compact_wal(orig,
                                 os.path.join(job_dir, "compacted.wal"),
                                 os.path.join(job_dir, "mapping.json"),
                                 os.path.join(job_dir, "mapping.csv"))
        except InvalidWalHeader as e:
            shutil.rmtree(job_dir, ignore_errors=True)  # rejected, not archived
            return self._error(400, "invalid_wal_header", str(e))

        report["job_id"] = job_id
        report["created_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        report["downloads"] = {
            "wal": "/v1/wal/%s/wal" % job_id,
            "mapping_json": "/v1/wal/%s/mapping" % job_id,
            "mapping_csv": "/v1/wal/%s/mapping.csv" % job_id,
            "report": "/v1/wal/%s" % job_id,
        }
        with open(os.path.join(job_dir, "report.json"), "w",
                  encoding="utf-8") as rf:
            json.dump(report, rf, indent=2)
        self._send_json(201, report)

    # ---------------- GET ----------------
    def do_GET(self):
        path = urlsplit(self.path).path
        if path in ("/healthz", "/health"):
            return self._send_json(200, {"status": "ok"})
        if path == "/":
            return self._send_json(200, {
                "service": "wal-compactor",
                "endpoints": {
                    "POST /v1/wal": "upload one WAL (raw body or multipart "
                                    "file field), returns the report",
                    "GET /v1/wal": "list jobs",
                    "GET /v1/wal/{id}": "job report",
                    "GET /v1/wal/{id}/wal": "compacted standard SQLite WAL",
                    "GET /v1/wal/{id}/mapping": "frame/commit mapping (JSON)",
                    "GET /v1/wal/{id}/mapping.csv": "commit mapping (CSV)",
                },
            })
        if path in ("/v1/wal", "/v1/jobs"):
            return self._list_jobs()
        m = re.fullmatch(
            r"/v1/(?:wal|jobs)/([0-9a-f]{32})(?:/(wal|mapping|mapping\.csv|report))?",
            path)
        if not m:
            return self._error(404, "not_found", "unknown endpoint")
        job_id, what = m.group(1), m.group(2) or "report"
        job_dir = os.path.join(_jobs_dir(), job_id)
        if not os.path.isdir(job_dir):
            return self._error(404, "not_found", "no such job")
        if what == "report":
            return self._send_file(os.path.join(job_dir, "report.json"),
                                   "application/json")
        if what == "wal":
            return self._send_file(os.path.join(job_dir, "compacted.wal"),
                                   "application/octet-stream",
                                   "compacted-%s.wal" % job_id)
        if what == "mapping":
            return self._send_file(os.path.join(job_dir, "mapping.json"),
                                   "application/json",
                                   "mapping-%s.json" % job_id)
        if what == "mapping.csv":
            return self._send_file(os.path.join(job_dir, "mapping.csv"),
                                   "text/csv", "mapping-%s.csv" % job_id)

    def _list_jobs(self):
        jobs = []
        root = _jobs_dir()
        if os.path.isdir(root):
            for name in sorted(os.listdir(root)):
                rp = os.path.join(root, name, "report.json")
                if not os.path.isfile(rp):
                    continue
                try:
                    with open(rp, "r", encoding="utf-8") as f:
                        r = json.load(f)
                    jobs.append({
                        "job_id": r.get("job_id", name),
                        "created_at": r.get("created_at"),
                        "result": r.get("result"),
                        "stop_reason": r.get("stop", {}).get("reason"),
                        "original_size_bytes": r.get("original", {}).get("size_bytes"),
                        "compacted_size_bytes": r.get("compacted", {}).get("size_bytes"),
                    })
                except (OSError, ValueError):
                    continue
        self._send_json(200, {"jobs": jobs})


def main():
    host = os.environ.get("HOST", "0.0.0.0")
    port = int(os.environ.get("PORT", "8080"))
    os.makedirs(_jobs_dir(), exist_ok=True)
    srv = ThreadingHTTPServer((host, port), Handler)
    srv.daemon_threads = True
    sys.stderr.write("wal-compactor listening on %s:%d (data dir %s)\n"
                     % (host, port, _data_dir()))
    sys.stderr.flush()
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
