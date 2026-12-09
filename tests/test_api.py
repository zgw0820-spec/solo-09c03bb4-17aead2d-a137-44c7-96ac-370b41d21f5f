"""End-to-end tests for the HTTP API (in-process server, urllib client)."""

import json
import os
import shutil
import sys
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
WORKSPACE = os.path.dirname(TESTS_DIR)
sys.path.insert(0, os.path.join(WORKSPACE, "app"))
sys.path.insert(0, TESTS_DIR)

_DATA_DIR = tempfile.mkdtemp(prefix="walapi-")
os.environ["DATA_DIR"] = _DATA_DIR

import server  # noqa: E402
import walgen  # noqa: E402
from make_real_wal import make_real_wal  # noqa: E402
from walcompact import compact_wal  # noqa: E402


def _post(url, body, headers=None):
    req = urllib.request.Request(url, data=body, method="POST",
                                 headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return resp.status, json.loads(resp.read())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


def _get(url, raw=False):
    try:
        with urllib.request.urlopen(url, timeout=60) as resp:
            data = resp.read()
            return resp.status, (data if raw else json.loads(data))
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read())


class ApiCase(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.httpd = server.ThreadingHTTPServer(("127.0.0.1", 0),
                                               server.Handler)
        cls.httpd.daemon_threads = True
        cls.port = cls.httpd.server_address[1]
        cls.thread = threading.Thread(target=cls.httpd.serve_forever,
                                      daemon=True)
        cls.thread.start()
        cls.base = "http://127.0.0.1:%d" % cls.port

    @classmethod
    def tearDownClass(cls):
        cls.httpd.shutdown()
        cls.httpd.server_close()

    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="walapi-case-")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def _real_wal(self):
        main_db, wal = make_real_wal(self.dir)
        with open(wal, "rb") as f:
            return main_db, wal, f.read()

    # ---------------- happy path ----------------
    def test_full_flow_raw_upload(self):
        main_db, wal_path, wal_bytes = self._real_wal()
        status, rep = _post(self.base + "/v1/wal", wal_bytes,
                            {"Content-Type": "application/octet-stream"})
        self.assertEqual(status, 201, rep)
        self.assertEqual(rep["result"], "ok")
        self.assertEqual(rep["counts"]["transactions_committed"], 3)
        self.assertGreater(rep["counts"]["duplicate_frames_dropped"], 0)
        self.assertEqual(rep["original"]["size_bytes"], len(wal_bytes))
        self.assertLess(rep["compacted"]["size_bytes"], len(wal_bytes))
        self.assertEqual(rep["disk"]["peak_temp_bytes"], 0)
        job = rep["job_id"]

        # downloads
        status, new_wal = _get(self.base + rep["downloads"]["wal"], raw=True)
        self.assertEqual(status, 200)
        self.assertEqual(len(new_wal), rep["compacted"]["size_bytes"])
        tmp = os.path.join(self.dir, "dl.wal")
        with open(tmp, "wb") as f:
            f.write(new_wal)
        hdr, frames = walgen.parse_wal(tmp)
        self.assertTrue(hdr["header_checksum_ok"])
        self.assertTrue(all(f["checksum_ok"] for f in frames))

        status, mapping = _get(self.base + rep["downloads"]["mapping_json"])
        self.assertEqual(status, 200)
        self.assertEqual(len(mapping["commits"]), 3)
        self.assertEqual(mapping["summary"]["transactions_committed"], 3)

        status, csv = _get(self.base + rep["downloads"]["mapping_csv"],
                           raw=True)
        self.assertEqual(status, 200)
        self.assertTrue(csv.startswith(b"tx,original_tx_first_frame"))
        self.assertEqual(len(csv.strip().splitlines()), 4)

        status, rep2 = _get(self.base + rep["downloads"]["report"])
        self.assertEqual(status, 200)
        self.assertEqual(rep2["job_id"], job)

        status, listing = _get(self.base + "/v1/wal")
        self.assertEqual(status, 200)
        self.assertIn(job, [j["job_id"] for j in listing["jobs"]])

        # recovery equivalence at every commit, using the downloaded artifacts
        from verify_recovery import check_equivalence
        mj = os.path.join(self.dir, "dl.map.json")
        with open(mj, "w") as f:
            json.dump(mapping, f)
        n = check_equivalence(main_db, wal_path, tmp, mj,
                              os.path.join(self.dir, "recover"))
        self.assertEqual(n, 3)

        # the stored original is untouched and read-only
        orig = os.path.join(_DATA_DIR, "jobs", job, "original.wal")
        with open(orig, "rb") as f:
            self.assertEqual(f.read(), wal_bytes)
        self.assertEqual(os.stat(orig).st_mode & 0o222, 0)

    def test_multipart_upload(self):
        _, _, wal_bytes = self._real_wal()
        boundary = "----waltestboundary9f3c"
        body = (b"--" + boundary.encode() + b"\r\n"
                b'Content-Disposition: form-data; name="file"; '
                b'filename="device.wal"\r\n'
                b"Content-Type: application/octet-stream\r\n\r\n"
                + wal_bytes + b"\r\n--" + boundary.encode() + b"--\r\n")
        status, rep = _post(
            self.base + "/v1/wal", body,
            {"Content-Type": "multipart/form-data; boundary=" + boundary})
        self.assertEqual(status, 201, rep)
        self.assertEqual(rep["result"], "ok")
        self.assertEqual(rep["original"]["size_bytes"], len(wal_bytes))

    def test_partial_archive_truncated(self):
        ps = 4096
        b = walgen.WalBuilder(page_size=ps)
        b.add_frame(1, walgen.page_pattern(1, ps), ntruncate=2)
        b.add_frame(2, walgen.page_pattern(2, ps), ntruncate=2)
        blob = b.bytes[:32 + (24 + ps) + 500]
        status, rep = _post(self.base + "/v1/wal", blob,
                            {"Content-Type": "application/octet-stream"})
        self.assertEqual(status, 201, rep)
        self.assertEqual(rep["result"], "partial_archive")
        self.assertEqual(rep["stop"]["reason"], "truncated_frame")
        self.assertEqual(rep["stop"]["frame"], 2)
        self.assertEqual(rep["last_valid_commit"]["original_frame"], 1)
        self.assertEqual(rep["compacted"]["size_bytes"], 32 + (24 + ps))

    def test_uncommitted_tail_via_api(self):
        ps = 4096
        b = walgen.WalBuilder(page_size=ps)
        b.add_frame(1, walgen.page_pattern(1, ps), ntruncate=2)
        b.add_frame(2, walgen.page_pattern(2, ps))
        status, rep = _post(self.base + "/v1/wal", b.bytes,
                            {"Content-Type": "application/octet-stream"})
        self.assertEqual(status, 201, rep)
        self.assertEqual(rep["stop"]["reason"], "uncommitted_tail")
        self.assertEqual(rep["counts"]["uncommitted_frames_dropped"], 1)

    # ---------------- rejection ----------------
    def test_invalid_header_rejected(self):
        status, rep = _post(self.base + "/v1/wal", b"not a wal file at all",
                            {"Content-Type": "application/octet-stream"})
        self.assertEqual(status, 400)
        self.assertEqual(rep["error"], "invalid_wal_header")
        # nothing archived
        status, listing = _get(self.base + "/v1/wal")
        self.assertEqual(status, 200)

    def test_empty_body_rejected(self):
        status, rep = _post(self.base + "/v1/wal", b"",
                            {"Content-Type": "application/octet-stream"})
        self.assertEqual(status, 400)
        self.assertEqual(rep["error"], "invalid_wal_header")

    def test_bad_checksum_header_rejected(self):
        ps = 4096
        b = walgen.WalBuilder(page_size=ps)
        b.add_frame(1, walgen.page_pattern(1, ps), ntruncate=1)
        blob = bytearray(b.bytes)
        blob[26] ^= 0xFF  # corrupt header checksum
        status, rep = _post(self.base + "/v1/wal", bytes(blob),
                            {"Content-Type": "application/octet-stream"})
        self.assertEqual(status, 400)
        self.assertEqual(rep["error"], "invalid_wal_header")

    # ---------------- misc ----------------
    def test_health_and_index(self):
        status, body = _get(self.base + "/healthz")
        self.assertEqual((status, body["status"]), (200, "ok"))
        status, body = _get(self.base + "/")
        self.assertEqual(status, 200)
        self.assertIn("endpoints", body)

    def test_404s(self):
        status, _ = _get(self.base + "/v1/wal/" + "0" * 32)
        self.assertEqual(status, 404)
        status, _ = _get(self.base + "/nope")
        self.assertEqual(status, 404)


if __name__ == "__main__":
    unittest.main()
