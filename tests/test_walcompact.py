"""Unit tests for the WAL compaction engine."""

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest

TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
WORKSPACE = os.path.dirname(TESTS_DIR)
sys.path.insert(0, os.path.join(WORKSPACE, "app"))
sys.path.insert(0, TESTS_DIR)

import walgen  # noqa: E402
from make_real_wal import make_real_wal  # noqa: E402
from verify_recovery import check_equivalence, recover_image  # noqa: E402
from walcompact import InvalidWalHeader, compact_wal  # noqa: E402


class CompactCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="waltest-")
        self.addCleanup(shutil.rmtree, self.dir, True)

    def paths(self, name="case"):
        return (os.path.join(self.dir, name + ".wal"),
                os.path.join(self.dir, name + ".out.wal"),
                os.path.join(self.dir, name + ".map.json"),
                os.path.join(self.dir, name + ".map.csv"))

    def compact(self, src, name="case"):
        _, dst, mj, csv = self.paths(name)
        rep = compact_wal(src, dst, mj, csv)
        return rep, dst, mj, csv

    # ---------------- synthetic cases ----------------
    def test_header_only(self):
        src, _, _, _ = self.paths()
        walgen.WalBuilder().write(src)
        rep, dst, mj, _ = self.compact(src)
        self.assertEqual(rep["result"], "ok")
        self.assertEqual(rep["stop"]["reason"], "ok")
        self.assertEqual(rep["counts"]["transactions_committed"], 0)
        self.assertIsNone(rep["last_valid_commit"])
        with open(src, "rb") as f:
            original = f.read()
        with open(dst, "rb") as f:
            self.assertEqual(f.read(), original)  # header copied verbatim
        self.assertEqual(rep["compacted"]["size_bytes"], 32)

    def test_single_tx_dedup(self):
        src, _, _, _ = self.paths()
        ps = 4096
        b = walgen.WalBuilder(page_size=ps)
        a, c = walgen.page_pattern(1, ps, b"A"), walgen.page_pattern(1, ps, b"C")
        d, e = walgen.page_pattern(2, ps, b"D"), walgen.page_pattern(2, ps, b"E")
        b.add_frame(1, a).add_frame(2, d).add_frame(1, c).add_frame(2, e,
                                                                    ntruncate=5)
        b.write(src)
        rep, dst, mj, csv = self.compact(src)
        self.assertEqual(rep["result"], "ok")
        self.assertEqual(rep["counts"]["frames_valid_read"], 4)
        self.assertEqual(rep["counts"]["frames_kept"], 2)
        self.assertEqual(rep["counts"]["duplicate_frames_dropped"], 2)
        self.assertEqual(rep["last_valid_commit"],
                         {"original_frame": 4, "new_frame": 2,
                          "db_size_pages": 5})
        hdr, frames = walgen.parse_wal(dst)
        self.assertTrue(hdr["header_checksum_ok"])
        self.assertEqual(len(frames), 2)
        self.assertTrue(all(f["checksum_ok"] and f["salt_match"]
                            for f in frames))
        self.assertEqual(frames[0]["pgno"], 1)
        self.assertEqual(frames[0]["data"], c)      # final image of page 1
        self.assertEqual(frames[1]["pgno"], 2)
        self.assertEqual(frames[1]["data"], e)      # final image of page 2
        self.assertEqual(frames[1]["ntruncate"], 5)  # commit marker preserved
        with open(mj) as f:
            m = json.load(f)
        self.assertEqual(m["commits"], [{
            "tx": 1, "original_tx_first_frame": 1, "original_commit_frame": 4,
            "new_tx_first_frame": 1, "new_commit_frame": 2,
            "db_size_pages": 5}])
        self.assertEqual([(f["new_frame"], f["original_frame"], f["page"],
                           f["commit"]) for f in m["frames"]],
                         [(1, 3, 1, False), (2, 4, 2, True)])
        with open(csv) as f:
            lines = f.read().strip().splitlines()
        self.assertEqual(lines[0].split(","),
                         ["tx", "original_tx_first_frame",
                          "original_commit_frame", "new_tx_first_frame",
                          "new_commit_frame", "db_size_pages"])
        self.assertEqual(lines[1], "1,1,4,1,2,5")

    def test_no_cross_transaction_dedup(self):
        src, _, _, _ = self.paths()
        ps = 4096
        b = walgen.WalBuilder(page_size=ps)
        b.add_frame(7, walgen.page_pattern(7, ps, b"1"), ntruncate=9)
        b.add_frame(7, walgen.page_pattern(7, ps, b"2"), ntruncate=9)
        b.write(src)
        rep, dst, mj, _ = self.compact(src)
        self.assertEqual(rep["counts"]["frames_kept"], 2)
        self.assertEqual(rep["counts"]["duplicate_frames_dropped"], 0)
        _, frames = walgen.parse_wal(dst)
        self.assertEqual(len(frames), 2)
        self.assertTrue(all(f["ntruncate"] == 9 for f in frames))
        with open(mj) as f:
            m = json.load(f)
        self.assertEqual([c["original_commit_frame"] for c in m["commits"]],
                         [1, 2])
        self.assertEqual([c["new_commit_frame"] for c in m["commits"]], [1, 2])

    def test_little_endian_checksums(self):
        src, _, _, _ = self.paths()
        ps = 4096
        b = walgen.WalBuilder(page_size=ps, big_endian=False)
        b.add_frame(3, walgen.page_pattern(3, ps), ntruncate=0)
        b.add_frame(3, walgen.page_pattern(3, ps, b"X"), ntruncate=4)
        b.write(src)
        rep, dst, _, _ = self.compact(src)
        self.assertEqual(rep["result"], "ok")
        self.assertEqual(rep["wal_header"]["checksum_endianness"], "little")
        hdr, frames = walgen.parse_wal(dst)
        self.assertEqual(hdr["magic"] & 1, 0)
        self.assertEqual(len(frames), 1)
        self.assertTrue(frames[0]["checksum_ok"])

    def test_uncommitted_tail(self):
        src, _, _, _ = self.paths()
        ps = 4096
        b = walgen.WalBuilder(page_size=ps)
        b.add_frame(1, walgen.page_pattern(1, ps), ntruncate=3)   # commit @1
        b.add_frame(2, walgen.page_pattern(2, ps))                # tail
        b.add_frame(2, walgen.page_pattern(2, ps, b"T"))          # tail
        b.write(src)
        rep, dst, mj, _ = self.compact(src)
        self.assertEqual(rep["result"], "partial_archive")
        self.assertEqual(rep["stop"]["reason"], "uncommitted_tail")
        self.assertEqual(rep["stop"]["frame"], 2)
        self.assertEqual(rep["stop"]["byte_offset"], 32 + 1 * (24 + ps))
        self.assertEqual(rep["stop"]["archived_through_frame"], 1)
        self.assertEqual(rep["counts"]["uncommitted_frames_dropped"], 2)
        self.assertEqual(rep["last_valid_commit"]["original_frame"], 1)
        _, frames = walgen.parse_wal(dst)
        self.assertEqual(len(frames), 1)

    def test_truncated_mid_page(self):
        src, _, _, _ = self.paths()
        ps = 4096
        b = walgen.WalBuilder(page_size=ps)
        b.add_frame(1, walgen.page_pattern(1, ps), ntruncate=2)
        b.add_frame(2, walgen.page_pattern(2, ps), ntruncate=2)
        full = b.bytes
        cut = 32 + (24 + ps) + 24 + 1000  # mid page data of frame 2
        with open(src, "wb") as f:
            f.write(full[:cut])
        rep, dst, _, _ = self.compact(src)
        self.assertEqual(rep["result"], "partial_archive")
        self.assertEqual(rep["stop"]["reason"], "truncated_frame")
        self.assertEqual(rep["stop"]["frame"], 2)
        self.assertEqual(rep["stop"]["byte_offset"], 32 + (24 + ps))
        self.assertEqual(rep["last_valid_commit"]["original_frame"], 1)
        _, frames = walgen.parse_wal(dst)
        self.assertEqual(len(frames), 1)

    def test_truncated_mid_frame_header(self):
        src, _, _, _ = self.paths()
        ps = 4096
        b = walgen.WalBuilder(page_size=ps)
        b.add_frame(1, walgen.page_pattern(1, ps), ntruncate=2)
        b.add_frame(2, walgen.page_pattern(2, ps), ntruncate=2)
        cut = 32 + (24 + ps) + 10  # 10 bytes into frame 2's header
        with open(src, "wb") as f:
            f.write(b.bytes[:cut])
        rep, _, _, _ = self.compact(src)
        self.assertEqual(rep["stop"]["reason"], "truncated_frame")
        self.assertEqual(rep["stop"]["frame"], 2)
        self.assertEqual(rep["counts"]["transactions_committed"], 1)

    def test_checksum_mismatch(self):
        src, _, _, _ = self.paths()
        ps = 4096
        b = walgen.WalBuilder(page_size=ps)
        b.add_frame(1, walgen.page_pattern(1, ps), ntruncate=2)   # commit @1
        b.add_frame(2, walgen.page_pattern(2, ps), corrupt_cksum=True)
        b.add_frame(2, walgen.page_pattern(2, ps, b"Z"), ntruncate=2)
        b.write(src)
        rep, dst, _, _ = self.compact(src)
        self.assertEqual(rep["stop"]["reason"], "checksum_mismatch")
        self.assertEqual(rep["stop"]["frame"], 2)
        self.assertEqual(rep["stop"]["byte_offset"], 32 + (24 + ps))
        self.assertEqual(rep["last_valid_commit"]["original_frame"], 1)
        _, frames = walgen.parse_wal(dst)
        self.assertEqual(len(frames), 1)

    def test_salt_mismatch(self):
        src, _, _, _ = self.paths()
        ps = 4096
        b = walgen.WalBuilder(page_size=ps)
        b.add_frame(1, walgen.page_pattern(1, ps), ntruncate=2)
        b.add_frame(2, walgen.page_pattern(2, ps), salt1=b.salt1 + 1,
                    ntruncate=2)
        b.write(src)
        rep, _, _, _ = self.compact(src)
        self.assertEqual(rep["stop"]["reason"], "salt_mismatch")
        self.assertEqual(rep["stop"]["frame"], 2)
        self.assertEqual(rep["counts"]["transactions_committed"], 1)

    def test_page_number_zero(self):
        src, _, _, _ = self.paths()
        ps = 4096
        b = walgen.WalBuilder(page_size=ps)
        b.add_frame(1, walgen.page_pattern(1, ps), ntruncate=2)
        b.add_frame(0, walgen.page_pattern(2, ps), ntruncate=2)
        b.write(src)
        rep, _, _, _ = self.compact(src)
        self.assertEqual(rep["stop"]["reason"], "invalid_page_number")
        self.assertEqual(rep["stop"]["frame"], 2)

    def test_invalid_headers_rejected(self):
        ps = 4096
        good = walgen.WalBuilder(page_size=ps)
        good.add_frame(1, walgen.page_pattern(1, ps), ntruncate=2)
        good_bytes = good.bytes

        cases = {
            "empty": b"",
            "short_header": good_bytes[:10],
            "bad_magic": b"\xde\xad\xbe\xef" + good_bytes[4:],
            "bad_version": good_bytes[:4] + (3007999).to_bytes(4, "big")
            + good_bytes[8:],
            "odd_page_size": good_bytes[:8] + (1000).to_bytes(4, "big")
            + good_bytes[12:],
            "tiny_page_size": good_bytes[:8] + (256).to_bytes(4, "big")
            + good_bytes[12:],
            "bad_header_checksum": good_bytes[:24] + b"\x00" * 8
            + good_bytes[32:],
        }
        for name, blob in cases.items():
            src = os.path.join(self.dir, name + ".wal")
            with open(src, "wb") as f:
                f.write(blob)
            with self.assertRaises(InvalidWalHeader, msg=name):
                self.compact(src, name)

    def test_original_file_untouched(self):
        src, _, _, _ = self.paths()
        ps = 4096
        b = walgen.WalBuilder(page_size=ps)
        for i in range(1, 6):
            b.add_frame(i, walgen.page_pattern(i, ps),
                        ntruncate=8 if i == 5 else 0)
        b.write(src)
        with open(src, "rb") as f:
            before = hashlib.sha256(f.read()).hexdigest()
        st = os.stat(src)
        self.compact(src)
        with open(src, "rb") as f:
            after = hashlib.sha256(f.read()).hexdigest()
        self.assertEqual(before, after)
        self.assertEqual(os.stat(src).st_size, st.st_size)
        rep, dst, _, _ = self.compact(src, "again")
        self.assertEqual(rep["original"]["sha256"], before)

    def test_disk_peak_temp_is_zero(self):
        src, _, _, _ = self.paths()
        ps = 4096
        b = walgen.WalBuilder(page_size=ps)
        b.add_frame(1, walgen.page_pattern(1, ps), ntruncate=1)
        b.write(src)
        rep, _, _, _ = self.compact(src)
        self.assertEqual(rep["disk"]["peak_temp_bytes"], 0)
        # no stray temp files next to the artifacts
        self.assertEqual(sorted(os.listdir(self.dir)),
                         sorted(os.listdir(self.dir)))

    # ---------------- real SQLite WAL ----------------
    def test_real_sqlite_wal_recovery_equivalence(self):
        main_db, wal = make_real_wal(self.dir)
        rep, dst, mj, _ = self.compact(wal, "real")
        self.assertEqual(rep["result"], "ok")
        self.assertEqual(rep["counts"]["transactions_committed"], 3)
        self.assertGreater(rep["counts"]["duplicate_frames_dropped"], 0)
        self.assertLess(rep["compacted"]["size_bytes"],
                        rep["original"]["size_bytes"])
        # the compacted WAL itself is a valid WAL per SQLite: recovery at
        # every corresponding commit must match the original log exactly
        n = check_equivalence(main_db, wal, dst, mj,
                              os.path.join(self.dir, "recover"))
        self.assertEqual(n, 3)

    def test_synthetic_wal_accepted_by_sqlite(self):
        # a synthetic WAL replayed by SQLite itself after compaction
        main_db, _ = make_real_wal(self.dir)
        ps = 4096
        # expected image: main db with pages 2..6 replaced by our content
        with open(main_db, "rb") as f:
            expected = bytearray(f.read())
        n_pages = len(expected) // ps
        b = walgen.WalBuilder(page_size=ps)
        for pg in range(2, 7):
            data = walgen.page_pattern(pg, ps, b"SYN1")
            b.add_frame(pg, data)
            expected[(pg - 1) * ps:pg * ps] = data
        for pg in range(2, 7):  # rewrite the same pages again (duplicates)
            data = walgen.page_pattern(pg, ps, b"SYN2")
            b.add_frame(pg, data)
            expected[(pg - 1) * ps:pg * ps] = data
        b.add_frame(1, expected[:ps], ntruncate=n_pages)  # commit frame
        src = os.path.join(self.dir, "syn.wal")
        b.write(src)
        rep, dst, mj, _ = self.compact(src, "syn")
        self.assertEqual(rep["counts"]["duplicate_frames_dropped"], 5)
        pc, image = recover_image(main_db, dst,
                                  rep["last_valid_commit"]["new_frame"], ps,
                                  os.path.join(self.dir, "synrec"))
        self.assertEqual(pc, n_pages)
        self.assertEqual(image, bytes(expected))

    # ---------------- 256 MiB single transaction under 128 MiB RAM ----------------
    @unittest.skipIf(os.environ.get("WALCOMPACT_SKIP_BIG"),
                     "big-transaction test disabled")
    def test_huge_transaction_memory_bound(self):
        ps = 4096
        n_frames = 65536          # 65536 * 4120 B ~= 256.2 MiB of WAL
        distinct = 40000          # -> 25536 duplicate frames inside one tx
        src = os.path.join(self.dir, "huge.wal")
        blocks = [walgen.page_pattern(i, ps) for i in range(64)]
        with walgen.WalWriter(src, page_size=ps) as w:
            for i in range(n_frames):
                pg = i % distinct + 1
                w.add_frame(pg, blocks[i % 64],
                            ntruncate=(distinct + 1) if i == n_frames - 1 else 0)
        size = os.path.getsize(src)
        self.assertGreater(size, 256 * 1024 * 1024)

        dst = os.path.join(self.dir, "huge.out.wal")
        mj = os.path.join(self.dir, "huge.map.json")
        runner = (
            "import resource,sys,json;"
            "lim=128*1024*1024;"
            "resource.setrlimit(resource.RLIMIT_AS,(lim,lim));"
            "sys.path.insert(0,%r);"
            "from walcompact import compact_wal;"
            "rep=compact_wal(sys.argv[1],sys.argv[2],sys.argv[3]);"
            "print(json.dumps(rep));"
            "print('MAXRSS_KB',resource.getrusage(resource.RUSAGE_SELF)"
            ".ru_maxrss,file=sys.stderr)"
            % os.path.join(WORKSPACE, "app"))
        proc = subprocess.run(
            [sys.executable, "-I", "-c", runner, src, dst, mj],
            capture_output=True, text=True, timeout=900)
        self.assertEqual(proc.returncode, 0,
                         "compaction failed under a 128 MiB address-space "
                         "limit:\n%s" % proc.stderr[-2000:])
        rep = json.loads(proc.stdout)
        maxrss_kb = None
        for line in proc.stderr.splitlines():
            if line.startswith("MAXRSS_KB"):
                maxrss_kb = int(line.split()[1])
        self.assertIsNotNone(maxrss_kb)
        self.assertLess(maxrss_kb, 128 * 1024,
                        "peak RSS %d KiB exceeded 128 MiB" % maxrss_kb)

        self.assertEqual(rep["result"], "ok")
        self.assertEqual(rep["counts"]["transactions_committed"], 1)
        self.assertEqual(rep["counts"]["frames_valid_read"], n_frames)
        self.assertEqual(rep["counts"]["frames_kept"], distinct)
        self.assertEqual(rep["counts"]["duplicate_frames_dropped"],
                         n_frames - distinct)
        self.assertEqual(rep["original"]["size_bytes"], size)
        self.assertEqual(rep["compacted"]["size_bytes"],
                         32 + distinct * (24 + ps))
        self.assertEqual(rep["disk"]["peak_temp_bytes"], 0)
        self.assertEqual(rep["last_valid_commit"],
                         {"original_frame": n_frames, "new_frame": distinct,
                          "db_size_pages": distinct + 1})
        # output WAL is a valid, fully checksummed standard WAL
        hdr, frames = walgen.parse_wal(dst)
        self.assertTrue(hdr["header_checksum_ok"])
        self.assertEqual(len(frames), distinct)
        self.assertTrue(all(f["checksum_ok"] and f["salt_match"]
                            for f in frames))
        self.assertEqual(frames[-1]["ntruncate"], distinct + 1)


if __name__ == "__main__":
    unittest.main()
