"""Regression tests for the million-commit / 512-byte-page scale scenario.

The baseline engine kept four global ``array("I")`` indexes whose size grew
with the *total* number of committed transactions (~16 bytes per commit), so
a round of 7.6M single-page commits needed ~122 MiB just for indexes and was
killed by the 128 MiB container limit.  The fixed engine streams the commit
table and bounds memory by the largest single transaction instead.

This module exercises the same failure mode at a smaller but still
linear-growth scale (hundreds of thousands of commits) inside a subprocess
with a hard 128 MiB address-space limit, mirroring
``test_walcompact.test_huge_transaction_memory_bound``.

Note on the RSS metric: under ``unittest discover`` the launcher process may
already have a large high-water mark (other tests parse big artifacts in the
parent), and Linux carries ``ru_maxrss`` across fork/exec, so the child's
``getrusage(RUSAGE_SELF).ru_maxrss`` can report the *parent's* peak.  The
compactor's own resident peak is therefore read from ``/proc/self/status``
``VmHWM`` (per address space, reset on exec).  All artifact validation here
is streaming so the unittest parent itself stays small and cannot perturb the
other memory-bound test in the suite.
"""

import json
import os
import shutil
import struct
import subprocess
import sys
import tempfile
import unittest

TESTS_DIR = os.path.dirname(os.path.abspath(__file__))
WORKSPACE = os.path.dirname(TESTS_DIR)
sys.path.insert(0, os.path.join(WORKSPACE, "app"))
sys.path.insert(0, TESTS_DIR)

from walcompact import FRAME_HDRSIZE, wal_checksum  # noqa: E402
import walgen  # noqa: E402

PS = 512
N_COMMITS = 200_000  # one frame per transaction (single-page updates)
FRAME_SIZE = FRAME_HDRSIZE + PS


def stream_validate_wal(path, page_size=PS):
    """O(1)-memory independent WAL chain check.

    Returns (frame_count, last_commit_ntrunc).  Walks frames sequentially
    without retaining page images or frame dicts.
    """
    n = 0
    last_ntrunc = 0
    with open(path, "rb", buffering=1 << 20) as f:
        hdr = f.read(32)
        magic, version, hps, ckpt, salt1, salt2, hc1, hc2 = struct.unpack(
            ">8I", hdr)
        assert hps == page_size
        big = bool(magic & 1)
        c0, c1 = wal_checksum(hdr[:24], 0, 0, big)
        assert (c0, c1) == (hc1, hc2), "header checksum mismatch"
        s0, s1 = hc1, hc2
        while True:
            fh = f.read(FRAME_HDRSIZE)
            if not fh:
                break
            assert len(fh) == FRAME_HDRSIZE, "truncated frame header"
            data = f.read(page_size)
            assert len(data) == page_size, "truncated frame page"
            pgno, ntrunc, fs1, fs2, fc1, fc2 = struct.unpack(">6I", fh)
            assert (fs1, fs2) == (salt1, salt2), "salt mismatch at frame %d" % (n + 1)
            s0, s1 = wal_checksum(fh[:8], s0, s1, big)
            s0, s1 = wal_checksum(data, s0, s1, big)
            assert (s0, s1) == (fc1, fc2), "checksum mismatch at frame %d" % (n + 1)
            n += 1
            if ntrunc:
                last_ntrunc = ntrunc
    return n, last_ntrunc


def _count_lines_containing(path, needle):
    count = 0
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            if needle in line:
                count += 1
    return count


class ManySinglePageCommitsMemoryCase(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.mkdtemp(prefix="walscale-")
        self.addCleanup(shutil.rmtree, self.dir, True)
        self.src = os.path.join(self.dir, "many.wal")
        self.dst = os.path.join(self.dir, "many.out.wal")
        self.mj = os.path.join(self.dir, "many.map.json")
        self.csv = os.path.join(self.dir, "many.map.csv")

        # Fast, bounded-content generator: a handful of repeating page images
        # with a per-commit tag, streamed to disk frame by frame.  The parent
        # process never retains the WAL contents.
        blocks = [walgen.page_pattern(i, PS) for i in range(16)]
        with walgen.WalWriter(self.src, page_size=PS, big_endian=True) as w:
            for i in range(1, N_COMMITS + 1):
                pgno = 2 + (i % 255)  # pages 2..256; never page 1
                data = (i & 0xFFFF).to_bytes(2, "big") + blocks[i % 16][2:]
                w.add_frame(pgno, data, ntruncate=256)

    def test_many_commits_memory_independent_of_commit_count(self):
        src_size = os.path.getsize(self.src)
        self.assertEqual(src_size, 32 + N_COMMITS * FRAME_SIZE)

        # The compaction runs in a fresh subprocess under a hard 128 MiB
        # address-space limit; its own resident peak is reported via VmHWM.
        runner = (
            "import json,resource,sys;"
            "resource.setrlimit(resource.RLIMIT_AS,(128*1024*1024,"
            "128*1024*1024));"
            "sys.path.insert(0,%r);"
            "from walcompact import compact_wal;"
            "rep=compact_wal(sys.argv[1],sys.argv[2],sys.argv[3],sys.argv[4]);"
            "print(json.dumps(rep));"
            "hwm=int([l for l in open('/proc/self/status') "
            "if l.startswith('VmHWM:')][0].split()[1]);"
            "print('PEAK_HWM_KB',hwm,file=sys.stderr)"
            % os.path.join(WORKSPACE, "app"))
        proc = subprocess.run(
            [sys.executable, "-I", "-c", runner,
             self.src, self.dst, self.mj, self.csv],
            capture_output=True, text=True, timeout=900)
        self.assertEqual(proc.returncode, 0,
                         "compaction failed under a 128 MiB address-space "
                         "limit with many commits:\n%s" % proc.stderr[-2000:])
        rep = json.loads(proc.stdout)

        peak_hwm_kb = None
        for line in proc.stderr.splitlines():
            if line.startswith("PEAK_HWM_KB"):
                peak_hwm_kb = int(line.split()[1])
        self.assertIsNotNone(peak_hwm_kb)
        self.assertLess(peak_hwm_kb, 128 * 1024,
                        "compactor peak VmHWM %d KiB exceeded 128 MiB"
                        % peak_hwm_kb)

        self.assertEqual(rep["result"], "ok")
        c = rep["counts"]
        self.assertEqual(c["transactions_committed"], N_COMMITS)
        self.assertEqual(c["frames_valid_read"], N_COMMITS)
        self.assertEqual(c["frames_kept"], N_COMMITS)
        self.assertEqual(c["duplicate_frames_dropped"], 0)
        self.assertEqual(c["uncommitted_frames_dropped"], 0)
        self.assertEqual(rep["stop"]["reason"], "ok")
        self.assertEqual(rep["last_valid_commit"],
                         {"original_frame": N_COMMITS,
                          "new_frame": N_COMMITS, "db_size_pages": 256})
        self.assertEqual(rep["compacted"]["size_bytes"],
                         32 + N_COMMITS * FRAME_SIZE)
        self.assertEqual(rep["disk"]["peak_temp_bytes"], 0)

        # CSV: one header + one row per commit (streamed count).
        with open(self.csv, "rb") as f:
            csv_lines = sum(1 for _ in f)
        self.assertEqual(csv_lines, N_COMMITS + 1)

        # Compacted WAL is a valid, fully checksummed standard WAL with the
        # expected frame count and commit marker (streaming, O(1) memory).
        n_frames, last_ntrunc = stream_validate_wal(self.dst)
        self.assertEqual(n_frames, N_COMMITS)
        self.assertEqual(last_ntrunc, 256)

        # Mapping table: every commit/frame row present; the final frame row
        # is the last commit (text streaming checks, no multi-hundred-MiB
        # json.load in the shared unittest parent).
        self.assertEqual(
            _count_lines_containing(self.mj, '"original_commit_frame"'),
            N_COMMITS)
        self.assertEqual(
            _count_lines_containing(self.mj, '"new_frame":'),
            N_COMMITS)
        with open(self.mj, "rb") as f:
            size = f.seek(0, os.SEEK_END)
            f.seek(max(0, size - 800))
            tail = f.read().decode("utf-8", "replace")
        self.assertIn('"new_frame": %d' % N_COMMITS, tail)
        self.assertIn('"commit": true', tail)


if __name__ == "__main__":
    unittest.main()
