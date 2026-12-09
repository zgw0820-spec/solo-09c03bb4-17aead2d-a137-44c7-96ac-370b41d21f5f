#!/usr/bin/env python3
"""Streaming compactor for SQLite write-ahead logs (WAL).

For every *committed* transaction in one WAL file, only the final frame
written for each database page is kept.  The surviving frames are rewritten
into a standard, fully valid SQLite WAL (same 32-byte header, salts and
checkpoint sequence; the cumulative checksum chain is recomputed) together
with an original<->new commit-frame mapping table.

Properties
----------
* The input file is never modified.
* Two sequential passes over the input with O(1) file buffers: memory use is
  proportional to the number of *distinct pages in the largest transaction*
  (a few MiB for a 256 MiB transaction), not to the WAL size.  No spill or
  temporary files are created, so the peak extra disk usage during
  generation is 0 bytes.
* A WAL whose header is missing/invalid is rejected (InvalidWalHeader).
  Truncation, frame checksum/salt failures or an uncommitted tail stop the
  archive: only the contiguous prefix of complete committed transactions is
  kept, and the report records the stop position, reason and last valid
  commit.

Frame numbering is 1-based: frame N starts at byte offset
32 + (N-1) * (24 + page_size).
"""

from __future__ import annotations

import hashlib
import json
import os
import struct
import sys
import time
from array import array

WAL_MAGIC = 0x377F0682
WAL_MAX_VERSION = 3007000
WAL_HDRSIZE = 32
FRAME_HDRSIZE = 24
MIN_PAGE_SIZE = 512
MAX_PAGE_SIZE = 65536
IO_BUF = 1024 * 1024

# Stop reasons
REASON_OK = "ok"                              # clean EOF, everything committed
REASON_UNCOMMITTED_TAIL = "uncommitted_tail"  # clean EOF inside an open transaction
REASON_TRUNCATED_FRAME = "truncated_frame"    # EOF inside a frame header or page
REASON_SALT_MISMATCH = "salt_mismatch"        # frame salts != header salts
REASON_CHECKSUM_MISMATCH = "checksum_mismatch"  # cumulative checksum failed
REASON_BAD_PAGE_NUMBER = "invalid_page_number"  # page number 0

_FMT_CACHE: dict = {}


def _words_fmt(n_bytes: int, big_endian: bool) -> str:
    key = (n_bytes, big_endian)
    fmt = _FMT_CACHE.get(key)
    if fmt is None:
        fmt = (">" if big_endian else "<") + str(n_bytes // 4) + "I"
        _FMT_CACHE[key] = fmt
    return fmt


def wal_checksum(data: bytes, s0: int, s1: int, big_endian: bool):
    """SQLite WAL checksum over *data* (length must be a multiple of 8).

    Returns the new (s0, s1).  Words are interpreted big-endian when the WAL
    magic is 0x377f0683, little-endian when it is 0x377f0682.
    """
    words = struct.unpack(_words_fmt(len(data), big_endian), data)
    for i in range(0, len(words), 2):
        s0 = (s0 + words[i] + s1) & 0xFFFFFFFF
        s1 = (s1 + words[i + 1] + s0) & 0xFFFFFFFF
    return s0, s1


class InvalidWalHeader(Exception):
    """The 32-byte WAL header is missing, malformed or fails its checksum."""


class WalHeader:
    __slots__ = ("raw", "magic", "version", "page_size", "checkpoint_seq",
                 "salt1", "salt2", "cksum1", "cksum2", "big_endian")

    def __init__(self, raw: bytes):
        if len(raw) < WAL_HDRSIZE:
            raise InvalidWalHeader(
                "WAL header truncated: got %d of %d bytes" % (len(raw), WAL_HDRSIZE))
        (self.magic, self.version, self.page_size, self.checkpoint_seq,
         self.salt1, self.salt2, self.cksum1,
         self.cksum2) = struct.unpack(">8I", raw)
        if self.magic & 0xFFFFFFFE != WAL_MAGIC:
            raise InvalidWalHeader("bad magic number 0x%08x" % self.magic)
        if self.version != WAL_MAX_VERSION:
            raise InvalidWalHeader(
                "unsupported WAL format version %d" % self.version)
        ps = self.page_size
        if ps & (ps - 1) or ps < MIN_PAGE_SIZE or ps > MAX_PAGE_SIZE:
            raise InvalidWalHeader("invalid page size %d" % ps)
        self.big_endian = bool(self.magic & 1)
        c0, c1 = wal_checksum(raw[:24], 0, 0, self.big_endian)
        if (c0, c1) != (self.cksum1, self.cksum2):
            raise InvalidWalHeader("WAL header checksum mismatch")
        self.raw = raw

    def info(self) -> dict:
        return {
            "magic": "0x%08x" % self.magic,
            "format_version": self.version,
            "page_size": self.page_size,
            "checkpoint_seq": self.checkpoint_seq,
            "salt1": self.salt1,
            "salt2": self.salt2,
            "checksum_endianness": "big" if self.big_endian else "little",
        }


def _u32_array() -> array:
    a = array("I")
    if a.itemsize < 4:  # pragma: no cover - exotic platforms only
        a = array("L")
    return a


def compact_wal(src_path: str, dst_wal_path: str, mapping_json_path: str,
                mapping_csv_path: str | None = None) -> dict:
    """Compact *src_path* into *dst_wal_path* + mapping table(s).

    Returns the report dict.  Raises InvalidWalHeader if the WAL header is
    invalid.  Never modifies *src_path*.
    """
    if os.path.abspath(src_path) == os.path.abspath(dst_wal_path):
        raise ValueError("destination must differ from source (original is immutable)")

    t0 = time.monotonic()
    src_size = os.path.getsize(src_path)
    src_hash = hashlib.sha256()

    # ---------------- pass 1: validate frames and build the keep-plan ----------------
    with open(src_path, "rb", buffering=IO_BUF) as f:
        raw = f.read(WAL_HDRSIZE)
        src_hash.update(raw)
        hdr = WalHeader(raw)  # raises InvalidWalHeader

        ps = hdr.page_size
        frame_size = FRAME_HDRSIZE + ps
        big = hdr.big_endian
        # The cumulative checksum chain starts from the header checksum.
        s0, s1 = hdr.cksum1, hdr.cksum2

        plan = _u32_array()       # original frame numbers to keep, ascending
        com_orig = _u32_array()   # original commit frame number per transaction
        com_new = _u32_array()    # new commit frame number per transaction
        com_pages = _u32_array()  # db size in pages at each commit
        tx_last = {}              # page no -> latest original frame no in open tx
        tx_len = 0                # frames in the open transaction
        frames_valid = 0          # valid frames seen so far (== last frame no)
        committed_frames = 0      # valid frames that belong to committed txs
        offset = WAL_HDRSIZE      # start offset of the frame about to be read

        stop_reason = REASON_OK
        stop_frame = None
        stop_offset = None
        stop_detail = "clean end of log at a frame boundary"

        while True:
            fh = f.read(FRAME_HDRSIZE)
            src_hash.update(fh)
            if len(fh) == 0:
                if tx_len:
                    stop_reason = REASON_UNCOMMITTED_TAIL
                    stop_frame = frames_valid - tx_len + 1
                    stop_offset = offset - tx_len * frame_size
                    stop_detail = ("%d trailing frame(s) form an incomplete, "
                                   "uncommitted transaction and were discarded; "
                                   "end of log reached at byte %d"
                                   % (tx_len, offset))
                break
            if len(fh) < FRAME_HDRSIZE:
                stop_reason = REASON_TRUNCATED_FRAME
                stop_frame = frames_valid + 1
                stop_offset = offset
                stop_detail = ("frame %d header truncated: got %d of %d bytes"
                               % (stop_frame, len(fh), FRAME_HDRSIZE))
                break
            data = f.read(ps)
            src_hash.update(data)
            if len(data) < ps:
                stop_reason = REASON_TRUNCATED_FRAME
                stop_frame = frames_valid + 1
                stop_offset = offset
                stop_detail = ("frame %d page data truncated: got %d of %d bytes"
                               % (stop_frame, len(data), ps))
                break

            pgno, ntrunc, fs1, fs2, fc1, fc2 = struct.unpack(">6I", fh)
            if (fs1, fs2) != (hdr.salt1, hdr.salt2):
                stop_reason = REASON_SALT_MISMATCH
                stop_frame = frames_valid + 1
                stop_offset = offset
                stop_detail = ("frame %d salts (%d/%d) do not match WAL header "
                               "salts (%d/%d); frame belongs to another log "
                               "generation" % (stop_frame, fs1, fs2,
                                               hdr.salt1, hdr.salt2))
                break
            if pgno == 0:
                stop_reason = REASON_BAD_PAGE_NUMBER
                stop_frame = frames_valid + 1
                stop_offset = offset
                stop_detail = "frame %d has invalid page number 0" % stop_frame
                break
            s0, s1 = wal_checksum(fh[:8], s0, s1, big)
            s0, s1 = wal_checksum(data, s0, s1, big)
            if (s0, s1) != (fc1, fc2):
                stop_reason = REASON_CHECKSUM_MISMATCH
                stop_frame = frames_valid + 1
                stop_offset = offset
                stop_detail = ("frame %d fails the cumulative frame checksum"
                               % stop_frame)
                break

            frames_valid += 1
            tx_len += 1
            tx_last[pgno] = frames_valid
            if ntrunc:  # commit frame: close the transaction
                committed_frames += tx_len
                kept = sorted(tx_last.values())
                base = len(plan)
                plan.extend(kept)
                com_orig.append(frames_valid)
                com_new.append(base + len(kept))
                com_pages.append(ntrunc)
                tx_last.clear()
                tx_len = 0
            offset += frame_size

        # hash the remainder of the file (bytes past the stop point)
        while True:
            chunk = f.read(IO_BUF)
            if not chunk:
                break
            src_hash.update(chunk)

    n_tx = len(com_orig)
    n_plan = len(plan)
    duplicates_dropped = committed_frames - n_plan
    uncommitted_dropped = tx_len

    summary = {
        "transactions_committed": n_tx,
        "frames_valid_read": frames_valid,
        "frames_kept": n_plan,
        "duplicate_frames_dropped": duplicates_dropped,
        "uncommitted_frames_dropped": uncommitted_dropped,
    }

    # ---------------- pass 2: rewrite kept frames with a fresh checksum chain ----------------
    dst_hash = hashlib.sha256()
    with open(src_path, "rb", buffering=IO_BUF) as f, \
            open(dst_wal_path, "wb", buffering=IO_BUF) as out, \
            open(mapping_json_path, "w", encoding="utf-8") as mj:

        header_raw = f.read(WAL_HDRSIZE)
        out.write(header_raw)
        dst_hash.update(header_raw)
        s0, s1 = hdr.cksum1, hdr.cksum2

        mj.write('{\n"format": "wal-compaction-map/1",\n')
        mj.write('"page_size": %d,\n"frame_size": %d,\n' % (ps, frame_size))
        mj.write('"frame_numbering": %s,\n' % json.dumps(
            "1-based; frame N starts at byte offset 32+(N-1)*frame_size"))
        mj.write('"wal_header": %s,\n' % json.dumps(hdr.info()))
        mj.write('"summary": %s,\n' % json.dumps(summary))
        mj.write('"commits": [\n')
        prev_o = prev_n = 0
        for i in range(n_tx):
            entry = {
                "tx": i + 1,
                "original_tx_first_frame": prev_o + 1,
                "original_commit_frame": com_orig[i],
                "new_tx_first_frame": prev_n + 1,
                "new_commit_frame": com_new[i],
                "db_size_pages": com_pages[i],
            }
            mj.write(("" if i == 0 else ",\n") + json.dumps(entry))
            prev_o, prev_n = com_orig[i], com_new[i]
        mj.write("\n],\n\"frames\": [\n")

        want = 0            # index into plan
        commit_idx = 0      # index into com_new (ascending)
        frame_no = 0
        first = True
        while want < n_plan:
            fh = f.read(FRAME_HDRSIZE)
            data = f.read(ps)
            frame_no += 1
            if frame_no != plan[want]:
                continue
            pgno, ntrunc = struct.unpack(">2I", fh[:8])
            s0, s1 = wal_checksum(fh[:8], s0, s1, big)
            s0, s1 = wal_checksum(data, s0, s1, big)
            new_no = want + 1
            rec = struct.pack(">6I", pgno, ntrunc, hdr.salt1, hdr.salt2, s0, s1)
            out.write(rec)
            out.write(data)
            dst_hash.update(rec)
            dst_hash.update(data)
            is_commit = (commit_idx < n_tx and com_new[commit_idx] == new_no)
            if is_commit:
                commit_idx += 1
            entry = {"new_frame": new_no, "original_frame": frame_no,
                     "page": pgno, "commit": is_commit}
            mj.write(("" if first else ",\n") + json.dumps(entry))
            first = False
            want += 1
        mj.write("\n]\n}\n")

        out.flush()
        os.fsync(out.fileno())
        mj.flush()
        os.fsync(mj.fileno())

    if mapping_csv_path:
        with open(mapping_csv_path, "w", encoding="utf-8", newline="") as cf:
            cf.write("tx,original_tx_first_frame,original_commit_frame,"
                     "new_tx_first_frame,new_commit_frame,db_size_pages\n")
            prev_o = prev_n = 0
            for i in range(n_tx):
                cf.write("%d,%d,%d,%d,%d,%d\n"
                         % (i + 1, prev_o + 1, com_orig[i],
                            prev_n + 1, com_new[i], com_pages[i]))
                prev_o, prev_n = com_orig[i], com_new[i]
        with open(mapping_csv_path, "rb") as cf:
            os.fsync(cf.fileno())

    dst_size = os.path.getsize(dst_wal_path)
    last_commit = None
    if n_tx:
        last_commit = {
            "original_frame": com_orig[-1],
            "new_frame": com_new[-1],
            "db_size_pages": com_pages[-1],
        }

    return {
        "result": "ok" if stop_reason == REASON_OK else "partial_archive",
        "page_size": ps,
        "frame_size": frame_size,
        "wal_header": hdr.info(),
        "original": {"size_bytes": src_size, "sha256": src_hash.hexdigest()},
        "compacted": {"size_bytes": dst_size, "sha256": dst_hash.hexdigest()},
        "counts": summary,
        "stop": {
            "reason": stop_reason,
            "frame": stop_frame,
            "byte_offset": stop_offset,
            "detail": stop_detail,
            "archived_through_frame": com_orig[-1] if n_tx else None,
            "archived_through_offset":
                WAL_HDRSIZE + com_orig[-1] * frame_size if n_tx else WAL_HDRSIZE,
        },
        "last_valid_commit": last_commit,
        "disk": {
            "peak_temp_bytes": 0,
            "note": "two sequential passes over the immutable original; "
                    "no spill or temporary files are created",
        },
        "processing_ms": int((time.monotonic() - t0) * 1000),
    }


def main(argv) -> int:
    import argparse
    p = argparse.ArgumentParser(
        description="Compact a SQLite WAL: keep only the final frame per page "
                    "of every committed transaction.")
    p.add_argument("src", help="input WAL (read-only, never modified)")
    p.add_argument("dst", help="output compacted WAL")
    p.add_argument("mapping", help="output mapping table (JSON)")
    p.add_argument("--csv", help="optional commit-mapping CSV output")
    a = p.parse_args(argv)
    try:
        rep = compact_wal(a.src, a.dst, a.mapping, a.csv)
    except InvalidWalHeader as e:
        print("invalid WAL header: %s" % e, file=sys.stderr)
        return 2
    json.dump(rep, sys.stdout, indent=2)
    print()
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
