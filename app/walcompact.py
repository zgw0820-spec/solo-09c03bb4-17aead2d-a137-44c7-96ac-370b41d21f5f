#!/usr/bin/env python3
"""Streaming compactor for SQLite write-ahead logs (WAL).

For every *committed* transaction in one WAL file, only the final frame
written for each database page is kept.  The surviving frames are rewritten
into a standard, fully valid SQLite WAL (same 32-byte header, salts and
checkpoint sequence; the cumulative checksum chain is recomputed) together
with an original<->new commit-frame mapping table (JSON + CSV).

Memory model (the property that matters for a round with millions of
single-page commits)
---------------------
The engine never keeps an index whose size grows with the *total* number of
commits in the round:

* Pass 1 is a single sequential validation scan.  For the transaction
  currently open it keeps only a ``page number -> last frame`` map (a set of
  page numbers while scanning); that map is bounded by the number of
  distinct pages touched by the *largest single transaction*.  Commit rows
  are streamed straight into the CSV/JSON table and discarded.
* Pass 2 reproduces the per-transaction keep plan with a header-only scan
  and re-reads that transaction's byte range from the immutable source to
  copy the surviving frames.  When no frame was dropped (every transaction
  is a single-page update, or no intra-transaction overwrite), the committed
  prefix is copied verbatim in one sequential pass and the frame map is
  emitted while copying.

Thus, for a fixed per-transaction size, peak working memory has an upper
bound that is independent of the total commit count (a few MiB for a
256 MiB / 65536-frame transaction; tens of MiB of interpreter + buffers for
a 7.6-million-commit / 512-byte-page round).  No spill or temporary files
are created: the source WAL is only ever read, so
``disk.peak_temp_bytes`` is always 0.

A WAL whose header is missing/invalid is rejected (InvalidWalHeader) before
any artifact is created.  Truncation, frame checksum/salt failures, an
invalid page number or an uncommitted tail stop the archive: only the
contiguous prefix of complete committed transactions is kept, and the
report records the stop position, reason and last valid commit.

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
    mask = 0xFFFFFFFF
    i = 0
    n = len(words)
    while i < n:
        s0 = (s0 + words[i] + s1) & mask
        s1 = (s1 + words[i + 1] + s0) & mask
        i += 2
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


def _commit_json(tx: int, orig_first: int, orig_commit: int,
                 new_first: int, new_commit: int, pages: int) -> str:
    # Same key order/spacing as json.dumps of the commit entry dict; all
    # values are integers, so hand formatting avoids millions of transient
    # dict/tuple allocations on the multi-million-commit round.
    return ('{"tx": %d, "original_tx_first_frame": %d, '
            '"original_commit_frame": %d, "new_tx_first_frame": %d, '
            '"new_commit_frame": %d, "db_size_pages": %d}'
            % (tx, orig_first, orig_commit, new_first, new_commit, pages))


def _frame_json(new_frame: int, orig_frame: int, page: int,
                is_commit: bool) -> str:
    return ('{"new_frame": %d, "original_frame": %d, "page": %d, '
            '"commit": %s}'
            % (new_frame, orig_frame, page,
               "true" if is_commit else "false"))


def compact_wal(src_path: str, dst_wal_path: str, mapping_json_path: str,
                mapping_csv_path: str | None = None) -> dict:
    """Compact *src_path* into *dst_wal_path* + mapping table(s).

    Returns the report dict.  Raises InvalidWalHeader if the WAL header is
    invalid.  Never modifies *src_path*; no temporary/spill files are used.
    """
    if os.path.abspath(src_path) == os.path.abspath(dst_wal_path):
        raise ValueError("destination must differ from source (original is immutable)")

    t0 = time.monotonic()
    src_size = os.path.getsize(src_path)

    # Validate the header first, before creating any artifact, so an invalid
    # upload leaves no mapping/output files behind (the API removes the job
    # directory anyway).
    with open(src_path, "rb", buffering=IO_BUF) as f:
        hdr = WalHeader(f.read(WAL_HDRSIZE))  # raises InvalidWalHeader

    ps = hdr.page_size
    frame_size = FRAME_HDRSIZE + ps
    big = hdr.big_endian

    src_hash = hashlib.sha256()
    dst_hash = hashlib.sha256()

    mj = open(mapping_json_path, "w", encoding="utf-8")
    cf = (open(mapping_csv_path, "w", encoding="utf-8", newline="")
          if mapping_csv_path else None)
    try:
        # ---------------- mapping table preamble + commit array ----------------
        mj.write('{\n"format": "wal-compaction-map/1",\n')
        mj.write('"page_size": %d,\n"frame_size": %d,\n' % (ps, frame_size))
        mj.write('"frame_numbering": %s,\n' % json.dumps(
            "1-based; frame N starts at byte offset 32+(N-1)*frame_size"))
        mj.write('"wal_header": %s,\n' % json.dumps(hdr.info()))
        mj.write('"commits": [\n')
        if cf is not None:
            cf.write("tx,original_tx_first_frame,original_commit_frame,"
                     "new_tx_first_frame,new_commit_frame,db_size_pages\n")

        # ---------------- pass 1: validate and stream the commit table ----------------
        # The cumulative checksum chain starts from the header checksum.
        s0, s1 = hdr.cksum1, hdr.cksum2

        tx_pages = set()          # distinct page numbers in the open transaction
        tx_len = 0                # frames in the open transaction
        frames_valid = 0         # valid frames seen so far (== last frame no)
        committed_frames = 0     # valid frames belonging to committed txs
        kept_total = 0            # frames that will survive (sum of distinct pages/tx)
        n_tx = 0
        prev_orig = 0             # original commit frame of the previous tx
        prev_new = 0              # new commit frame of the previous tx
        last_commit = None
        first_commit_row = True
        offset = WAL_HDRSIZE      # start offset of the frame about to be read

        stop_reason = REASON_OK
        stop_frame = None
        stop_offset = None
        stop_detail = "clean end of log at a frame boundary"

        with open(src_path, "rb", buffering=IO_BUF) as f:
            header_raw = f.read(WAL_HDRSIZE)
            src_hash.update(header_raw)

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
                tx_pages.add(pgno)
                if ntrunc:  # commit frame: close the transaction
                    committed_frames += tx_len
                    n_kept_tx = len(tx_pages)
                    kept_total += n_kept_tx
                    n_tx += 1

                    orig_commit = frames_valid
                    new_commit = kept_total  # kept frames are numbered 1..kept_total
                    orig_first = prev_orig + 1
                    new_first = prev_new + 1

                    row = _commit_json(n_tx, orig_first, orig_commit,
                                       new_first, new_commit, ntrunc)
                    if not first_commit_row:
                        mj.write(",\n")
                    mj.write(row)
                    first_commit_row = False

                    if cf is not None:
                        cf.write("%d,%d,%d,%d,%d,%d\n"
                                 % (n_tx, orig_first, orig_commit,
                                    new_first, new_commit, ntrunc))

                    last_commit = {
                        "original_frame": orig_commit,
                        "new_frame": new_commit,
                        "db_size_pages": ntrunc,
                    }
                    prev_orig, prev_new = orig_commit, new_commit
                    tx_pages.clear()
                    tx_len = 0
                offset += frame_size

            # hash the remainder of the file (bytes past the stop point)
            while True:
                chunk = f.read(IO_BUF)
                if not chunk:
                    break
                src_hash.update(chunk)

        n_plan = kept_total
        duplicates_dropped = committed_frames - n_plan
        uncommitted_dropped = tx_len

        summary = {
            "transactions_committed": n_tx,
            "frames_valid_read": frames_valid,
            "frames_kept": n_plan,
            "duplicate_frames_dropped": duplicates_dropped,
            "uncommitted_frames_dropped": uncommitted_dropped,
        }

        # The committed prefix is exactly original frames 1..prev_orig.  When
        # no intra-transaction frame was dropped every one of those frames is
        # a survivor with an unchanged position and an already-valid checksum
        # chain, so the output WAL is the verbatim prefix of the source.
        fast_verbatim = (duplicates_dropped == 0)

        mj.write("\n],\n\"frames\": [\n")
        first_frame_row = True

        def write_frame_row(new_no: int, orig_no: int, page: int,
                           is_commit: bool) -> None:
            nonlocal first_frame_row
            row = _frame_json(new_no, orig_no, page, is_commit)
            if first_frame_row:
                mj.write(row)
                first_frame_row = False
            else:
                mj.write(",\n" + row)

        # ---------------- pass 2: build the compacted WAL + frame map ----------------
        with open(src_path, "rb", buffering=IO_BUF) as f, \
                open(dst_wal_path, "wb", buffering=IO_BUF) as out:
            header_raw = f.read(WAL_HDRSIZE)
            out.write(header_raw)
            dst_hash.update(header_raw)

            if fast_verbatim:
                # The output WAL is the verbatim committed prefix: bulk-copy
                # the remaining K frames in large chunks (hashing as we go),
                # then walk only the 24-byte frame headers (skipping page data
                # with seeks) to emit the frame mapping.  This keeps the hot
                # path at a handful of buffer operations per MiB instead of
                # per-frame read/write/hash calls.
                k_frames = prev_orig  # last committed original frame (0 if none)
                remaining = k_frames * frame_size
                while remaining > 0:
                    chunk = f.read(min(IO_BUF, remaining))
                    if not chunk:  # pragma: no cover - prefix was validated
                        raise IOError("short read while copying committed prefix")
                    out.write(chunk)
                    dst_hash.update(chunk)
                    remaining -= len(chunk)

                f.seek(WAL_HDRSIZE)
                frame_no = 0
                for _ in range(k_frames):
                    fh = f.read(FRAME_HDRSIZE)
                    pgno, ntrunc = struct.unpack(">2I", fh[:8])
                    f.seek(ps, os.SEEK_CUR)  # skip this frame's page data
                    frame_no += 1
                    write_frame_row(frame_no, frame_no, pgno, bool(ntrunc))
            else:
                # Transaction-at-a-time rewrite.  For each committed tx we first
                # walk its 24-byte frame headers (skipping page data with seeks)
                # to learn the last frame number of every page, then seek back
                # and re-read the whole range, copying only the surviving
                # frames with a freshly recomputed cumulative checksum chain.
                s0, s1 = hdr.cksum1, hdr.cksum2
                new_no = 0
                global_frame = 0
                for _tx in range(n_tx):
                    tx_start = f.tell()
                    last_of_page = {}   # pgno -> last original frame no in this tx
                    tx_len_tx = 0
                    commit_orig = 0

                    while True:
                        fh = f.read(FRAME_HDRSIZE)
                        if len(fh) < FRAME_HDRSIZE:  # pragma: no cover - prefix was validated
                            raise IOError(
                                "unexpected end of source while re-reading "
                                "committed transaction %d" % (_tx + 1))
                        pgno = struct.unpack(">I", fh[:4])[0]
                        ntrunc = struct.unpack(">I", fh[4:8])[0]
                        global_frame += 1
                        tx_len_tx += 1
                        last_of_page[pgno] = global_frame
                        f.seek(ps, os.SEEK_CUR)  # skip this frame's page data
                        if ntrunc:
                            commit_orig = global_frame
                            break

                    f.seek(tx_start)
                    scan_no = commit_orig - tx_len_tx  # frame no before this tx
                    for _ in range(tx_len_tx):
                        fh = f.read(FRAME_HDRSIZE)
                        data = f.read(ps)
                        scan_no += 1
                        pgno, ntrunc = struct.unpack(">2I", fh[:8])
                        if last_of_page.get(pgno) != scan_no:
                            continue  # an earlier image of this page in the tx

                        s0, s1 = wal_checksum(fh[:8], s0, s1, big)
                        s0, s1 = wal_checksum(data, s0, s1, big)
                        rec = struct.pack(
                            ">6I", pgno, ntrunc,
                            hdr.salt1, hdr.salt2, s0, s1)
                        out.write(rec)
                        out.write(data)
                        dst_hash.update(rec)
                        dst_hash.update(data)
                        new_no += 1
                        write_frame_row(new_no, scan_no, pgno, bool(ntrunc))

            out.flush()
            os.fsync(out.fileno())

        mj.write("\n]\n")
        mj.write(',"summary": %s\n}\n' % json.dumps(summary))
        mj.flush()
        os.fsync(mj.fileno())
        if cf is not None:
            cf.flush()
            os.fsync(cf.fileno())
    finally:
        mj.close()
        if cf is not None:
            cf.close()

    dst_size = os.path.getsize(dst_wal_path)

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
            "archived_through_frame": last_commit["original_frame"] if last_commit else None,
            "archived_through_offset":
                WAL_HDRSIZE + prev_orig * frame_size,
        },
        "last_valid_commit": last_commit,
        "disk": {
            "peak_temp_bytes": 0,
            "note": "streaming two-pass scan with per-transaction re-reads; "
                    "the immutable original is only read and no spill or "
                    "temporary files are created",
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
