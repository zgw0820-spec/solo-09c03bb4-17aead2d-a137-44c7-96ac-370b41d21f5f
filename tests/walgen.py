"""Helpers to build synthetic SQLite WAL files for tests."""

import os
import random
import struct
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

from walcompact import (FRAME_HDRSIZE, WAL_MAGIC, WAL_MAX_VERSION,  # noqa: E402
                        wal_checksum)


def _header(page_size, big_endian, salt1, salt2, checkpoint_seq=0,
            magic=None, version=WAL_MAX_VERSION):
    if magic is None:
        magic = WAL_MAGIC | (1 if big_endian else 0)
    first24 = struct.pack(">6I", magic, version, page_size, checkpoint_seq,
                          salt1, salt2)
    c0, c1 = wal_checksum(first24, 0, 0, bool(magic & 1))
    return first24 + struct.pack(">2I", c0, c1)


class WalBuilder:
    """Builds a WAL in memory (small test cases)."""

    def __init__(self, page_size=4096, big_endian=True, salt1=None, salt2=None,
                 checkpoint_seq=0):
        self.page_size = page_size
        self.big = big_endian
        self.salt1 = salt1 if salt1 is not None else random.getrandbits(32)
        self.salt2 = salt2 if salt2 is not None else random.getrandbits(32)
        self.header = _header(page_size, big_endian, self.salt1, self.salt2,
                              checkpoint_seq)
        self.frames = bytearray()
        self.s0, self.s1 = struct.unpack(">2I", self.header[24:32])

    def add_frame(self, pgno, data, ntruncate=0, corrupt_cksum=False,
                  salt1=None, salt2=None):
        assert len(data) == self.page_size
        s0, s1 = wal_checksum(struct.pack(">2I", pgno, ntruncate),
                              self.s0, self.s1, self.big)
        s0, s1 = wal_checksum(data, s0, s1, self.big)
        self.s0, self.s1 = s0, s1
        c0, c1 = (s0 ^ 0xFFFFFFFF, s1) if corrupt_cksum else (s0, s1)
        self.frames += struct.pack(
            ">6I", pgno, ntruncate,
            self.salt1 if salt1 is None else salt1,
            self.salt2 if salt2 is None else salt2, c0, c1)
        self.frames += data
        return self

    @property
    def bytes(self):
        return self.header + bytes(self.frames)

    def write(self, path):
        with open(path, "wb") as f:
            f.write(self.bytes)
        return path


class WalWriter:
    """Streams a WAL to disk frame by frame (large test cases)."""

    def __init__(self, path, page_size=4096, big_endian=True, salt1=None,
                 salt2=None, checkpoint_seq=0):
        self.page_size = page_size
        self.big = big_endian
        self.salt1 = salt1 if salt1 is not None else random.getrandbits(32)
        self.salt2 = salt2 if salt2 is not None else random.getrandbits(32)
        self.f = open(path, "wb", buffering=1024 * 1024)
        hdr = _header(page_size, big_endian, self.salt1, self.salt2,
                      checkpoint_seq)
        self.f.write(hdr)
        self.s0, self.s1 = struct.unpack(">2I", hdr[24:32])
        self.n_frames = 0

    def add_frame(self, pgno, data, ntruncate=0):
        assert len(data) == self.page_size
        s0, s1 = wal_checksum(struct.pack(">2I", pgno, ntruncate),
                              self.s0, self.s1, self.big)
        s0, s1 = wal_checksum(data, s0, s1, self.big)
        self.s0, self.s1 = s0, s1
        self.f.write(struct.pack(">6I", pgno, ntruncate, self.salt1,
                                 self.salt2, s0, s1))
        self.f.write(data)
        self.n_frames += 1
        return self

    def close(self):
        self.f.flush()
        os.fsync(self.f.fileno())
        self.f.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()


def page_pattern(page_no, page_size=4096, tag=b""):
    """Deterministic pseudo-random page content."""
    rnd = random.Random(page_no * 2654435761 % (2 ** 32))
    body = bytes(rnd.getrandbits(8) for _ in range(256))
    reps = (page_size // 256) + 1
    data = (body * reps)[:page_size]
    if tag:
        data = tag + data[len(tag):]
    return data


def parse_wal(path):
    """Independent WAL parser used by tests.

    Returns (header_fields, frames) where frames is a list of dicts with
    pgno/ntruncate/data and checksum_ok computed by re-walking the chain.
    """
    with open(path, "rb") as f:
        raw = f.read()
    assert len(raw) >= 32, "too short for a WAL header"
    magic, version, ps, ckpt, s1, s2, c1, c2 = struct.unpack(">8I", raw[:32])
    big = bool(magic & 1)
    s0, s1_ = wal_checksum(raw[:24], 0, 0, big)
    hdr = {"magic": magic, "version": version, "page_size": ps,
           "checkpoint_seq": ckpt, "salt1": s1, "salt2": s2,
           "header_checksum_ok": (s0, s1_) == (c1, c2)}
    frames = []
    off = 32
    fs = FRAME_HDRSIZE + ps
    while off + fs <= len(raw):
        pgno, ntrunc, fs1, fs2, fc1, fc2 = struct.unpack(
            ">6I", raw[off:off + 24])
        data = raw[off + 24:off + fs]
        s0, s1_ = wal_checksum(raw[off:off + 8], s0, s1_, big)
        s0, s1_ = wal_checksum(data, s0, s1_, big)
        frames.append({"pgno": pgno, "ntruncate": ntrunc,
                       "salt_match": (fs1, fs2) == (s1, s2),
                       "checksum_ok": (s0, s1_) == (fc1, fc2),
                       "data": data})
        off += fs
    return hdr, frames
