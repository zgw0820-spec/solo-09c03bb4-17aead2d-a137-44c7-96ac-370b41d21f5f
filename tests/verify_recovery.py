"""Recovery-equivalence checker.

Recovers a database image from (checkpointed main db + WAL truncated at a
given commit frame) using SQLite itself, and verifies that the original WAL
and the compacted WAL produce identical page contents and page counts at
every corresponding commit listed in the mapping table.
"""

import json
import os
import shutil
import sqlite3


def recover_image(main_db, wal_file, upto_frame, page_size, work_dir):
    """Return (page_count, image_bytes) for main_db + first upto_frame frames.

    The image is produced by letting SQLite recover the WAL and run a full
    TRUNCATE checkpoint; image_bytes are the first page_count*page_size bytes
    of the resulting database file.
    """
    os.makedirs(work_dir, exist_ok=True)
    db = os.path.join(work_dir, "test.db")
    shutil.copyfile(main_db, db)
    frame_size = 24 + page_size
    with open(wal_file, "rb") as f:
        hdr = f.read(32)
        body = f.read(upto_frame * frame_size)
    if upto_frame > 0:
        with open(db + "-wal", "wb") as f:
            f.write(hdr)
            f.write(body)
    con = sqlite3.connect(db)
    try:
        page_count = con.execute("PRAGMA page_count").fetchone()[0]
        con.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
    finally:
        con.close()
    with open(db, "rb") as f:
        image = f.read(page_count * page_size)
    if len(image) != page_count * page_size:
        raise AssertionError("recovered image shorter than page_count pages")
    return page_count, image


def check_equivalence(main_db, orig_wal, new_wal, mapping_json, work_root,
                      page_size=4096):
    """Assert equal recovery at every corresponding commit. Returns #commits."""
    with open(mapping_json, "r", encoding="utf-8") as f:
        mapping = json.load(f)
    commits = mapping["commits"]
    for entry in commits:
        tx = entry["tx"]
        pc_o, img_o = recover_image(main_db, orig_wal,
                                    entry["original_commit_frame"],
                                    page_size,
                                    os.path.join(work_root, "tx%d-orig" % tx))
        pc_n, img_n = recover_image(main_db, new_wal,
                                    entry["new_commit_frame"],
                                    page_size,
                                    os.path.join(work_root, "tx%d-new" % tx))
        if pc_o != pc_n:
            raise AssertionError(
                "tx %d: page count differs: original %d vs compacted %d"
                % (tx, pc_o, pc_n))
        if img_o != img_n:
            raise AssertionError(
                "tx %d: recovered page contents differ "
                "(original commit frame %d vs new commit frame %d)"
                % (tx, entry["original_commit_frame"],
                   entry["new_commit_frame"]))
    return len(commits)
