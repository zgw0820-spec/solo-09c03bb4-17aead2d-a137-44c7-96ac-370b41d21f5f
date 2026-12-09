"""Create a real SQLite database + WAL pair for tests.

Produces a checkpointed main database (the "original checkpointed main
library") and the WAL file generated after that checkpoint, containing
several committed transactions, one of which rewrites the same pages many
times (duplicate frames inside a single transaction).
"""

import os
import shutil
import sqlite3


def make_real_wal(work_dir, prefix="real", page_size=4096):
    os.makedirs(work_dir, exist_ok=True)
    db = os.path.join(work_dir, prefix + ".db")
    for suf in ("", "-wal", "-shm"):
        if os.path.exists(db + suf):
            os.remove(db + suf)

    con = sqlite3.connect(db)
    con.execute("PRAGMA page_size=%d" % page_size)
    assert con.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() == "wal"
    con.execute("PRAGMA wal_autocheckpoint=0")
    con.execute("PRAGMA synchronous=FULL")

    # --- initial content, then checkpoint: this becomes the main library ---
    con.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v TEXT NOT NULL)")
    for i in range(1, 81):
        con.execute("INSERT INTO t(v) VALUES (?)",
                    ("A%04d" % i + "x" * 3000,))
    con.commit()
    busy, log, ckpt = con.execute(
        "PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
    assert busy == 0 and log == ckpt, (busy, log, ckpt)

    # --- tx 1: rewrite every row three times in ONE transaction with a
    # tiny pager cache.  (On this host's SQLite build, dirty pages are
    # spilled to the WAL mid-transaction only under rare memory pressure,
    # so most pages appear once; the WAL still ends up containing genuine
    # duplicate frames.  Heavy same-page duplication inside one transaction
    # - the cache-spill scenario of memory-constrained field devices - is
    # reproduced byte-for-byte by the synthetic WAL tests.) ---
    con.execute("PRAGMA cache_size=10")
    for rnd in (1, 2, 3):
        for i in range(1, 81):
            con.execute("UPDATE t SET v=? WHERE id=?",
                        ("B%d_%04d" % (rnd, i) + "y" * 3000, i))
    con.commit()

    # --- tx 2: insert more rows ---
    for i in range(81, 121):
        con.execute("INSERT INTO t(v) VALUES (?)",
                    ("C%04d" % i + "z" * 3000,))
    con.commit()

    # --- tx 3: single-row update (small transaction) ---
    con.execute("UPDATE t SET v=? WHERE id=?", ("FINAL" + "w" * 3000, 1))
    con.commit()

    wal_path = os.path.join(work_dir, prefix + ".wal")
    main_path = os.path.join(work_dir, prefix + "-main.db")
    shutil.copyfile(db + "-wal", wal_path)
    shutil.copyfile(db, main_path)
    con.close()
    return main_path, wal_path
