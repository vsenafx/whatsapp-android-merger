"""Merge one decrypted WhatsApp Android msgstore.db into another.

Reads --source (read-only) and merges JIDs, chats (with LID <-> PN resolution
via account_jid_row_id and jid_map), messages (deduplicated, with optional
overlap tagging on matching local calendar days), satellite tables, global
chronological sort_id, chat pointers, media paths, and FTS4 search indexes
into a fresh copy (--output) of --target.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import sqlite3
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

BATCH_SIZE = 20000

MEDIA_TYPES = (
    "Images",
    "Video",
    "Voice Notes",
    "Audio",
    "Documents",
    "Stickers",
    "Animated Gifs",
    "Video Notes",
)

MEDIA_TO_BUSINESS = tuple(
    (f"Media/WhatsApp {t}/", f"Media/WhatsApp Business {t}/") for t in MEDIA_TYPES
)
MEDIA_TO_NORMAL = tuple(
    (f"Media/WhatsApp Business {t}/", f"Media/WhatsApp {t}/") for t in MEDIA_TYPES
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Merge a decrypted WhatsApp Android msgstore.db (--source) into a primary msgstore.db (--target)."
    )
    parser.add_argument(
        "--source",
        required=True,
        type=Path,
        help="Path to the decrypted source msgstore.db to import (opened read-only).",
    )
    parser.add_argument(
        "--target",
        required=True,
        type=Path,
        help="Path to the decrypted target msgstore.db that receives the merged history.",
    )
    parser.add_argument(
        "--output",
        required=True,
        type=Path,
        help="Destination path for the merged msgstore.db.",
    )
    parser.add_argument(
        "--overlap-tag",
        default=None,
        help="Optional prefix tag (e.g. '[OLD] ') added to imported messages on overlapping local days. Disabled by default.",
    )
    parser.add_argument(
        "--timezone-offset",
        type=float,
        default=-3.0,
        help="UTC offset in hours used for calendar-day overlap detection (default: -3).",
    )
    parser.add_argument(
        "--media-mode",
        choices=("auto", "to-business", "to-normal", "none"),
        default="auto",
        help="Media file_path normalization mode (default: auto).",
    )
    parser.add_argument(
        "--stats-json",
        type=Path,
        default=None,
        help="Optional path to write a JSON summary of merge statistics.",
    )
    return parser.parse_args()


def to_base36(num: int) -> str:
    if num <= 0:
        return "0"
    chars = "0123456789abcdefghijklmnopqrstuvwxyz"
    out: list[str] = []
    n = num
    while n:
        n, rem = divmod(n, 36)
        out.append(chars[rem])
    return "".join(reversed(out))


def classify_media_flavor(conn: sqlite3.Connection) -> str:
    if not table_exists(conn, "message_media"):
        return "unknown"
    cols = set(get_table_cols(conn, "message_media"))
    if "file_path" not in cols:
        return "unknown"
    biz_cnt = 0
    norm_cnt = 0
    for (fp,) in conn.execute(
        "SELECT file_path FROM message_media WHERE file_path IS NOT NULL AND file_path != ''"
    ):
        norm_fp = fp.replace("\\", "/")
        if norm_fp.startswith("Media/WhatsApp Business "):
            biz_cnt += 1
        elif norm_fp.startswith("Media/WhatsApp "):
            norm_cnt += 1
    if biz_cnt > norm_cnt:
        return "business"
    if norm_cnt > biz_cnt:
        return "normal"
    return "unknown"


def detect_media_mode(
    src_conn: sqlite3.Connection, dst_conn: sqlite3.Connection
) -> tuple[str, str, str]:
    src_flavor = classify_media_flavor(src_conn)
    dst_flavor = classify_media_flavor(dst_conn)
    if src_flavor == "normal" and dst_flavor == "business":
        return "to-business", src_flavor, dst_flavor
    if src_flavor == "business" and dst_flavor == "normal":
        return "to-normal", src_flavor, dst_flavor
    return "none", src_flavor, dst_flavor


def get_media_prefix_map(mode: str) -> tuple[tuple[str, str], ...]:
    if mode == "to-business":
        return MEDIA_TO_BUSINESS
    if mode == "to-normal":
        return MEDIA_TO_NORMAL
    return ()


def normalize_media_path(
    fp: str | None,
    prefix_map: tuple[tuple[str, str], ...],
    counter: dict[str, int] | None = None,
) -> str | None:
    if fp is None or not prefix_map:
        return fp
    for src, dst in prefix_map:
        if fp.startswith(src):
            if counter is not None:
                counter["normalized"] += 1
            return dst + fp[len(src) :]
    return fp


def get_table_cols(conn: sqlite3.Connection, table: str) -> list[str]:
    return [r[1] for r in conn.execute(f'PRAGMA table_info("{table}")')]


def common_cols(
    s_conn: sqlite3.Connection,
    m_conn: sqlite3.Connection,
    table: str,
    exclude: set[str] | None = None,
) -> list[str]:
    s_cols = set(get_table_cols(s_conn, table))
    m_cols = [
        c
        for c in get_table_cols(m_conn, table)
        if c in s_cols and (not exclude or c not in exclude)
    ]
    return m_cols


def table_exists(conn: sqlite3.Connection, table: str) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)
        ).fetchone()
        is not None
    )


def batched_executemany(conn: sqlite3.Connection, sql: str, rows: list[tuple]) -> None:
    for i in range(0, len(rows), BATCH_SIZE):
        conn.executemany(sql, rows[i : i + BATCH_SIZE])


def update_sqlite_sequence(
    conn: sqlite3.Connection, table: str, pk_col: str = "_id"
) -> None:
    if not table_exists(conn, "sqlite_sequence"):
        return
    max_id = conn.execute(
        f'SELECT COALESCE(MAX("{pk_col}"), 0) FROM "{table}"'
    ).fetchone()[0]
    cur = conn.execute(
        "SELECT 1 FROM sqlite_sequence WHERE name=?", (table,)
    ).fetchone()
    if cur:
        conn.execute("UPDATE sqlite_sequence SET seq=? WHERE name=?", (max_id, table))
    else:
        conn.execute(
            "INSERT INTO sqlite_sequence(name, seq) VALUES (?, ?)", (table, max_id)
        )


def quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


def remap_fts_jid(
    old_fts_jid: str | None,
    old_chat_jids: set[int],
    new_chat_jid: int,
    jid_map_ids: dict[int, int],
) -> str:
    if not old_fts_jid:
        return f"0 {to_base36(new_chat_jid + 10)}"
    tokens = old_fts_jid.split()
    out: list[str] = []
    for idx, tok in enumerate(tokens):
        if idx == 0 and tok in ("0", "1"):
            out.append(tok)
            continue
        try:
            val = int(tok, 36)
        except ValueError:
            out.append(tok)
            continue
        if val < 10:
            out.append(tok)
            continue
        old_j = val - 10
        if old_j in old_chat_jids:
            out.append(to_base36(new_chat_jid + 10))
        elif old_j in jid_map_ids:
            out.append(to_base36(jid_map_ids[old_j] + 10))
        else:
            out.append(to_base36(new_chat_jid + 10))
    return " ".join(out)


def migrate_simple_msg_table(
    s_conn: sqlite3.Connection,
    m_conn: sqlite3.Connection,
    table: str,
    msg_map: dict[int, int],
    chat_map: dict[int, int] | None = None,
    jid_map_ids: dict[int, int] | None = None,
    exclude_pk: bool = False,
    jid_cols: tuple[str, ...] = (),
    chat_cols: tuple[str, ...] = ("chat_row_id",),
    msg_cols: tuple[str, ...] = ("message_row_id",),
    primary_msg_col: str = "message_row_id",
    require_all_msg_cols: bool = False,
    file_path_col: str | None = None,
    media_prefix_map: tuple[tuple[str, str], ...] = (),
    media_counter: dict[str, int] | None = None,
    extra_transform=None,
) -> int:
    if not table_exists(s_conn, table) or not table_exists(m_conn, table):
        return 0
    exclude = {"_id"} if exclude_pk else None
    cols = common_cols(s_conn, m_conn, table, exclude=exclude)
    if not cols or primary_msg_col not in cols:
        return 0
    col_idx = {c: i for i, c in enumerate(cols)}
    sel_sql = f'SELECT {", ".join(f"""\"{c}\"""" for c in cols)} FROM "{table}"'
    ins_sql = (
        f'INSERT OR IGNORE INTO "{table}" ({", ".join(f"""\"{c}\"""" for c in cols)}) '
        f'VALUES ({", ".join("?" for _ in cols)})'
    )

    rows_to_insert: list[tuple] = []
    for row in s_conn.execute(sel_sql):
        old_mid = row[col_idx[primary_msg_col]]
        if old_mid not in msg_map:
            continue
        vals = list(row)

        skip = False
        for mc in msg_cols:
            if mc in col_idx:
                v = vals[col_idx[mc]]
                if v is not None:
                    if v in msg_map:
                        vals[col_idx[mc]] = msg_map[v]
                    elif require_all_msg_cols:
                        skip = True
                        break
                    else:
                        vals[col_idx[mc]] = None
        if skip:
            continue

        if chat_map is not None:
            for cc in chat_cols:
                if cc in col_idx and vals[col_idx[cc]] is not None:
                    old_cid = vals[col_idx[cc]]
                    if old_cid in chat_map:
                        vals[col_idx[cc]] = chat_map[old_cid]

        if jid_map_ids is not None:
            for jc in jid_cols:
                if jc in col_idx and vals[col_idx[jc]] is not None:
                    v = vals[col_idx[jc]]
                    if isinstance(v, int) and v > 0 and v in jid_map_ids:
                        vals[col_idx[jc]] = jid_map_ids[v]

        if file_path_col and file_path_col in col_idx:
            vals[col_idx[file_path_col]] = normalize_media_path(
                vals[col_idx[file_path_col]], media_prefix_map, media_counter
            )

        if extra_transform is not None:
            extra_transform(old_mid, vals, col_idx)

        rows_to_insert.append(tuple(vals))

    if rows_to_insert:
        batched_executemany(m_conn, ins_sql, rows_to_insert)
    return len(rows_to_insert)


def migrate_chained_table(
    s_conn: sqlite3.Connection,
    m_conn: sqlite3.Connection,
    table: str,
    pk_col: str,
    row_filter_fn,
    transform_fn,
) -> tuple[dict[int, int], int]:
    """Insert rows from source.table into merged.table assigning sequential PKs in Python."""
    if not table_exists(s_conn, table) or not table_exists(m_conn, table):
        return {}, 0
    cols = common_cols(s_conn, m_conn, table, exclude={pk_col})
    full_cols = [pk_col] + cols
    col_idx = {c: i for i, c in enumerate(full_cols)}

    next_id = (
        m_conn.execute(
            f'SELECT COALESCE(MAX("{pk_col}"), 0) FROM "{table}"'
        ).fetchone()[0]
        + 1
    )
    sel_sql = f'SELECT "{pk_col}", {", ".join(f"""\"{c}\"""" for c in cols)} FROM "{table}" ORDER BY "{pk_col}" ASC'
    ins_sql = (
        f'INSERT OR IGNORE INTO "{table}" ({", ".join(f"""\"{c}\"""" for c in full_cols)}) '
        f'VALUES ({", ".join("?" for _ in full_cols)})'
    )

    id_map: dict[int, int] = {}
    rows_to_insert: list[tuple] = []
    for row in s_conn.execute(sel_sql):
        vals = list(row)
        old_pk = vals[0]
        if not row_filter_fn(vals, col_idx):
            continue
        new_pk = next_id
        next_id += 1
        vals[0] = new_pk
        if not transform_fn(old_pk, vals, col_idx):
            next_id -= 1
            continue
        id_map[old_pk] = new_pk
        rows_to_insert.append(tuple(vals))

    if rows_to_insert:
        batched_executemany(m_conn, ins_sql, rows_to_insert)
        update_sqlite_sequence(m_conn, table, pk_col)
    return id_map, len(rows_to_insert)


def main() -> None:
    args = parse_args()
    source_db = args.source.resolve()
    target_db = args.target.resolve()
    output_db = args.output.resolve()

    if not source_db.is_file():
        raise FileNotFoundError(f"Source database not found: {source_db}")
    if not target_db.is_file():
        raise FileNotFoundError(f"Target database not found: {target_db}")
    if output_db == source_db or output_db == target_db:
        raise ValueError(
            "--output must be a different path from --source and --target."
        )

    output_db.parent.mkdir(parents=True, exist_ok=True)
    if args.stats_json is not None:
        args.stats_json.parent.mkdir(parents=True, exist_ok=True)

    tz = timezone(timedelta(hours=args.timezone_offset))
    overlap_tag: str | None = args.overlap_tag if args.overlap_tag else None
    fts_tag_prefix = (
        re.sub(r"[^0-9A-Za-z]+", " ", overlap_tag).strip().lower()
        if overlap_tag
        else ""
    )

    t0 = time.time()
    print(f"Copying {target_db} -> {output_db} ...")
    shutil.copy2(target_db, output_db)

    s_conn = sqlite3.connect(f"file:{source_db.as_posix()}?mode=ro", uri=True)
    m_conn = sqlite3.connect(output_db)

    stats: dict = {
        "started_at": datetime.now(tz).isoformat(),
        "timezone_offset": args.timezone_offset,
        "overlap_tag": overlap_tag,
        "media_mode_requested": args.media_mode,
        "media_mode_resolved": None,
        "triggers_saved_and_restored": [],
        "media_paths_normalized": 0,
        "satellites": {},
    }
    media_counter = {"normalized": 0}

    try:
        if args.media_mode == "auto":
            resolved_media_mode, src_flavor, dst_flavor = detect_media_mode(
                s_conn, m_conn
            )
            print(
                f"Media mode (auto): source={src_flavor}, target={dst_flavor} -> {resolved_media_mode}"
            )
        else:
            resolved_media_mode = args.media_mode
            print(f"Media mode: {resolved_media_mode}")
        stats["media_mode_resolved"] = resolved_media_mode
        media_prefix_map = get_media_prefix_map(resolved_media_mode)

        m_conn.execute("PRAGMA foreign_keys = OFF;")
        m_conn.execute("PRAGMA synchronous = OFF;")
        m_conn.execute("PRAGMA temp_store = MEMORY;")
        m_conn.execute("PRAGMA cache_size = -200000;")

        # 1. Save & temporarily drop ALL triggers in target before bulk inserts
        saved_triggers = m_conn.execute(
            """
            SELECT name, sql FROM sqlite_master
            WHERE type='trigger' AND sql IS NOT NULL
            """
        ).fetchall()
        for trg_name, trg_sql in saved_triggers:
            stats["triggers_saved_and_restored"].append((trg_name, trg_sql))
            m_conn.execute(f"DROP TRIGGER IF EXISTS {quote_ident(trg_name)}")
        print(f"Triggers saved & temporarily dropped: {len(saved_triggers)}")

        m_conn.execute("BEGIN IMMEDIATE;")

        # 2. JID & JID_MAP
        print("Step 2: Merging jid and jid_map ...")
        merged_jid_by_raw: dict[str, int] = {}
        merged_jid_by_tuple: dict[tuple, int] = {}
        merged_jid_raw_by_id: dict[int, str] = {}
        for jid_id, user, server, agent, device, jtype, raw_str in m_conn.execute(
            "SELECT _id, user, server, agent, device, type, raw_string FROM jid"
        ):
            if raw_str:
                merged_jid_by_raw[raw_str] = jid_id
                merged_jid_raw_by_id[jid_id] = raw_str
            merged_jid_by_tuple[(user, server, agent, device, jtype)] = jid_id

        next_jid_id = (
            m_conn.execute("SELECT COALESCE(MAX(_id), 0) FROM jid").fetchone()[0] + 1
        )
        jid_map_ids: dict[int, int] = {}
        source_jid_raw: dict[int, str] = {}
        new_jids_to_insert: list[tuple] = []

        for old_id, user, server, agent, device, jtype, raw_str in s_conn.execute(
            "SELECT _id, user, server, agent, device, type, raw_string FROM jid ORDER BY _id ASC"
        ):
            if raw_str:
                source_jid_raw[old_id] = raw_str
            target_id = merged_jid_by_raw.get(raw_str) if raw_str else None
            if target_id is None:
                target_id = merged_jid_by_tuple.get((user, server, agent, device, jtype))
            if target_id is None:
                target_id = next_jid_id
                next_jid_id += 1
                new_jids_to_insert.append(
                    (target_id, user, server, agent, device, jtype, raw_str)
                )
                if raw_str:
                    merged_jid_by_raw[raw_str] = target_id
                    merged_jid_raw_by_id[target_id] = raw_str
                merged_jid_by_tuple[(user, server, agent, device, jtype)] = target_id
            jid_map_ids[old_id] = target_id

        if new_jids_to_insert:
            batched_executemany(
                m_conn,
                "INSERT INTO jid (_id, user, server, agent, device, type, raw_string) VALUES (?, ?, ?, ?, ?, ?, ?)",
                new_jids_to_insert,
            )
            update_sqlite_sequence(m_conn, "jid")

        stats["jid_before_target"] = len(merged_jid_raw_by_id) - len(new_jids_to_insert)
        stats["jid_inserted"] = len(new_jids_to_insert)
        stats["jid_after"] = m_conn.execute("SELECT COUNT(*) FROM jid").fetchone()[0]

        # jid_map
        if table_exists(s_conn, "jid_map") and table_exists(m_conn, "jid_map"):
            jid_map_rows: list[tuple] = []
            for lid_id, jid_id, sort_id in s_conn.execute(
                "SELECT lid_row_id, jid_row_id, sort_id FROM jid_map"
            ):
                if lid_id in jid_map_ids and jid_id in jid_map_ids:
                    jid_map_rows.append(
                        (jid_map_ids[lid_id], jid_map_ids[jid_id], sort_id)
                    )
            if jid_map_rows:
                batched_executemany(
                    m_conn,
                    "INSERT OR IGNORE INTO jid_map (lid_row_id, jid_row_id, sort_id) VALUES (?, ?, ?)",
                    jid_map_rows,
                )

        # lid_display_name, lid_chat_state, jid_user_metadata
        for tbl, pk_col in (
            ("lid_display_name", "lid_row_id"),
            ("lid_chat_state", "jid_row_id"),
            ("jid_user_metadata", "jid_row_id"),
        ):
            if not table_exists(s_conn, tbl) or not table_exists(m_conn, tbl):
                continue
            cols = common_cols(s_conn, m_conn, tbl)
            if pk_col in cols:
                pidx = cols.index(pk_col)
                rows_ins = []
                for r in s_conn.execute(f'SELECT {", ".join(cols)} FROM "{tbl}"'):
                    old_j = r[pidx]
                    if old_j in jid_map_ids:
                        vals = list(r)
                        vals[pidx] = jid_map_ids[old_j]
                        rows_ins.append(tuple(vals))
                if rows_ins:
                    batched_executemany(
                        m_conn,
                        f'INSERT OR IGNORE INTO "{tbl}" ({", ".join(cols)}) VALUES ({", ".join("?" for _ in cols)})',
                        rows_ins,
                    )
                stats["satellites"][tbl] = len(rows_ins)

        # Build combined LID<->PN resolution graph (by raw_string)
        lid_to_pn: dict[str, str] = {}
        pn_to_lids: dict[str, set[str]] = {}
        for db in (m_conn, s_conn):
            if not table_exists(db, "jid_map"):
                continue
            for lr, pr in db.execute(
                """
                SELECT j1.raw_string, j2.raw_string
                FROM jid_map jm
                JOIN jid j1 ON j1._id = jm.lid_row_id
                JOIN jid j2 ON j2._id = jm.jid_row_id
                """
            ):
                if lr and pr:
                    lid_to_pn.setdefault(lr, pr)
                    pn_to_lids.setdefault(pr, set()).add(lr)

        def expand_raw_candidates(raws: list[str]) -> list[str]:
            seen: set[str] = set()
            ordered: list[str] = []

            def add(x: str | None) -> None:
                if x and x not in seen:
                    seen.add(x)
                    ordered.append(x)

            for x in raws:
                add(x)
                if x in lid_to_pn:
                    pn = lid_to_pn[x]
                    add(pn)
                    for l in pn_to_lids.get(pn, ()):
                        add(l)
                if x in pn_to_lids:
                    for l in pn_to_lids[x]:
                        add(l)
            return ordered

        # 3. CHAT UNIFICATION
        print("Step 3: Unifying and importing chats ...")
        original_target_chat_ids: set[int] = set()
        merged_chat_by_raw: dict[str, int] = {}
        merged_chat_by_jid_id: dict[int, int] = {}
        merged_chat_hidden: dict[int, int] = {}
        merged_chat_subject: dict[int, str | None] = {}
        merged_chat_jid_id: dict[int, int] = {}

        m_chat_cols = set(get_table_cols(m_conn, "chat"))
        has_acc_jid_m = "account_jid_row_id" in m_chat_cols
        has_hidden_m = "hidden" in m_chat_cols
        has_subject_m = "subject" in m_chat_cols

        acc_expr = "account_jid_row_id" if has_acc_jid_m else "NULL"
        hid_expr = "hidden" if has_hidden_m else "0"
        subj_expr = "subject" if has_subject_m else "NULL"

        for cid, jid_id, acc_jid_id, hidden, subj in m_conn.execute(
            f"SELECT _id, jid_row_id, {acc_expr}, {hid_expr}, {subj_expr} FROM chat"
        ):
            original_target_chat_ids.add(cid)
            merged_chat_hidden[cid] = hidden if hidden is not None else 0
            merged_chat_subject[cid] = subj
            if jid_id is not None:
                merged_chat_by_jid_id[jid_id] = cid
                merged_chat_jid_id[cid] = jid_id
                raw = merged_jid_raw_by_id.get(jid_id)
                if raw:
                    merged_chat_by_raw[raw] = cid
            if acc_jid_id is not None:
                merged_chat_by_jid_id[acc_jid_id] = cid
                raw = merged_jid_raw_by_id.get(acc_jid_id)
                if raw:
                    merged_chat_by_raw[raw] = cid

        stats["chats_target_before"] = len(original_target_chat_ids)

        chat_cols = common_cols(s_conn, m_conn, "chat", exclude={"_id"})
        chat_cidx = {c: i for i, c in enumerate(chat_cols)}
        next_chat_id = (
            m_conn.execute("SELECT COALESCE(MAX(_id), 0) FROM chat").fetchone()[0] + 1
        )

        chat_map: dict[int, int] = {}
        source_chat_old_jids: dict[int, set[int]] = {}
        unified_target_chats: set[int] = set()
        exclusive_inserted_chats: set[int] = set()
        chats_unhidden_count = 0
        new_chats_to_insert: list[tuple] = []

        reset_null_cols = (
            "last_message_row_id",
            "display_message_row_id",
            "last_read_message_row_id",
            "last_read_receipt_sent_message_row_id",
            "last_read_ephemeral_message_row_id",
        )
        reset_one_cols = (
            "last_important_message_row_id",
            "change_number_notified_message_row_id",
        )
        reset_zero_cols = (
            "last_message_reaction_row_id",
            "last_seen_message_reaction_row_id",
            "last_message_sort_id",
            "display_message_sort_id",
            "last_read_message_sort_id",
            "last_read_receipt_sent_message_sort_id",
            "last_sticker_annotation_sort_id",
            "unseen_message_count",
            "unseen_row_count",
            "unseen_missed_calls_count",
            "unseen_message_reaction_count",
            "unseen_comment_message_count",
            "unseen_important_message_count",
            "unseen_earliest_message_received_time",
        )

        order_expr = "COALESCE(hidden, 1) ASC, _id ASC" if "hidden" in chat_cidx else "_id ASC"
        sel_chat_sql = (
            f'SELECT _id, {", ".join(f"""\"{c}\"""" for c in chat_cols)} '
            f"FROM chat ORDER BY {order_expr}"
        )
        for row in s_conn.execute(sel_chat_sql):
            old_cid = row[0]
            vals = list(row[1:])
            old_jid = vals[chat_cidx["jid_row_id"]] if "jid_row_id" in chat_cidx else None
            old_acc_jid = (
                vals[chat_cidx["account_jid_row_id"]]
                if "account_jid_row_id" in chat_cidx
                else None
            )
            old_hidden = vals[chat_cidx["hidden"]] if "hidden" in chat_cidx else 0
            old_subj = vals[chat_cidx["subject"]] if "subject" in chat_cidx else None
            old_arch = vals[chat_cidx["archived"]] if "archived" in chat_cidx else None

            old_jset = {x for x in (old_jid, old_acc_jid) if x is not None and x > 0}
            source_chat_old_jids[old_cid] = old_jset

            raws = [
                source_jid_raw.get(x) for x in (old_acc_jid, old_jid) if x is not None
            ]
            expanded = expand_raw_candidates([r for r in raws if r])

            target_cid = None
            for cand in expanded:
                if cand in merged_chat_by_raw:
                    target_cid = merged_chat_by_raw[cand]
                    break

            if target_cid is not None:
                chat_map[old_cid] = target_cid
                if target_cid in original_target_chat_ids:
                    unified_target_chats.add(target_cid)
                # Ensure unified chat isn't left hidden if it was visible in source
                if (
                    has_hidden_m
                    and old_hidden == 0
                    and merged_chat_hidden.get(target_cid, 0) == 1
                ):
                    if "archived" in m_chat_cols:
                        m_conn.execute(
                            "UPDATE chat SET hidden = 0, archived = COALESCE(archived, ?) WHERE _id = ?",
                            (old_arch, target_cid),
                        )
                    else:
                        m_conn.execute(
                            "UPDATE chat SET hidden = 0 WHERE _id = ?", (target_cid,)
                        )
                    merged_chat_hidden[target_cid] = 0
                    chats_unhidden_count += 1
                if (
                    has_subject_m
                    and old_subj
                    and not merged_chat_subject.get(target_cid)
                ):
                    m_conn.execute(
                        "UPDATE chat SET subject = ? WHERE _id = ?",
                        (old_subj, target_cid),
                    )
                    merged_chat_subject[target_cid] = old_subj
                continue

            # Exclusive chat: choose canonical JID (prefer account_jid_row_id if mapped)
            canon_jid = None
            if old_acc_jid is not None and old_acc_jid in jid_map_ids:
                canon_jid = jid_map_ids[old_acc_jid]
            elif old_jid is not None and old_jid in jid_map_ids:
                canon_jid = jid_map_ids[old_jid]

            if canon_jid is None:
                continue

            if canon_jid in merged_chat_by_jid_id:
                existing_cid = merged_chat_by_jid_id[canon_jid]
                chat_map[old_cid] = existing_cid
                if (
                    has_hidden_m
                    and old_hidden == 0
                    and merged_chat_hidden.get(existing_cid, 0) == 1
                ):
                    m_conn.execute(
                        "UPDATE chat SET hidden = 0 WHERE _id = ?", (existing_cid,)
                    )
                    merged_chat_hidden[existing_cid] = 0
                    chats_unhidden_count += 1
                continue

            new_cid = next_chat_id
            next_chat_id += 1
            if "jid_row_id" in chat_cidx:
                vals[chat_cidx["jid_row_id"]] = canon_jid
            if "account_jid_row_id" in chat_cidx:
                vals[chat_cidx["account_jid_row_id"]] = canon_jid
            for col_name in reset_null_cols:
                if col_name in chat_cidx:
                    vals[chat_cidx[col_name]] = None
            for col_name in reset_one_cols:
                if col_name in chat_cidx:
                    vals[chat_cidx[col_name]] = 1
            for col_name in reset_zero_cols:
                if col_name in chat_cidx:
                    vals[chat_cidx[col_name]] = 0

            new_chats_to_insert.append(tuple([new_cid] + vals))
            chat_map[old_cid] = new_cid
            exclusive_inserted_chats.add(new_cid)
            merged_chat_by_jid_id[canon_jid] = new_cid
            merged_chat_jid_id[new_cid] = canon_jid
            merged_chat_hidden[new_cid] = old_hidden if old_hidden is not None else 0
            merged_chat_subject[new_cid] = old_subj
            for cand in expanded:
                merged_chat_by_raw.setdefault(cand, new_cid)

        if new_chats_to_insert:
            ins_chat_sql = (
                f'INSERT INTO chat (_id, {", ".join(f"""\"{c}\"""" for c in chat_cols)}) '
                f'VALUES (?, {", ".join("?" for _ in chat_cols)})'
            )
            batched_executemany(m_conn, ins_chat_sql, new_chats_to_insert)
            update_sqlite_sequence(m_conn, "chat")

        stats["chats_unified_common"] = len(unified_target_chats)
        stats["chats_exclusive_imported"] = len(exclusive_inserted_chats)
        stats["chats_unhidden"] = chats_unhidden_count
        stats["chats_after"] = m_conn.execute("SELECT COUNT(*) FROM chat").fetchone()[0]
        print(
            f"Chats: before={stats['chats_target_before']}, unified_common={stats['chats_unified_common']}, "
            f"exclusive_imported={stats['chats_exclusive_imported']}, after={stats['chats_after']}"
        )

        # 4. MESSAGE MERGE & OPTIONAL OVERLAP TAGGING
        if overlap_tag:
            print(
                f"Step 4: Merging messages and tagging overlapping days (UTC{args.timezone_offset:+g}) with {overlap_tag!r} ..."
            )
        else:
            print("Step 4: Merging messages ...")

        target_active_dates: set[tuple[int, str]] = set()
        existing_msg_keys: set[tuple[int, int, str]] = set()
        stats["messages_target_before"] = m_conn.execute(
            "SELECT COUNT(*) FROM message"
        ).fetchone()[0]

        for cid, from_me, key_id, ts in m_conn.execute(
            "SELECT chat_row_id, from_me, key_id, timestamp FROM message WHERE _id > 1 AND chat_row_id > 0"
        ):
            existing_msg_keys.add((cid, from_me, key_id))
            if overlap_tag and ts is not None and ts > 0:
                d_str = datetime.fromtimestamp(ts / 1000.0, tz=tz).strftime("%Y-%m-%d")
                target_active_dates.add((cid, d_str))

        source_media_captions: dict[int, str] = {}
        if overlap_tag and table_exists(s_conn, "message_media"):
            if "media_caption" in set(get_table_cols(s_conn, "message_media")):
                for mid, cap in s_conn.execute(
                    "SELECT message_row_id, media_caption FROM message_media WHERE media_caption IS NOT NULL AND media_caption != ''"
                ):
                    source_media_captions[mid] = cap

        msg_cols = common_cols(s_conn, m_conn, "message", exclude={"_id"})
        msg_cidx = {c: i for i, c in enumerate(msg_cols)}
        next_msg_id = (
            m_conn.execute("SELECT COALESCE(MAX(_id), 0) FROM message").fetchone()[0] + 1
        )

        msg_map: dict[int, int] = {}
        msg_to_old_chat: dict[int, int] = {}
        tagged_msg_ids: set[int] = set()
        tagged_fallback_fts: list[tuple[int, str, str]] = []
        skipped_duplicates = 0
        skipped_unmapped_chat = 0
        msgs_to_insert: list[tuple] = []

        sel_msg_sql = (
            f'SELECT _id, {", ".join(f"""\"{c}\"""" for c in msg_cols)} '
            f"FROM message WHERE _id > 1 AND chat_row_id > 0 ORDER BY _id ASC"
        )
        for row in s_conn.execute(sel_msg_sql):
            old_mid = row[0]
            vals = list(row[1:])
            old_cid = vals[msg_cidx["chat_row_id"]]
            new_cid = chat_map.get(old_cid)
            if new_cid is None:
                skipped_unmapped_chat += 1
                continue

            from_me = vals[msg_cidx["from_me"]]
            key_id = vals[msg_cidx["key_id"]]
            if (new_cid, from_me, key_id) in existing_msg_keys:
                skipped_duplicates += 1
                continue

            if "sender_jid_row_id" in msg_cidx:
                old_sender = vals[msg_cidx["sender_jid_row_id"]]
                if old_sender is not None and old_sender > 0:
                    vals[msg_cidx["sender_jid_row_id"]] = jid_map_ids.get(
                        old_sender, old_sender
                    )

            vals[msg_cidx["chat_row_id"]] = new_cid
            if "view_replies_thread_id" in msg_cidx:
                vals[msg_cidx["view_replies_thread_id"]] = None

            if overlap_tag:
                ts = vals[msg_cidx["timestamp"]] if "timestamp" in msg_cidx else None
                is_overlap = False
                if (
                    new_cid in original_target_chat_ids
                    and ts is not None
                    and ts > 0
                ):
                    d_str = datetime.fromtimestamp(ts / 1000.0, tz=tz).strftime(
                        "%Y-%m-%d"
                    )
                    if (new_cid, d_str) in target_active_dates:
                        is_overlap = True

                if is_overlap:
                    txt = vals[msg_cidx["text_data"]] if "text_data" in msg_cidx else None
                    if txt is not None and txt != "":
                        if not txt.startswith(overlap_tag):
                            vals[msg_cidx["text_data"]] = overlap_tag + txt
                        tagged_msg_ids.add(old_mid)
                        tagged_fallback_fts.append(
                            (
                                old_mid,
                                vals[msg_cidx["text_data"]],
                                f"{from_me} {to_base36(merged_chat_jid_id[new_cid] + 10)}",
                            )
                        )
                    elif old_mid in source_media_captions:
                        tagged_msg_ids.add(old_mid)
                        cap = source_media_captions[old_mid]
                        if not cap.startswith(overlap_tag):
                            cap = overlap_tag + cap
                        tagged_fallback_fts.append(
                            (
                                old_mid,
                                cap,
                                f"{from_me} {to_base36(merged_chat_jid_id[new_cid] + 10)}",
                            )
                        )

            new_mid = next_msg_id
            next_msg_id += 1
            msg_map[old_mid] = new_mid
            msg_to_old_chat[old_mid] = old_cid
            existing_msg_keys.add((new_cid, from_me, key_id))
            msgs_to_insert.append(tuple([new_mid] + vals))

        if msgs_to_insert:
            ins_msg_sql = (
                f'INSERT INTO message (_id, {", ".join(f"""\"{c}\"""" for c in msg_cols)}) '
                f'VALUES (?, {", ".join("?" for _ in msg_cols)})'
            )
            batched_executemany(m_conn, ins_msg_sql, msgs_to_insert)
            update_sqlite_sequence(m_conn, "message")

        stats["messages_imported"] = len(msgs_to_insert)
        stats["messages_duplicates_skipped"] = skipped_duplicates
        stats["messages_unmapped_chat_skipped"] = skipped_unmapped_chat
        stats["messages_tagged_overlap"] = len(tagged_msg_ids)
        stats["messages_after"] = m_conn.execute(
            "SELECT COUNT(*) FROM message"
        ).fetchone()[0]
        print(
            f"Messages: before={stats['messages_target_before']}, imported={stats['messages_imported']}, "
            f"dups_skipped={skipped_duplicates}, tagged_overlap={len(tagged_msg_ids)}, after={stats['messages_after']}"
        )

        # 5. SATELLITE TABLES
        print("Step 5: Migrating satellite tables ...")

        def media_caption_transform(
            old_mid: int, vals: list, cidx: dict[str, int]
        ) -> None:
            if overlap_tag and old_mid in tagged_msg_ids and "media_caption" in cidx:
                cap = vals[cidx["media_caption"]]
                if cap is not None and cap != "" and not cap.startswith(overlap_tag):
                    vals[cidx["media_caption"]] = overlap_tag + cap

        stats["satellites"]["message_media"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_media",
            msg_map,
            chat_map=chat_map,
            file_path_col="file_path",
            media_prefix_map=media_prefix_map,
            media_counter=media_counter,
            extra_transform=media_caption_transform,
        )
        stats["satellites"]["message_quoted"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_quoted",
            msg_map,
            chat_map=chat_map,
            jid_map_ids=jid_map_ids,
            chat_cols=("chat_row_id", "parent_message_chat_row_id"),
            jid_cols=("sender_jid_row_id",),
        )
        stats["satellites"]["message_quoted_media"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_quoted_media",
            msg_map,
            file_path_col="file_path",
            media_prefix_map=media_prefix_map,
            media_counter=media_counter,
        )
        for tbl in (
            "message_quoted_text",
            "message_quoted_location",
            "message_quoted_ui_elements",
            "message_quoted_call_log",
            "message_template_quoted",
        ):
            stats["satellites"][tbl] = migrate_simple_msg_table(
                s_conn, m_conn, tbl, msg_map
            )
        stats["satellites"]["message_quoted_mentions"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_quoted_mentions",
            msg_map,
            jid_map_ids=jid_map_ids,
            exclude_pk=True,
            jid_cols=("jid_row_id",),
        )
        stats["satellites"]["message_quoted_vcard"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_quoted_vcard",
            msg_map,
            exclude_pk=True,
        )

        simple_1to1_tables = (
            "message_thumbnail",
            "audio_data",
            "message_streaming_sidecar",
            "message_view_once_media",
            "message_inline_video_metadata",
            "message_media_ai_provenance",
            "message_album",
            "message_text",
            "message_edit_info",
            "message_forwarded",
            "message_ephemeral",
            "message_ephemeral_setting",
            "message_ephemeral_sync_response",
            "message_privacy_state",
            "message_external_ad_content",
            "message_biz_context_info",
            "message_template",
            "messages_hydrated_four_row_template",
            "template_messages_metadata",
            "message_ui_elements_reply",
            "message_question",
            "question_reply_quoted_message",
            "payment_link_metadata",
            "data_sharing_disclosure_metadata",
            "experience_id",
            "group_history_metadata",
            "message_structure_analysis_result",
            "ai_rich_response_message_core_info",
            "bot_message_sharing_info",
            "bot_plugin_metadata",
            "message_secret",
            "message_send_count",
            "mms_thumbnail_metadata",
        )
        for tbl in simple_1to1_tables:
            stats["satellites"][tbl] = migrate_simple_msg_table(
                s_conn, m_conn, tbl, msg_map
            )

        stats["satellites"]["sticker_audio_media"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "sticker_audio_media",
            msg_map,
            file_path_col="file_path",
            media_prefix_map=media_prefix_map,
            media_counter=media_counter,
        )
        for tbl in ("message_location", "message_event"):
            stats["satellites"][tbl] = migrate_simple_msg_table(
                s_conn,
                m_conn,
                tbl,
                msg_map,
                chat_map=chat_map,
            )
        stats["satellites"]["message_link"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_link",
            msg_map,
            chat_map=chat_map,
            exclude_pk=True,
        )
        stats["satellites"]["message_mentions"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_mentions",
            msg_map,
            jid_map_ids=jid_map_ids,
            exclude_pk=True,
            jid_cols=("jid_row_id",),
        )
        stats["satellites"]["message_details"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_details",
            msg_map,
            jid_map_ids=jid_map_ids,
            jid_cols=("author_device_jid",),
        )
        stats["satellites"]["message_revoked"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_revoked",
            msg_map,
            jid_map_ids=jid_map_ids,
            jid_cols=("admin_jid_row_id",),
        )
        stats["satellites"]["forwarded_newsletter_message_info"] = (
            migrate_simple_msg_table(
                s_conn,
                m_conn,
                "forwarded_newsletter_message_info",
                msg_map,
                jid_map_ids=jid_map_ids,
                jid_cols=("newsletter_jid_row_id",),
            )
        )
        stats["satellites"]["business_message_forward_info"] = (
            migrate_simple_msg_table(
                s_conn,
                m_conn,
                "business_message_forward_info",
                msg_map,
                jid_map_ids=jid_map_ids,
                jid_cols=("business_owner_jid_row_id",),
            )
        )
        stats["satellites"]["message_product"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_product",
            msg_map,
            jid_map_ids=jid_map_ids,
            jid_cols=("business_owner_jid",),
        )
        stats["satellites"]["message_group_invite"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_group_invite",
            msg_map,
            jid_map_ids=jid_map_ids,
            jid_cols=("group_jid_row_id", "admin_jid_row_id"),
        )
        stats["satellites"]["bot_message_info"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "bot_message_info",
            msg_map,
            jid_map_ids=jid_map_ids,
            jid_cols=("invoker_jid_row_id", "bot_jid_row_id"),
        )
        stats["satellites"]["status_message_info"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "status_message_info",
            msg_map,
            msg_cols=("message_row_id", "original_status_message_row_id"),
        )
        for tbl in (
            "transcription_segment",
            "media_processed_video",
            "message_span_indices",
            "message_template_button",
            "message_ui_elements",
            "mms_metadata",
            "url_tracking_map_element",
        ):
            stats["satellites"][tbl] = migrate_simple_msg_table(
                s_conn,
                m_conn,
                tbl,
                msg_map,
                exclude_pk=True,
            )

        stats["satellites"]["message_association"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_association",
            msg_map,
            exclude_pk=True,
            msg_cols=("child_message_row_id", "parent_message_row_id"),
            primary_msg_col="child_message_row_id",
            require_all_msg_cols=True,
        )
        stats["satellites"]["message_comment"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_comment",
            msg_map,
            exclude_pk=True,
            msg_cols=("parent_message_row_id", "message_row_id"),
            primary_msg_col="message_row_id",
            require_all_msg_cols=True,
        )
        stats["satellites"]["message_comment_parent"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_comment_parent",
            msg_map,
            chat_map=chat_map,
            msg_cols=("message_row_id", "last_comment_message_row_id"),
        )

        # message_system & children
        for tbl, jcols, mcols, req_all in (
            ("message_system", (), ("message_row_id",), False),
            ("message_system_block_contact", (), ("message_row_id",), False),
            ("message_system_business_state", (), ("message_row_id",), False),
            (
                "message_system_chat_participant",
                ("user_jid_row_id",),
                ("message_row_id",),
                False,
            ),
            (
                "message_system_event_updates",
                (),
                ("message_row_id", "event_message_row_id"),
                True,
            ),
            ("message_system_group", (), ("message_row_id",), False),
            ("message_system_group_with_parent", (), ("message_row_id",), False),
            (
                "message_system_initial_privacy_provider",
                (),
                ("message_row_id",),
                False,
            ),
            (
                "message_system_number_change",
                ("old_jid_row_id", "new_jid_row_id"),
                ("message_row_id",),
                False,
            ),
            ("message_system_photo_change", (), ("message_row_id",), False),
            ("message_system_value_change", (), ("message_row_id",), False),
            (
                "message_system_with_group_nodes",
                ("group_jid_row_id",),
                ("message_row_id",),
                False,
            ),
        ):
            stats["satellites"][tbl] = migrate_simple_msg_table(
                s_conn,
                m_conn,
                tbl,
                msg_map,
                jid_map_ids=jid_map_ids,
                jid_cols=jcols,
                msg_cols=mcols,
                require_all_msg_cols=req_all,
            )

        # Chained IDs: message_vcard -> message_vcard_jid
        vcard_map, cnt = migrate_chained_table(
            s_conn,
            m_conn,
            "message_vcard",
            "_id",
            lambda v, ci: v[ci["message_row_id"]] in msg_map,
            lambda _old, v, ci: (
                v.__setitem__(ci["message_row_id"], msg_map[v[ci["message_row_id"]]])
                is None
            ),
        )
        stats["satellites"]["message_vcard"] = cnt

        if table_exists(s_conn, "message_vcard_jid") and table_exists(
            m_conn, "message_vcard_jid"
        ):
            vc_cols = common_cols(
                s_conn, m_conn, "message_vcard_jid", exclude={"_id"}
            )
            vc_idx = {c: i for i, c in enumerate(vc_cols)}
            vc_rows = []
            if {"vcard_row_id", "message_row_id", "vcard_jid_row_id"} <= set(vc_cols):
                for r in s_conn.execute(
                    f'SELECT {", ".join(vc_cols)} FROM message_vcard_jid'
                ):
                    vals = list(r)
                    old_v = vals[vc_idx["vcard_row_id"]]
                    old_m = vals[vc_idx["message_row_id"]]
                    old_j = vals[vc_idx["vcard_jid_row_id"]]
                    if old_v in vcard_map and old_m in msg_map:
                        vals[vc_idx["vcard_row_id"]] = vcard_map[old_v]
                        vals[vc_idx["message_row_id"]] = msg_map[old_m]
                        if old_j is not None and old_j in jid_map_ids:
                            vals[vc_idx["vcard_jid_row_id"]] = jid_map_ids[old_j]
                        vc_rows.append(tuple(vals))
                if vc_rows:
                    batched_executemany(
                        m_conn,
                        f'INSERT OR IGNORE INTO message_vcard_jid ({", ".join(vc_cols)}) VALUES ({", ".join("?" for _ in vc_cols)})',
                        vc_rows,
                    )
            stats["satellites"]["message_vcard_jid"] = len(vc_rows)

        # message_media_interactive_annotation -> embedded_music, vertex
        def tx_annot(_old, v, ci):
            v[ci["message_row_id"]] = msg_map[v[ci["message_row_id"]]]
            if (
                "newsletter_jid_row_id" in ci
                and v[ci["newsletter_jid_row_id"]] in jid_map_ids
            ):
                v[ci["newsletter_jid_row_id"]] = jid_map_ids[
                    v[ci["newsletter_jid_row_id"]]
                ]
            if (
                "child_message_row_id" in ci
                and v[ci["child_message_row_id"]] is not None
            ):
                v[ci["child_message_row_id"]] = msg_map.get(
                    v[ci["child_message_row_id"]]
                )
            return True

        annot_map, cnt = migrate_chained_table(
            s_conn,
            m_conn,
            "message_media_interactive_annotation",
            "_id",
            lambda v, ci: v[ci["message_row_id"]] in msg_map,
            tx_annot,
        )
        stats["satellites"]["message_media_interactive_annotation"] = cnt

        for tbl, excl_pk in (
            ("message_media_interactive_annotation_embedded_music", False),
            ("message_media_interactive_annotation_vertex", True),
        ):
            stats["satellites"][tbl] = migrate_simple_msg_table(
                s_conn,
                m_conn,
                tbl,
                annot_map,
                exclude_pk=excl_pk,
                msg_cols=("message_media_interactive_annotation_row_id",),
                primary_msg_col="message_media_interactive_annotation_row_id",
            )

        # message_poll -> message_poll_option -> poll_name_hash_history
        stats["satellites"]["message_poll"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_poll",
            msg_map,
        )

        def tx_poll_opt(_old, v, ci):
            v[ci["message_row_id"]] = msg_map[v[ci["message_row_id"]]]
            if (
                "contributor_jid_row_id" in ci
                and v[ci["contributor_jid_row_id"]] in jid_map_ids
            ):
                v[ci["contributor_jid_row_id"]] = jid_map_ids[
                    v[ci["contributor_jid_row_id"]]
                ]
            if (
                "add_option_message_row_id" in ci
                and v[ci["add_option_message_row_id"]] is not None
            ):
                v[ci["add_option_message_row_id"]] = msg_map.get(
                    v[ci["add_option_message_row_id"]]
                )
            return True

        poll_opt_map, cnt = migrate_chained_table(
            s_conn,
            m_conn,
            "message_poll_option",
            "_id",
            lambda v, ci: v[ci["message_row_id"]] in msg_map,
            tx_poll_opt,
        )
        stats["satellites"]["message_poll_option"] = cnt
        stats["satellites"]["poll_name_hash_history"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "poll_name_hash_history",
            msg_map,
            exclude_pk=True,
            msg_cols=("poll_message_row_id",),
            primary_msg_col="poll_message_row_id",
        )

        # message_add_on -> children
        addon_map: dict[int, int] = {}
        if table_exists(s_conn, "message_add_on") and table_exists(
            m_conn, "message_add_on"
        ):
            existing_addon_keys = set(
                m_conn.execute(
                    "SELECT chat_row_id, from_me, key_id, sender_jid_row_id FROM message_add_on"
                )
            )

            def tx_addon(_old, v, ci):
                new_cid = chat_map.get(v[ci["chat_row_id"]])
                if new_cid is None:
                    return False
                v[ci["chat_row_id"]] = new_cid
                v[ci["parent_message_row_id"]] = msg_map[
                    v[ci["parent_message_row_id"]]
                ]
                if (
                    v[ci["sender_jid_row_id"]] is not None
                    and v[ci["sender_jid_row_id"]] > 0
                ):
                    v[ci["sender_jid_row_id"]] = jid_map_ids.get(
                        v[ci["sender_jid_row_id"]], v[ci["sender_jid_row_id"]]
                    )
                k = (
                    new_cid,
                    v[ci["from_me"]],
                    v[ci["key_id"]],
                    v[ci["sender_jid_row_id"]],
                )
                if k in existing_addon_keys:
                    return False
                existing_addon_keys.add(k)
                return True

            addon_map, cnt = migrate_chained_table(
                s_conn,
                m_conn,
                "message_add_on",
                "_id",
                lambda v, ci: v[ci["parent_message_row_id"]] in msg_map
                and v[ci["chat_row_id"]] in chat_map,
                tx_addon,
            )
            stats["satellites"]["message_add_on"] = cnt

        for tbl, excl_pk, jcols in (
            ("message_add_on_reaction", False, ()),
            ("message_add_on_poll_vote", False, ()),
            ("message_add_on_event_response", False, ()),
            ("message_add_on_keep_in_chat", False, ("actor_device_jid_row_id",)),
            ("message_add_on_pin_in_chat", False, ()),
        ):
            stats["satellites"][tbl] = migrate_simple_msg_table(
                s_conn,
                m_conn,
                tbl,
                addon_map,
                jid_map_ids=jid_map_ids,
                exclude_pk=excl_pk,
                jid_cols=jcols,
                msg_cols=("message_add_on_row_id",),
                primary_msg_col="message_add_on_row_id",
            )

        # message_add_on_poll_vote_selected_option (also remap message_poll_option_id)
        def tx_pv_opt(_old_aid, v, ci):
            if (
                "message_poll_option_id" in ci
                and v[ci["message_poll_option_id"]] in poll_opt_map
            ):
                v[ci["message_poll_option_id"]] = poll_opt_map[
                    v[ci["message_poll_option_id"]]
                ]

        stats["satellites"]["message_add_on_poll_vote_selected_option"] = (
            migrate_simple_msg_table(
                s_conn,
                m_conn,
                "message_add_on_poll_vote_selected_option",
                addon_map,
                exclude_pk=True,
                msg_cols=("message_add_on_row_id",),
                primary_msg_col="message_add_on_row_id",
                extra_transform=tx_pv_opt,
            )
        )

        # message_add_on_receipt_device (PK is receipt_device_id)
        if table_exists(s_conn, "message_add_on_receipt_device") and table_exists(
            m_conn, "message_add_on_receipt_device"
        ):
            rd_cols = common_cols(
                s_conn,
                m_conn,
                "message_add_on_receipt_device",
                exclude={"receipt_device_id"},
            )
            rd_idx = {c: i for i, c in enumerate(rd_cols)}
            rd_rows = []
            if {"message_add_on_row_id", "receipt_device_jid_row_id"} <= set(rd_cols):
                for r in s_conn.execute(
                    f'SELECT {", ".join(rd_cols)} FROM message_add_on_receipt_device'
                ):
                    vals = list(r)
                    old_aid = vals[rd_idx["message_add_on_row_id"]]
                    if old_aid not in addon_map:
                        continue
                    vals[rd_idx["message_add_on_row_id"]] = addon_map[old_aid]
                    old_dj = vals[rd_idx["receipt_device_jid_row_id"]]
                    if old_dj in jid_map_ids:
                        vals[rd_idx["receipt_device_jid_row_id"]] = jid_map_ids[old_dj]
                    rd_rows.append(tuple(vals))
                if rd_rows:
                    batched_executemany(
                        m_conn,
                        f'INSERT OR IGNORE INTO message_add_on_receipt_device ({", ".join(rd_cols)}) VALUES ({", ".join("?" for _ in rd_cols)})',
                        rd_rows,
                    )
            stats["satellites"]["message_add_on_receipt_device"] = len(rd_rows)

        # call_log -> call_log_participant_v2, message_call_log, missed_call_logs
        call_log_map: dict[int, int] = {}
        if table_exists(s_conn, "call_log") and table_exists(m_conn, "call_log"):
            existing_call_keys = set(
                m_conn.execute(
                    "SELECT jid_row_id, from_me, call_id, transaction_id FROM call_log"
                )
            )
            cl_cols = common_cols(s_conn, m_conn, "call_log", exclude={"_id"})
            cl_idx = {c: i for i, c in enumerate(cl_cols)}
            next_cl_id = (
                m_conn.execute("SELECT COALESCE(MAX(_id), 0) FROM call_log").fetchone()[
                    0
                ]
                + 1
            )
            cl_rows: list[tuple] = []
            for row in s_conn.execute(
                f'SELECT _id, {", ".join(cl_cols)} FROM call_log ORDER BY _id ASC'
            ):
                old_clid = row[0]
                vals = list(row[1:])
                for jc in (
                    "jid_row_id",
                    "group_jid_row_id",
                    "call_creator_device_jid_row_id",
                ):
                    if (
                        jc in cl_idx
                        and vals[cl_idx[jc]] is not None
                        and vals[cl_idx[jc]] > 0
                    ):
                        vals[cl_idx[jc]] = jid_map_ids.get(
                            vals[cl_idx[jc]], vals[cl_idx[jc]]
                        )
                k = (
                    vals[cl_idx["jid_row_id"]],
                    vals[cl_idx["from_me"]],
                    vals[cl_idx["call_id"]],
                    vals[cl_idx["transaction_id"]],
                )
                if k in existing_call_keys:
                    existing_id = m_conn.execute(
                        "SELECT _id FROM call_log WHERE jid_row_id=? AND from_me=? AND call_id=? AND transaction_id=?",
                        k,
                    ).fetchone()
                    if existing_id:
                        call_log_map[old_clid] = existing_id[0]
                    continue
                existing_call_keys.add(k)
                new_clid = next_cl_id
                next_cl_id += 1
                call_log_map[old_clid] = new_clid
                cl_rows.append(tuple([new_clid] + vals))
            if cl_rows:
                batched_executemany(
                    m_conn,
                    f'INSERT OR IGNORE INTO call_log (_id, {", ".join(cl_cols)}) VALUES (?, {", ".join("?" for _ in cl_cols)})',
                    cl_rows,
                )
                update_sqlite_sequence(m_conn, "call_log")
            stats["satellites"]["call_log"] = len(cl_rows)

        stats["satellites"]["call_log_participant_v2"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "call_log_participant_v2",
            call_log_map,
            jid_map_ids=jid_map_ids,
            exclude_pk=True,
            jid_cols=("jid_row_id",),
            msg_cols=("call_log_row_id",),
            primary_msg_col="call_log_row_id",
        )

        def tx_mcl(_old_mid, v, ci):
            if (
                "call_log_row_id" in ci
                and v[ci["call_log_row_id"]] in call_log_map
            ):
                v[ci["call_log_row_id"]] = call_log_map[v[ci["call_log_row_id"]]]

        stats["satellites"]["message_call_log"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "message_call_log",
            msg_map,
            extra_transform=tx_mcl,
        )
        stats["satellites"]["missed_call_logs"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "missed_call_logs",
            msg_map,
            jid_map_ids=jid_map_ids,
            exclude_pk=True,
            jid_cols=("group_jid_row_id",),
        )

        # thread_id -> thread_messages -> message.view_replies_thread_id
        thread_map: dict[int, int] = {}
        if table_exists(s_conn, "thread_id") and table_exists(m_conn, "thread_id"):
            existing_threads = {}
            for tid, cid, fm, kid, sj, tt in m_conn.execute(
                "SELECT _id, chat_row_id, from_me, key_id, sender_jid_row_id, thread_type FROM thread_id"
            ):
                existing_threads[(cid, fm, kid, sj, tt)] = tid
            th_cols = common_cols(s_conn, m_conn, "thread_id", exclude={"_id"})
            th_idx = {c: i for i, c in enumerate(th_cols)}
            next_th_id = (
                m_conn.execute(
                    "SELECT COALESCE(MAX(_id), 0) FROM thread_id"
                ).fetchone()[0]
                + 1
            )
            th_rows: list[tuple] = []
            for row in s_conn.execute(
                f'SELECT _id, {", ".join(th_cols)} FROM thread_id ORDER BY _id ASC'
            ):
                old_tid = row[0]
                vals = list(row[1:])
                old_cid = vals[th_idx["chat_row_id"]]
                if old_cid not in chat_map:
                    continue
                new_cid = chat_map[old_cid]
                vals[th_idx["chat_row_id"]] = new_cid
                old_sj = vals[th_idx["sender_jid_row_id"]]
                if old_sj is not None and old_sj > 0:
                    vals[th_idx["sender_jid_row_id"]] = jid_map_ids.get(old_sj, old_sj)
                k = (
                    new_cid,
                    vals[th_idx["from_me"]],
                    vals[th_idx["key_id"]],
                    vals[th_idx["sender_jid_row_id"]],
                    vals[th_idx["thread_type"]],
                )
                if k in existing_threads:
                    thread_map[old_tid] = existing_threads[k]
                    continue
                new_tid = next_th_id
                next_th_id += 1
                existing_threads[k] = new_tid
                thread_map[old_tid] = new_tid
                th_rows.append(tuple([new_tid] + vals))
            if th_rows:
                batched_executemany(
                    m_conn,
                    f'INSERT OR IGNORE INTO thread_id (_id, {", ".join(th_cols)}) VALUES (?, {", ".join("?" for _ in th_cols)})',
                    th_rows,
                )
                update_sqlite_sequence(m_conn, "thread_id")
            stats["satellites"]["thread_id"] = len(th_rows)

        if table_exists(s_conn, "thread_messages") and table_exists(
            m_conn, "thread_messages"
        ):
            tm_rows = []
            for old_tid, old_mid in s_conn.execute(
                "SELECT thread_id, message_row_id FROM thread_messages"
            ):
                if old_tid in thread_map and old_mid in msg_map:
                    tm_rows.append((thread_map[old_tid], msg_map[old_mid]))
            if tm_rows:
                batched_executemany(
                    m_conn,
                    "INSERT OR IGNORE INTO thread_messages (thread_id, message_row_id) VALUES (?, ?)",
                    tm_rows,
                )
            stats["satellites"]["thread_messages"] = len(tm_rows)

        # Restore view_replies_thread_id on imported messages where thread_id mapped
        if "view_replies_thread_id" in msg_cidx and thread_map:
            vrt_updates = []
            for old_mid, old_vrt in s_conn.execute(
                "SELECT _id, view_replies_thread_id FROM message WHERE view_replies_thread_id IS NOT NULL"
            ):
                if old_mid in msg_map and old_vrt in thread_map:
                    vrt_updates.append((thread_map[old_vrt], msg_map[old_mid]))
            if vrt_updates:
                batched_executemany(
                    m_conn,
                    "UPDATE message SET view_replies_thread_id = ? WHERE _id = ?",
                    vrt_updates,
                )

        # Receipts
        stats["satellites"]["receipt_user"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "receipt_user",
            msg_map,
            jid_map_ids=jid_map_ids,
            exclude_pk=True,
            jid_cols=("receipt_user_jid_row_id",),
        )
        stats["satellites"]["played_self_receipt"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "played_self_receipt",
            msg_map,
            jid_map_ids=jid_map_ids,
            jid_cols=("to_jid_row_id", "participant_jid_row_id"),
        )
        # receipt_device (streamed in batches of 50,000 for memory efficiency)
        if table_exists(s_conn, "receipt_device") and table_exists(
            m_conn, "receipt_device"
        ):
            rd2_cols = common_cols(
                s_conn, m_conn, "receipt_device", exclude={"_id"}
            )
            rd2_idx = {c: i for i, c in enumerate(rd2_cols)}
            if {"message_row_id", "receipt_device_jid_row_id"} <= set(rd2_cols):
                rd2_ins_sql = (
                    f'INSERT OR IGNORE INTO receipt_device ({", ".join(rd2_cols)}) '
                    f'VALUES ({", ".join("?" for _ in rd2_cols)})'
                )
                rd2_buf: list[tuple] = []
                rd2_total = 0
                for r in s_conn.execute(
                    f'SELECT {", ".join(rd2_cols)} FROM receipt_device'
                ):
                    old_mid = r[rd2_idx["message_row_id"]]
                    if old_mid not in msg_map:
                        continue
                    vals = list(r)
                    vals[rd2_idx["message_row_id"]] = msg_map[old_mid]
                    old_dj = vals[rd2_idx["receipt_device_jid_row_id"]]
                    if old_dj in jid_map_ids:
                        vals[rd2_idx["receipt_device_jid_row_id"]] = jid_map_ids[
                            old_dj
                        ]
                    rd2_buf.append(tuple(vals))
                    if len(rd2_buf) >= 50000:
                        m_conn.executemany(rd2_ins_sql, rd2_buf)
                        rd2_total += len(rd2_buf)
                        rd2_buf.clear()
                if rd2_buf:
                    m_conn.executemany(rd2_ins_sql, rd2_buf)
                    rd2_total += len(rd2_buf)
                stats["satellites"]["receipt_device"] = rd2_total

        # Group participants & chat metadata
        for tbl in ("group_participant_user", "group_past_participant_user"):
            if not table_exists(s_conn, tbl) or not table_exists(m_conn, tbl):
                continue
            cols = common_cols(s_conn, m_conn, tbl, exclude={"_id"})
            cidx = {c: i for i, c in enumerate(cols)}
            if {"group_jid_row_id", "user_jid_row_id"} <= set(cols):
                rows_ins = []
                for r in s_conn.execute(f'SELECT {", ".join(cols)} FROM "{tbl}"'):
                    vals = list(r)
                    gj, uj = vals[cidx["group_jid_row_id"]], vals[cidx["user_jid_row_id"]]
                    if gj in jid_map_ids and uj in jid_map_ids:
                        vals[cidx["group_jid_row_id"]] = jid_map_ids[gj]
                        vals[cidx["user_jid_row_id"]] = jid_map_ids[uj]
                        rows_ins.append(tuple(vals))
                if rows_ins:
                    batched_executemany(
                        m_conn,
                        f'INSERT OR IGNORE INTO "{tbl}" ({", ".join(cols)}) VALUES ({", ".join("?" for _ in cols)})',
                        rows_ins,
                    )
                stats["satellites"][tbl] = len(rows_ins)

        for tbl in ("community_chat", "chat_ephemeral"):
            if not table_exists(s_conn, tbl) or not table_exists(m_conn, tbl):
                continue
            cols = common_cols(s_conn, m_conn, tbl)
            cidx = {c: i for i, c in enumerate(cols)}
            if "chat_row_id" in cidx:
                rows_ins = []
                for r in s_conn.execute(f'SELECT {", ".join(cols)} FROM "{tbl}"'):
                    old_cid = r[cidx["chat_row_id"]]
                    if old_cid in chat_map:
                        vals = list(r)
                        vals[cidx["chat_row_id"]] = chat_map[old_cid]
                        rows_ins.append(tuple(vals))
                if rows_ins:
                    batched_executemany(
                        m_conn,
                        f'INSERT OR IGNORE INTO "{tbl}" ({", ".join(cols)}) VALUES ({", ".join("?" for _ in cols)})',
                        rows_ins,
                    )
                stats["satellites"][tbl] = len(rows_ins)

        # Newsletters
        if table_exists(s_conn, "newsletter") and table_exists(m_conn, "newsletter"):
            nl_cols = common_cols(s_conn, m_conn, "newsletter")
            nl_idx = {c: i for i, c in enumerate(nl_cols)}
            if "chat_row_id" in nl_idx:
                nl_rows = []
                for r in s_conn.execute(f'SELECT {", ".join(nl_cols)} FROM newsletter'):
                    if r[nl_idx["chat_row_id"]] in chat_map:
                        vals = list(r)
                        vals[nl_idx["chat_row_id"]] = chat_map[
                            vals[nl_idx["chat_row_id"]]
                        ]
                        nl_rows.append(tuple(vals))
                if nl_rows:
                    batched_executemany(
                        m_conn,
                        f'INSERT OR IGNORE INTO newsletter ({", ".join(nl_cols)}) VALUES ({", ".join("?" for _ in nl_cols)})',
                        nl_rows,
                    )
                stats["satellites"]["newsletter"] = len(nl_rows)

        stats["satellites"]["newsletter_message"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "newsletter_message",
            msg_map,
            chat_map=chat_map,
        )
        stats["satellites"]["newsletter_message_reaction"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "newsletter_message_reaction",
            msg_map,
            exclude_pk=True,
        )
        stats["satellites"]["newsletter_pinned_message"] = migrate_simple_msg_table(
            s_conn,
            m_conn,
            "newsletter_pinned_message",
            msg_map,
            chat_map=chat_map,
        )

        # Media caches
        if table_exists(s_conn, "media_hash_thumbnail") and table_exists(
            m_conn, "media_hash_thumbnail"
        ):
            mht_cols = common_cols(s_conn, m_conn, "media_hash_thumbnail")
            if mht_cols:
                mht_rows = [
                    tuple(r)
                    for r in s_conn.execute(
                        f'SELECT {", ".join(mht_cols)} FROM media_hash_thumbnail'
                    )
                ]
                if mht_rows:
                    batched_executemany(
                        m_conn,
                        f'INSERT OR IGNORE INTO media_hash_thumbnail ({", ".join(mht_cols)}) VALUES ({", ".join("?" for _ in mht_cols)})',
                        mht_rows,
                    )
                stats["satellites"]["media_hash_thumbnail"] = len(mht_rows)

        if table_exists(s_conn, "media_refs") and table_exists(m_conn, "media_refs"):
            mr_cols = common_cols(s_conn, m_conn, "media_refs", exclude={"_id"})
            if "path" in mr_cols:
                mr_pidx = mr_cols.index("path")
                mr_rows = []
                for r in s_conn.execute(f'SELECT {", ".join(mr_cols)} FROM media_refs'):
                    vals = list(r)
                    vals[mr_pidx] = normalize_media_path(
                        vals[mr_pidx], media_prefix_map, media_counter
                    )
                    mr_rows.append(tuple(vals))
                if mr_rows:
                    batched_executemany(
                        m_conn,
                        f'INSERT OR IGNORE INTO media_refs ({", ".join(mr_cols)}) VALUES ({", ".join("?" for _ in mr_cols)})',
                        mr_rows,
                    )
                stats["satellites"]["media_refs"] = len(mr_rows)

        stats["media_paths_normalized"] = media_counter["normalized"]

        # 6. CHRONOLOGICAL SORT_ID REORDERING & CHAT POINTER UPDATES
        print("Step 6: Recomputing global chronological sort_id and chat pointers ...")
        m_conn.execute("UPDATE message SET sort_id = 0 WHERE _id = 1")
        sort_updates: list[tuple[int, int]] = []
        seq = 2
        for (mid,) in m_conn.execute(
            "SELECT _id FROM message WHERE _id > 1 ORDER BY COALESCE(timestamp, 0) ASC, _id ASC"
        ):
            sort_updates.append((seq, mid))
            seq += 1
        batched_executemany(
            m_conn, "UPDATE message SET sort_id = ? WHERE _id = ?", sort_updates
        )

        # Map msg_id -> (sort_id, chat_row_id, timestamp) for pointer resolution
        msg_sort_map: dict[int, tuple[int, int, int | None]] = {}
        chat_latest: dict[int, tuple[int, int, int]] = {}  # cid -> (msg_id, sort_id, ts)
        for mid, cid, sid, ts in m_conn.execute(
            "SELECT _id, chat_row_id, sort_id, timestamp FROM message WHERE _id > 1 AND chat_row_id > 0 ORDER BY sort_id ASC"
        ):
            msg_sort_map[mid] = (sid, cid, ts)
            chat_latest[cid] = (mid, sid, ts or 0)

        chat_updates: list[tuple] = []
        lrm_col = (
            "last_read_message_row_id"
            if "last_read_message_row_id" in m_chat_cols
            else "NULL"
        )
        lrr_col = (
            "last_read_receipt_sent_message_row_id"
            if "last_read_receipt_sent_message_row_id" in m_chat_cols
            else "NULL"
        )
        unseen_col = (
            "unseen_message_count" if "unseen_message_count" in m_chat_cols else "0"
        )

        for (
            cid,
            last_read_id,
            last_receipt_id,
            unseen_cnt,
        ) in m_conn.execute(
            f"SELECT _id, {lrm_col}, {lrr_col}, {unseen_col} FROM chat"
        ):
            if cid not in chat_latest:
                continue
            last_mid, last_sid, last_ts = chat_latest[cid]

            if (
                last_read_id
                and last_read_id in msg_sort_map
                and msg_sort_map[last_read_id][1] == cid
            ):
                if unseen_cnt == 0:
                    new_lrm_id, new_lrm_sort = last_mid, last_sid
                else:
                    new_lrm_id, new_lrm_sort = (
                        last_read_id,
                        msg_sort_map[last_read_id][0],
                    )
            else:
                new_lrm_id, new_lrm_sort = last_mid, last_sid

            if (
                last_receipt_id
                and last_receipt_id in msg_sort_map
                and msg_sort_map[last_receipt_id][1] == cid
            ):
                new_lrr_id, new_lrr_sort = (
                    last_receipt_id,
                    msg_sort_map[last_receipt_id][0],
                )
            else:
                new_lrr_id, new_lrr_sort = last_mid, last_sid

            chat_updates.append(
                (
                    last_mid,
                    last_sid,
                    last_mid,
                    last_sid,
                    last_ts,
                    new_lrm_id,
                    new_lrm_sort,
                    new_lrr_id,
                    new_lrr_sort,
                    cid,
                )
            )

        pointer_set_pairs = [
            ("last_message_row_id", 0),
            ("last_message_sort_id", 1),
            ("display_message_row_id", 2),
            ("display_message_sort_id", 3),
            ("sort_timestamp", 4),
            ("last_read_message_row_id", 5),
            ("last_read_message_sort_id", 6),
            ("last_read_receipt_sent_message_row_id", 7),
            ("last_read_receipt_sent_message_sort_id", 8),
        ]
        active_pointer_pairs = [
            (col, idx) for col, idx in pointer_set_pairs if col in m_chat_cols
        ]
        if active_pointer_pairs and chat_updates:
            set_clause = ", ".join(f"{col} = ?" for col, _ in active_pointer_pairs)
            projected_updates = [
                tuple(row[idx] for _, idx in active_pointer_pairs) + (row[9],)
                for row in chat_updates
            ]
            batched_executemany(
                m_conn,
                f"UPDATE chat SET {set_clause} WHERE _id = ?",
                projected_updates,
            )
        stats["chats_pointers_updated"] = len(chat_updates)

        # 7. FTS4 POPULATION, TRIGGER RESTORATION & OPTIMIZE
        print("Step 7: Populating FTS4 indexes, restoring triggers, and optimizing ...")
        fts_rows_inserted = 0
        if table_exists(s_conn, "message_ftsv2") and table_exists(
            m_conn, "message_ftsv2"
        ):
            fts_rows: list[tuple] = []
            seen_fts_docids: set[int] = set()
            for old_docid, content, fts_jid, fts_ns in s_conn.execute(
                "SELECT docid, content, fts_jid, fts_namespace FROM message_ftsv2"
            ):
                if old_docid not in msg_map:
                    continue
                new_docid = msg_map[old_docid]
                old_cid = msg_to_old_chat[old_docid]
                new_cid = chat_map[old_cid]
                new_chat_jid = merged_chat_jid_id[new_cid]
                old_jset = source_chat_old_jids.get(old_cid, set())

                new_content = content
                if (
                    overlap_tag
                    and fts_tag_prefix
                    and old_docid in tagged_msg_ids
                    and new_content is not None
                ):
                    if not new_content.startswith(f"{fts_tag_prefix} "):
                        new_content = f"{fts_tag_prefix} {new_content}"
                new_fts_jid = remap_fts_jid(
                    fts_jid, old_jset, new_chat_jid, jid_map_ids
                )
                fts_rows.append((new_docid, new_content, new_fts_jid, fts_ns))
                seen_fts_docids.add(new_docid)

            for old_mid, txt, fts_jid_str in tagged_fallback_fts:
                new_docid = msg_map[old_mid]
                if new_docid not in seen_fts_docids:
                    fts_rows.append((new_docid, txt.lower(), fts_jid_str, ""))
                    seen_fts_docids.add(new_docid)

            if fts_rows:
                batched_executemany(
                    m_conn,
                    "INSERT OR REPLACE INTO message_ftsv2 (docid, content, fts_jid, fts_namespace) VALUES (?, ?, ?, ?)",
                    fts_rows,
                )
            fts_rows_inserted = len(fts_rows)
        stats["fts_rows_inserted"] = fts_rows_inserted

        nl_fts_rows_inserted = 0
        if table_exists(s_conn, "message_newsletter_fts") and table_exists(
            m_conn, "message_newsletter_fts"
        ):
            nl_fts_rows: list[tuple] = []
            for old_docid, content, fts_jid, fts_ns in s_conn.execute(
                "SELECT docid, content, fts_jid, fts_namespace FROM message_newsletter_fts"
            ):
                if old_docid not in msg_map:
                    continue
                new_docid = msg_map[old_docid]
                old_cid = msg_to_old_chat[old_docid]
                new_cid = chat_map[old_cid]
                new_chat_jid = merged_chat_jid_id[new_cid]
                old_jset = source_chat_old_jids.get(old_cid, set())
                new_fts_jid = remap_fts_jid(
                    fts_jid, old_jset, new_chat_jid, jid_map_ids
                )
                nl_fts_rows.append((new_docid, content, new_fts_jid, fts_ns))
            if nl_fts_rows:
                batched_executemany(
                    m_conn,
                    "INSERT OR REPLACE INTO message_newsletter_fts (docid, content, fts_jid, fts_namespace) VALUES (?, ?, ?, ?)",
                    nl_fts_rows,
                )
            nl_fts_rows_inserted = len(nl_fts_rows)
        stats["newsletter_fts_rows_inserted"] = nl_fts_rows_inserted

        # Recreate all saved triggers before FTS4 optimize/integrity-check and PRAGMA integrity_check
        for _trg_name, trg_sql in saved_triggers:
            m_conn.execute(trg_sql)

        if table_exists(m_conn, "message_ftsv2"):
            m_conn.execute(
                "INSERT INTO message_ftsv2(message_ftsv2) VALUES('optimize');"
            )
            m_conn.execute(
                "INSERT INTO message_ftsv2(message_ftsv2) VALUES('integrity-check');"
            )
        if table_exists(m_conn, "message_newsletter_fts"):
            m_conn.execute(
                "INSERT INTO message_newsletter_fts(message_newsletter_fts) VALUES('optimize');"
            )
            m_conn.execute(
                "INSERT INTO message_newsletter_fts(message_newsletter_fts) VALUES('integrity-check');"
            )

        m_conn.commit()
        m_conn.execute("PRAGMA synchronous = FULL;")
        m_conn.execute("PRAGMA foreign_keys = ON;")

        # 8. AUDIT & INTEGRITY CHECKS
        print(
            "Step 8: Running PRAGMA integrity_check, foreign_key_check, and sample audit ..."
        )
        ic = [r[0] for r in m_conn.execute("PRAGMA integrity_check;").fetchall()]
        fkc = [
            dict(zip(["table", "rowid", "parent", "fkid"], r))
            for r in m_conn.execute("PRAGMA foreign_key_check;").fetchall()
        ]

        fts_overlap_cnt = 0
        if overlap_tag and fts_tag_prefix and table_exists(m_conn, "message_ftsv2"):
            fts_overlap_cnt = m_conn.execute(
                "SELECT COUNT(*) FROM message_ftsv2 WHERE content MATCH ?;",
                (fts_tag_prefix,),
            ).fetchone()[0]

        stats["integrity_check"] = ic
        stats["foreign_key_check"] = fkc
        stats["fts_match_overlap_count"] = fts_overlap_cnt
        stats["fts_total_rows"] = (
            m_conn.execute("SELECT COUNT(*) FROM message_ftsv2").fetchone()[0]
            if table_exists(m_conn, "message_ftsv2")
            else 0
        )
        stats["message_media_total"] = (
            m_conn.execute("SELECT COUNT(*) FROM message_media").fetchone()[0]
            if table_exists(m_conn, "message_media")
            else 0
        )

        assert ic == ["ok"], f"integrity_check failed: {ic}"
        assert fkc == [], f"foreign_key_check failed: {fkc}"

        # Top 3 unified common contacts audit
        max_orig_msg_id = next_msg_id - 1 - len(msgs_to_insert)
        if overlap_tag:
            like_pattern = f"{escape_like(overlap_tag)}%"
            tagged_expr = "SUM(CASE WHEN m.text_data LIKE ? ESCAPE '\\' THEN 1 ELSE 0 END)"
            top_params: tuple = (max_orig_msg_id, max_orig_msg_id, like_pattern)
        else:
            tagged_expr = "0"
            top_params = (max_orig_msg_id, max_orig_msg_id)

        top_chats = m_conn.execute(
            f"""
            SELECT m.chat_row_id, j.raw_string,
                   SUM(CASE WHEN m._id <= ? THEN 1 ELSE 0 END) AS target_msgs,
                   SUM(CASE WHEN m._id > ? THEN 1 ELSE 0 END) AS imported_msgs,
                   COUNT(*) AS total_msgs,
                   {tagged_expr} AS tagged_msgs
            FROM message m
            JOIN chat c ON c._id = m.chat_row_id
            JOIN jid j ON j._id = c.jid_row_id
            WHERE m._id > 1
            GROUP BY m.chat_row_id
            HAVING target_msgs > 0 AND imported_msgs > 0
            ORDER BY (target_msgs + imported_msgs) DESC
            LIMIT 3
            """,
            top_params,
        ).fetchall()

        top3_audit = []
        has_message_media = table_exists(m_conn, "message_media")
        for cid, raw_jid, tgt_cnt, imp_cnt, tot_cnt, tag_cnt in top_chats:
            order_inversions = m_conn.execute(
                """
                WITH ordered AS (
                    SELECT sort_id, timestamp,
                           LAG(timestamp) OVER (ORDER BY sort_id ASC) AS prev_ts
                    FROM message
                    WHERE chat_row_id = ? AND _id > 1
                )
                SELECT COUNT(*) FROM ordered WHERE prev_ts IS NOT NULL AND timestamp < prev_ts
                """,
                (cid,),
            ).fetchone()[0]

            samples = []
            if overlap_tag:
                overlap_row = m_conn.execute(
                    "SELECT timestamp FROM message WHERE chat_row_id = ? AND text_data LIKE ? ESCAPE '\\' LIMIT 1",
                    (cid, f"{escape_like(overlap_tag)}%"),
                ).fetchone()
                if overlap_row and overlap_row[0] is not None:
                    ots = overlap_row[0]
                    for mid, sid, fm, ts, txt in m_conn.execute(
                        """
                        SELECT _id, sort_id, from_me, timestamp, substr(text_data, 1, 90)
                        FROM message
                        WHERE chat_row_id = ? AND _id > 1 AND timestamp BETWEEN ? AND ?
                        ORDER BY sort_id ASC
                        LIMIT 8
                        """,
                        (cid, ots - 86400000, ots + 86400000),
                    ):
                        dt = datetime.fromtimestamp(ts / 1000.0, tz=tz).strftime(
                            "%Y-%m-%d %H:%M:%S"
                        )
                        samples.append(
                            {
                                "src": "source" if mid > max_orig_msg_id else "target",
                                "sort_id": sid,
                                "dt_local": dt,
                                "from_me": fm,
                                "text_preview": txt,
                            }
                        )

            media_samples = []
            if has_message_media:
                media_samples = [
                    {"msg_id": r[0], "file_path": r[1]}
                    for r in m_conn.execute(
                        """
                        SELECT mm.message_row_id, mm.file_path
                        FROM message_media mm
                        JOIN message m ON m._id = mm.message_row_id
                        WHERE m.chat_row_id = ? AND mm.file_path IS NOT NULL
                        ORDER BY m.sort_id ASC
                        LIMIT 3
                        """,
                        (cid,),
                    )
                ]

            top3_audit.append(
                {
                    "chat_row_id": cid,
                    "jid_raw": raw_jid,
                    "target_msgs": tgt_cnt,
                    "imported_msgs": imp_cnt,
                    "total_msgs": tot_cnt,
                    "tagged_overlap_msgs": tag_cnt,
                    "chronological_inversions": order_inversions,
                    "overlap_samples": samples,
                    "media_samples": media_samples,
                }
            )

        stats["top3_common_contacts_audit"] = top3_audit
        stats["elapsed_seconds"] = round(time.time() - t0, 2)

        if args.stats_json is not None:
            args.stats_json.write_text(
                json.dumps(stats, indent=2, ensure_ascii=False), encoding="utf-8"
            )
            print(
                f"Merge complete in {stats['elapsed_seconds']}s! Stats written to {args.stats_json}"
            )
        else:
            print(f"Merge complete in {stats['elapsed_seconds']}s! Integrity check: ok")
    finally:
        s_conn.close()
        m_conn.close()


if __name__ == "__main__":
    main()
