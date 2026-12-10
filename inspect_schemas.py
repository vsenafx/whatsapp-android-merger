"""Read-only deep schema and data-structure inspector for WhatsApp msgstore.db."""

from __future__ import annotations

import argparse
import sqlite3
from collections import Counter
from pathlib import Path


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Compare schemas, triggers, JID/LID overlap, and media prefixes between two decrypted WhatsApp msgstore.db files."
    )
    parser.add_argument(
        "--source",
        required=True,
        type=Path,
        help="Path to the decrypted source msgstore.db (read-only).",
    )
    parser.add_argument(
        "--target",
        required=True,
        type=Path,
        help="Path to the decrypted target msgstore.db (read-only).",
    )
    parser.add_argument(
        "--output",
        type=Path,
        default=None,
        help="Optional output path for the text report. Prints to stdout if omitted.",
    )
    return parser.parse_args()


def connect_ro(path: Path) -> sqlite3.Connection:
    conn = sqlite3.connect(f"file:{path.as_posix()}?mode=ro", uri=True)
    conn.row_factory = sqlite3.Row
    return conn


def get_master(conn: sqlite3.Connection) -> dict[tuple[str, str], sqlite3.Row]:
    rows = conn.execute(
        "SELECT type, name, tbl_name, sql FROM sqlite_master ORDER BY type, name"
    ).fetchall()
    return {(r["type"], r["name"]): r for r in rows}


def get_table_info(conn: sqlite3.Connection, table: str) -> list[dict]:
    rows = conn.execute(f'PRAGMA table_info("{table}")').fetchall()
    return [dict(r) for r in rows]


def get_fk_list(conn: sqlite3.Connection, table: str) -> list[dict]:
    rows = conn.execute(f'PRAGMA foreign_key_list("{table}")').fetchall()
    return [dict(r) for r in rows]


def safe_count(conn: sqlite3.Connection, table: str) -> int | str:
    try:
        return conn.execute(f'SELECT COUNT(*) FROM "{table}"').fetchone()[0]
    except Exception as exc:
        return f"ERR: {exc}"


def main() -> None:
    args = parse_args()
    source_db = args.source.resolve()
    target_db = args.target.resolve()

    if not source_db.is_file():
        raise FileNotFoundError(f"Source database not found: {source_db}")
    if not target_db.is_file():
        raise FileNotFoundError(f"Target database not found: {target_db}")

    lines: list[str] = []

    def log(msg: str = "") -> None:
        lines.append(msg)

    s_conn = connect_ro(source_db)
    t_conn = connect_ro(target_db)

    try:
        log("=" * 80)
        log("1. DATABASE HEALTH & METADATA")
        log("=" * 80)
        for label, path, conn in [
            ("source", source_db, s_conn),
            ("target", target_db, t_conn),
        ]:
            size_mb = path.stat().st_size / (1024 * 1024)
            ic = [r[0] for r in conn.execute("PRAGMA integrity_check;").fetchall()]
            uv = conn.execute("PRAGMA user_version;").fetchone()[0]
            ps = conn.execute("PRAGMA page_size;").fetchone()[0]
            jm = conn.execute("PRAGMA journal_mode;").fetchone()[0]
            log(
                f"{label} ({path.name}): size={path.stat().st_size:,} bytes ({size_mb:.2f} MB), "
                f"integrity_check={ic}, user_version={uv}, page_size={ps}, journal_mode={jm}"
            )

        s_master = get_master(s_conn)
        t_master = get_master(t_conn)

        s_tables = sorted(name for (t, name) in s_master if t == "table")
        t_tables = sorted(name for (t, name) in t_master if t == "table")
        s_table_set = set(s_tables)
        t_table_set = set(t_tables)
        common_tables = sorted(s_table_set & t_table_set)

        log("\n" + "=" * 80)
        log("2. SQLITE_MASTER DIFF")
        log("=" * 80)
        log(
            f"Total tables: source={len(s_tables)}, target={len(t_tables)}, common={len(common_tables)}"
        )
        only_s_tables = sorted(s_table_set - t_table_set)
        only_t_tables = sorted(t_table_set - s_table_set)
        log(f"\nTables ONLY in source ({len(only_s_tables)}): {only_s_tables}")
        log(f"Tables ONLY in target ({len(only_t_tables)}): {only_t_tables}")

        for typ in ("index", "trigger", "view"):
            s_items = {name for (t, name) in s_master if t == typ}
            t_items = {name for (t, name) in t_master if t == typ}
            only_s = sorted(s_items - t_items)
            only_t = sorted(t_items - s_items)
            log(f"\n{typ.upper()}S: source={len(s_items)}, target={len(t_items)}")
            log(f"  Only in source ({len(only_s)}): {only_s}")
            log(f"  Only in target ({len(only_t)}): {only_t}")
            diff_sql = []
            for name in sorted(s_items & t_items):
                if (s_master[(typ, name)]["sql"] or "") != (
                    t_master[(typ, name)]["sql"] or ""
                ):
                    diff_sql.append(name)
            log(f"  Common {typ}s with differing SQL ({len(diff_sql)}): {diff_sql}")

        log("\n--- Common Tables with Column Differences ---")
        col_diff_tables: list[str] = []
        for tbl in common_tables:
            s_cols = get_table_info(s_conn, tbl)
            t_cols = get_table_info(t_conn, tbl)
            s_names = [c["name"] for c in s_cols]
            t_names = [c["name"] for c in t_cols]
            if s_cols != t_cols:
                col_diff_tables.append(tbl)
                only_sc = [c for c in s_names if c not in t_names]
                only_tc = [c for c in t_names if c not in s_names]
                s_map = {c["name"]: c for c in s_cols}
                t_map = {c["name"]: c for c in t_cols}
                attr_diffs = []
                for c in s_names:
                    if c in t_map:
                        sc, tc = s_map[c], t_map[c]
                        if (sc["type"], sc["notnull"], sc["dflt_value"], sc["pk"]) != (
                            tc["type"],
                            tc["notnull"],
                            tc["dflt_value"],
                            tc["pk"],
                        ):
                            attr_diffs.append((c, sc, tc))
                log(f"\nTable `{tbl}` differs:")
                if only_sc:
                    log(f"  Cols only in source: {only_sc}")
                if only_tc:
                    log(f"  Cols only in target: {only_tc}")
                if attr_diffs:
                    for cname, sc, tc in attr_diffs:
                        log(f"  Col `{cname}` attr diff: source={sc} | target={tc}")
                if not only_sc and not only_tc and not attr_diffs:
                    log("  (Column order differs only)")
        log(f"\nTotal common tables with column diffs: {len(col_diff_tables)}")

        log("\n" + "=" * 80)
        log("3. NON-EMPTY TABLES IN SOURCE & ROW COUNTS COMPARISON")
        log("=" * 80)
        non_empty_source: list[tuple[str, int | str, int | str | None]] = []
        for tbl in s_tables:
            s_cnt = safe_count(s_conn, tbl)
            t_cnt = safe_count(t_conn, tbl) if tbl in t_table_set else None
            if isinstance(s_cnt, int) and s_cnt > 0:
                non_empty_source.append((tbl, s_cnt, t_cnt))
            elif not isinstance(s_cnt, int):
                non_empty_source.append((tbl, s_cnt, t_cnt))
        for tbl, s_cnt, t_cnt in non_empty_source:
            in_t = "YES" if t_cnt is not None else "NO(missing in target)"
            log(
                f"  {tbl:45s} | source={str(s_cnt):>10s} | target={str(t_cnt):>10s} | in_target={in_t}"
            )

        log("\n" + "=" * 80)
        log("4. REFERENCING / SATELLITE TABLES & FOREIGN KEYS")
        log("=" * 80)
        ref_col_keywords = (
            "message_row_id",
            "chat_row_id",
            "jid_row_id",
            "parent_message_row_id",
            "quoted_message_row_id",
            "sender_jid_row_id",
        )
        key_tables = {"jid", "jid_map", "chat", "message"}
        fts_tables = set()
        for tbl in t_tables:
            sql = t_master[("table", tbl)]["sql"] or ""
            if "VIRTUAL TABLE" in sql.upper() or "fts" in tbl.lower():
                fts_tables.add(tbl)
            cols = get_table_info(t_conn, tbl)
            col_names = [c["name"] for c in cols]
            fks = get_fk_list(t_conn, tbl)
            if fks or any(any(k in cn for k in ref_col_keywords) for cn in col_names):
                key_tables.add(tbl)
            if fks:
                log(f"FKs in target.{tbl}: {fks}")

        for tbl in only_s_tables:
            cols = get_table_info(s_conn, tbl)
            col_names = [c["name"] for c in cols]
            fks = get_fk_list(s_conn, tbl)
            if fks or any(any(k in cn for k in ref_col_keywords) for cn in col_names):
                s_cnt = safe_count(s_conn, tbl)
                log(
                    f"ONLY-SOURCE referencing table `{tbl}` (rows={s_cnt}): cols={col_names}, fks={fks}"
                )

        detail_tables = sorted(key_tables | fts_tables)
        log(
            f"\nKey/FTS/Referencing tables in target ({len(detail_tables)}): {detail_tables}"
        )

        log("\n" + "=" * 80)
        log("5. FULL SQL FOR CORE, FTS, AND REFERENCING TABLES (TARGET)")
        log("=" * 80)
        for tbl in detail_tables:
            if ("table", tbl) not in t_master:
                continue
            log(f"\n--- TABLE `{tbl}` ---")
            log(t_master[("table", tbl)]["sql"] or "<no sql>")
            idxs = [
                r["sql"]
                for (t, _), r in t_master.items()
                if t == "index" and r["tbl_name"] == tbl and r["sql"]
            ]
            if idxs:
                log("  INDEXES:")
                for s in idxs:
                    log(f"    {s};")
            trgs = [
                r["sql"]
                for (t, _), r in t_master.items()
                if t == "trigger" and r["tbl_name"] == tbl and r["sql"]
            ]
            if trgs:
                log("  TRIGGERS:")
                for s in trgs:
                    log(f"    {s};")

        log("\n" + "=" * 80)
        log("6. ALL TRIGGERS IN TARGET")
        log("=" * 80)
        for (t, name), r in t_master.items():
            if t == "trigger":
                log(f"\nTrigger `{name}` on `{r['tbl_name']}`:")
                log(r["sql"] or "<no sql>")

        log("\n" + "=" * 80)
        log("7. JID, LID, JID_MAP & CHAT OVERLAP ANALYSIS")
        log("=" * 80)
        for label, conn in [("source", s_conn), ("target", t_conn)]:
            log(f"\n[{label}] jid.server breakdown:")
            for row in conn.execute(
                "SELECT server, type, COUNT(*) AS cnt FROM jid GROUP BY server, type ORDER BY cnt DESC"
            ):
                log(f"  server={row['server']!r}, type={row['type']}: {row['cnt']}")

            log(f"[{label}] chat.jid_row_id -> jid.server breakdown:")
            for row in conn.execute(
                """
                SELECT j.server, j.type, COUNT(*) AS cnt
                FROM chat c
                LEFT JOIN jid j ON c.jid_row_id = j._id
                GROUP BY j.server, j.type
                ORDER BY cnt DESC
                """
            ):
                log(f"  server={row['server']!r}, type={row['type']}: {row['cnt']}")

            has_jid_map = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='jid_map'"
            ).fetchone()
            if has_jid_map:
                cnt = conn.execute("SELECT COUNT(*) FROM jid_map").fetchone()[0]
                log(f"[{label}] jid_map count: {cnt}")

        def get_lid_pn_maps(conn: sqlite3.Connection):
            lid_to_pn: dict[str, str] = {}
            pn_to_lids: dict[str, set[str]] = {}
            has_jm = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='jid_map'"
            ).fetchone()
            if not has_jm:
                return lid_to_pn, pn_to_lids
            for row in conn.execute(
                """
                SELECT j1.raw_string AS lid_raw, j2.raw_string AS pn_raw
                FROM jid_map jm
                JOIN jid j1 ON jm.lid_row_id = j1._id
                JOIN jid j2 ON jm.jid_row_id = j2._id
                """
            ):
                if row["lid_raw"] and row["pn_raw"]:
                    lid_to_pn[row["lid_raw"]] = row["pn_raw"]
                    pn_to_lids.setdefault(row["pn_raw"], set()).add(row["lid_raw"])
            return lid_to_pn, pn_to_lids

        s_lid2pn, s_pn2lid = get_lid_pn_maps(s_conn)
        t_lid2pn, t_pn2lid = get_lid_pn_maps(t_conn)

        t_chats = t_conn.execute(
            """
            SELECT c._id, c.jid_row_id, j.raw_string, j.user, j.server
            FROM chat c
            JOIN jid j ON c.jid_row_id = j._id
            """
        ).fetchall()
        t_chat_by_raw = {r["raw_string"]: dict(r) for r in t_chats if r["raw_string"]}
        t_chat_by_pn: dict[str, dict] = {}
        for r in t_chats:
            raw = r["raw_string"]
            if raw in t_lid2pn:
                t_chat_by_pn[t_lid2pn[raw]] = dict(r)
            elif r["server"] == "s.whatsapp.net":
                t_chat_by_pn[raw] = dict(r)

        s_chats = s_conn.execute(
            """
            SELECT c._id, c.jid_row_id, j.raw_string, j.user, j.server, c.subject
            FROM chat c
            JOIN jid j ON c.jid_row_id = j._id
            """
        ).fetchall()

        direct_matches = 0
        lid_pn_extra_matches = 0
        unmatched = 0
        for r in s_chats:
            raw = r["raw_string"]
            if raw in t_chat_by_raw:
                direct_matches += 1
            else:
                matched = False
                pn = s_lid2pn.get(raw) or t_lid2pn.get(raw)
                if pn and pn in t_chat_by_raw:
                    matched = True
                elif raw in t_chat_by_pn:
                    matched = True
                elif pn and pn in t_chat_by_pn:
                    matched = True
                else:
                    for lid in s_pn2lid.get(raw, set()) | t_pn2lid.get(raw, set()):
                        if lid in t_chat_by_raw:
                            matched = True
                            break
                if matched:
                    lid_pn_extra_matches += 1
                else:
                    unmatched += 1

        log(
            f"\nChat overlap summary: source total={len(s_chats)}, target total={len(t_chats)} | "
            f"direct raw_string matches={direct_matches}, extra matches via jid_map LID<->PN={lid_pn_extra_matches}, "
            f"exclusive to source={unmatched}"
        )

        log("\n" + "=" * 80)
        log("8. MESSAGE TABLE DETAILS (SORT_ID, TEXT/CAPTIONS, SELF-REFS)")
        log("=" * 80)
        for label, conn in [("source", s_conn), ("target", t_conn)]:
            row = conn.execute(
                """
                SELECT COUNT(*) AS total,
                       COUNT(DISTINCT sort_id) AS distinct_sort_id,
                       MIN(_id) AS min_id, MAX(_id) AS max_id,
                       MIN(sort_id) AS min_sort, MAX(sort_id) AS max_sort,
                       SUM(CASE WHEN _id = sort_id THEN 1 ELSE 0 END) AS eq_count,
                       SUM(CASE WHEN text_data IS NOT NULL AND text_data != '' THEN 1 ELSE 0 END) AS with_text_data
                FROM message
                """
            ).fetchone()
            log(f"[{label}] message stats: {dict(row)}")
            mtypes = conn.execute(
                """
                SELECT message_type, COUNT(*) AS cnt,
                       SUM(CASE WHEN text_data IS NOT NULL AND text_data != '' THEN 1 ELSE 0 END) AS has_text
                FROM message
                GROUP BY message_type
                ORDER BY cnt DESC
                LIMIT 15
                """
            ).fetchall()
            log(f"[{label}] top message_type counts: {[dict(x) for x in mtypes]}")

        for tbl in ("message", "message_text", "message_media"):
            if ("table", tbl) in t_master:
                cols = [c["name"] for c in get_table_info(t_conn, tbl)]
                log(f"\ntarget.{tbl} columns ({len(cols)}): {cols}")

        log("\n" + "=" * 80)
        log("9. CHAT POINTER COLUMNS IN TARGET")
        log("=" * 80)
        chat_cols = [c["name"] for c in get_table_info(t_conn, "chat")]
        log(f"target.chat columns ({len(chat_cols)}): {chat_cols}")
        pointer_cols = [
            c
            for c in chat_cols
            if "message" in c or "sort" in c or "timestamp" in c or "row_id" in c
        ]
        log(f"chat pointer/timestamp cols: {pointer_cols}")

        log("\n" + "=" * 80)
        log("10. MESSAGE_MEDIA.FILE_PATH PREFIXES")
        log("=" * 80)
        for label, conn in [("source", s_conn), ("target", t_conn)]:
            if not conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='message_media'"
            ).fetchone():
                log(f"[{label}] message_media table not present")
                continue
            prefixes = Counter()
            for (fp,) in conn.execute(
                "SELECT file_path FROM message_media WHERE file_path IS NOT NULL AND file_path != ''"
            ):
                parts = fp.replace("\\", "/").split("/")
                prefixes["/".join(parts[:2]) if len(parts) >= 2 else parts[0]] += 1
            log(f"[{label}] top file_path prefixes: {prefixes.most_common(15)}")

        log("\n" + "=" * 80)
        log("11. PROPS TABLE ENTRIES (FTS / VERSION / LID / SORT)")
        log("=" * 80)
        for label, conn in [("source", s_conn), ("target", t_conn)]:
            if conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='props'"
            ).fetchone():
                rows = conn.execute(
                    """
                    SELECT key, value FROM props
                    WHERE lower(key) LIKE '%fts%'
                       OR lower(key) LIKE '%version%'
                       OR lower(key) LIKE '%lid%'
                       OR lower(key) LIKE '%sort%'
                       OR lower(key) LIKE '%migrat%'
                    ORDER BY key
                    """
                ).fetchall()
                log(f"[{label}] matching props ({len(rows)}):")
                for r in rows:
                    log(f"  {r['key']} = {r['value']!r}")

        report = "\n".join(lines)
        if args.output is not None:
            out_path = args.output.resolve()
            out_path.parent.mkdir(parents=True, exist_ok=True)
            out_path.write_text(report, encoding="utf-8")
            print(f"Wrote {len(lines)} lines to {out_path}")
        else:
            print(report)
    finally:
        s_conn.close()
        t_conn.close()


if __name__ == "__main__":
    main()
