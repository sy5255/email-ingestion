#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Load a folder of old mail (.eml) once, with the same rules as the live POP3 collector.

    python ingest_folder.py --input_dir <batch>/eml --dry-run [--expect-site S3FA] [--rules-file r.json]
    python ingest_folder.py --input_dir <batch>/eml [--expect-site S3FA]

--dry-run writes nothing (no schema check, no rows, no files) and prints how the files would
be routed: by route, by department and report kind, how many are already in the table and how
many IGNOREs carry a department keyword outside the matched part of the subject. Subjects are
printed only with --show-subjects.

The same mail already in the table (same Message-ID, else the same bytes) is not inserted
again. If that row was IGNORE/CONFLICT and today's rules archive it, the row is reclassified
and archived from the folder copy (a report that arrived before its department's rule).
"""

import hashlib
import json
import os
from collections import Counter
from pathlib import Path
from typing import Any, Dict, List, Optional

from file_archive_queue import archive_file_row
from mail_routing import (
    DBConfig,
    RECLASSIFIABLE_ROUTES,
    ensure_schema,
    MailRepository,
    classify_mail,
    load_enabled_rules,
    parse_mail_for_routing,
)


MAX_RETRY_COUNT = int(os.getenv("MAX_RETRY_COUNT", "3"))
DEFAULT_SITE = "IFA"
# A FILE_ARCHIVE row in one of these is saved or will be: a folder copy of it is a duplicate.
LIVE_ARCHIVE_STATUSES = ("ROUTED", "RETRY", "PROCESSING", "COMPLETED")


def make_pseudo_id(path: Path, raw: bytes) -> str:
    raw_hash = hashlib.sha256(raw).hexdigest()
    return f"folder:{raw_hash}"


def list_mail_files(in_dir: Path) -> List[Path]:
    files = sorted(in_dir.glob("*.raw.eml"))
    if not files:
        files = sorted(in_dir.glob("*.eml"))
    return files


def load_rules_file(path: str) -> List[Dict[str, Any]]:
    """Rules to try before they are in the table: a JSON list shaped like its rows."""
    data = json.loads(Path(path).read_text(encoding="utf-8"))
    if isinstance(data, dict):
        data = data.get("rules", [])
    rules = []
    for index, item in enumerate(data, 1):
        if not isinstance(item, dict) or item.get("enabled", 1) in (0, False):
            continue
        rules.append({
            "id": int(item.get("id", -index)),
            "rule_key": str(item["rule_key"]),
            "route_type": str(item["route_type"]),
            "route_case": str(item.get("route_case") or item["rule_key"]),
            "priority": int(item.get("priority", 100)),
            "rule_version": int(item.get("rule_version", 1)),
            "match_config_json": item.get("match_config_json") or item.get("match_config") or {},
            "action_config_json": item.get("action_config_json") or item.get("action_config") or {},
        })
    rules.sort(key=lambda r: (r["priority"], r["id"]))
    return rules


def site_and_kind(decision) -> tuple:
    action = decision.action_config or {}
    site = str(action.get("site") or DEFAULT_SITE).strip().upper()
    kind = str(action.get("report_kind") or action.get("save_root_subdir") or "").strip()
    return site, kind


def keyword_outside_match(subject: str, rules: List[Dict[str, Any]]) -> bool:
    """An IGNOREd subject that still names a FILE_ARCHIVE keyword somewhere: past the prefix the
    rule reads, or after a banned token. Worth a look before loading."""
    text = (subject or "").lower()
    for rule in rules:
        if rule.get("route_type") != "FILE_ARCHIVE":
            continue
        values = ((rule.get("match_config_json") or {}).get("subject") or {}).get("values") or []
        if any(str(v).strip().lower() and str(v).strip().lower() in text for v in values):
            return True
    return False


def folder_action(repository: Optional[MailRepository], pseudo_uidl: str, parsed, decision):
    """What loading this file does: (action, existing_row). Read-only.

    existing_uidl  this file was loaded before
    duplicate      the same mail is in the table already (POP3 or another file)
    reclassify     … but as IGNORE/CONFLICT, and today's rules archive it
    insert         new mail
    """
    if repository is None:
        return "insert", None
    row = repository.get_by_uidl(pseudo_uidl)
    if row is not None:
        return "existing_uidl", row
    same = repository.find_same_mail(message_id=parsed.message_id, raw_hash=parsed.raw_hash)
    if same is None:
        return "insert", None
    if same.get("route_type") in RECLASSIFIABLE_ROUTES and decision.route_type == "FILE_ARCHIVE":
        return "reclassify", same
    if same.get("route_type") == "FILE_ARCHIVE" and same.get("status") not in LIVE_ARCHIVE_STATUSES:
        # The other copy will never be saved (recalled before the night run, or gave up):
        # this file has the bytes, so load it.
        return "insert", None
    return "duplicate", same


def dry_run(in_dir: Path, *, rules: List[Dict[str, Any]], repository: Optional[MailRepository],
            expect_site: Optional[str] = None, show_subjects: bool = False) -> Dict[str, Any]:
    files = list_mail_files(in_dir)
    by_route: Counter = Counter()
    by_kind: Counter = Counter()
    actions: Counter = Counter()
    notes: Dict[str, List[str]] = {"conflict": [], "ignore_keyword": [], "other_site": [], "parse_failed": []}
    for path in files:
        try:
            raw = path.read_bytes()
            parsed = parse_mail_for_routing(raw)
        except Exception as exc:
            by_route["PARSE_FAILED"] += 1
            notes["parse_failed"].append(f"{path.name}: {exc}")
            continue
        decision = classify_mail(parsed, rules)
        by_route[decision.route_type] += 1
        line = f"{path.name} | {parsed.subject[:120]}"
        if decision.route_type == "FILE_ARCHIVE":
            site, kind = site_and_kind(decision)
            by_kind[f"{site}/{kind}"] += 1
            if expect_site and site != expect_site:
                notes["other_site"].append(f"{site}: {line}")
        elif decision.route_type == "CONFLICT":
            notes["conflict"].append(line)
        elif decision.route_type == "IGNORE" and keyword_outside_match(parsed.subject, rules):
            notes["ignore_keyword"].append(line)
        action, _ = folder_action(repository, make_pseudo_id(path, raw), parsed, decision)
        actions[action] += 1

    print(f"[DRY-RUN] nothing written. files={len(files)} dir={in_dir}")
    print("[BY_ROUTE] " + " ".join(f"{k}={v}" for k, v in sorted(by_route.items())))
    print("[BY_SITE] " + (" ".join(f"{k}={v}" for k, v in sorted(by_kind.items())) or "-"))
    if repository is None:
        print("[IN_DB] not checked (--no-db)")
    else:
        print("[IN_DB] " + " ".join(f"{k}={actions.get(k, 0)}"
                                    for k in ("insert", "existing_uidl", "duplicate", "reclassify")))
    print(f"[CHECK] conflict={len(notes['conflict'])} ignore_with_keyword={len(notes['ignore_keyword'])} "
          f"other_site={len(notes['other_site'])} parse_failed={len(notes['parse_failed'])}"
          + (f" (expect_site={expect_site})" if expect_site else ""))
    if show_subjects:
        for key, lines in notes.items():
            for line in lines:
                print(f"  [{key.upper()}] {line}")
    elif any(notes.values()):
        print("  (subjects hidden; add --show-subjects to list them)")
    return {"files": len(files), "by_route": dict(by_route), "by_site": dict(by_kind),
            "actions": dict(actions), "notes": {k: len(v) for k, v in notes.items()}}


def main(input_dir: str, save_root: str, version_tag: str = "", *, dry: bool = False,
         rules_file: Optional[str] = None, expect_site: Optional[str] = None,
         show_subjects: bool = False, use_db: bool = True) -> Dict[str, Any]:
    # version_tag is not used: the rule's action decides the version folder. Kept so old
    # command lines still parse.
    in_dir = Path(input_dir).expanduser().resolve()
    if not in_dir.is_dir():
        raise SystemExit(f"--input_dir is not a folder: {in_dir}")
    expect_site = expect_site.strip().upper() if expect_site else None

    db_config = DBConfig() if (use_db or not dry or not rules_file) else None
    rules = load_rules_file(rules_file) if rules_file else load_enabled_rules(db_config)
    if not rules:
        raise RuntimeError("No enabled rules (ae_llm_agent_mail_rule or --rules-file)")

    if dry:
        repository = MailRepository(db_config) if (use_db and db_config) else None
        return dry_run(in_dir, rules=rules, repository=repository,
                       expect_site=expect_site, show_subjects=show_subjects)

    out_root = Path(save_root).expanduser().resolve()
    out_root.mkdir(parents=True, exist_ok=True)
    ensure_schema(db_config)
    repository = MailRepository(db_config)
    files = list_mail_files(in_dir)

    counters = {
        "total": len(files),
        "new": 0,
        "file_completed": 0,
        "api_routed": 0,
        "ignored": 0,
        "conflict": 0,
        "existing": 0,
        "duplicate_mail": 0,
        "reclassified": 0,
        "other_site": 0,
        "claim_skipped": 0,
        "failed": 0,
    }

    for index, path in enumerate(files, 1):
        try:
            raw = path.read_bytes()
            pseudo_uidl = make_pseudo_id(path, raw)
            parsed = parse_mail_for_routing(raw)
            decision = classify_mail(parsed, rules)
            action, row = folder_action(repository, pseudo_uidl, parsed, decision)

            if action == "duplicate":
                counters["duplicate_mail"] += 1
                print(f"[DUPLICATE_MAIL] file={path.name} same_as={row['id']} by={row['_same_by']}")
                continue
            if action == "reclassify":
                if repository.reclassify(int(row["id"]), decision):
                    counters["reclassified"] += 1
                    print(f"[RECLASSIFIED] file={path.name} id={row['id']} type={decision.route_type}")
                row = repository.get_by_uidl(row["uidl"])
            elif action == "insert":
                request_id = repository.insert_routed_mail(
                    uidl=pseudo_uidl,
                    mailbox_key=str(in_dir),
                    source_type="FOLDER",
                    parsed=parsed,
                    decision=decision,
                )
                counters["new"] += 1
                row = repository.get_by_uidl(pseudo_uidl)
                if row is None:
                    raise RuntimeError(f"Inserted folder row cannot be reloaded: {path}")
                print(
                    f"[ROUTED] file={path.name} id={request_id} "
                    f"type={decision.route_type} case={decision.route_case}"
                )
            else:
                counters["existing"] += 1

            if expect_site and decision.route_type == "FILE_ARCHIVE" and site_and_kind(decision)[0] != expect_site:
                counters["other_site"] += 1

            if (
                row.get("route_type") == "FILE_ARCHIVE"
                and row.get("status") in {"ROUTED", "RETRY"}
            ):
                outcome = archive_file_row(
                    repository=repository,
                    row=row,
                    raw_mail=raw,
                    save_root=out_root,
                    max_retry_count=MAX_RETRY_COUNT,
                )
                if outcome == "completed":
                    counters["file_completed"] += 1
                elif outcome == "claim_skipped":
                    counters["claim_skipped"] += 1
                else:
                    counters["failed"] += 1
            elif row.get("route_type") == "API_ANALYSIS":
                counters["api_routed"] += 1
            elif row.get("route_type") == "IGNORE":
                counters["ignored"] += 1
            elif row.get("route_type") == "CONFLICT":
                counters["conflict"] += 1
        except Exception as exc:
            counters["failed"] += 1
            print(f"[FAIL] {path.name} -> {exc}")

        if index % 200 == 0 or index == len(files):
            print(
                f"[PROGRESS] {index}/{len(files)} "
                + " ".join(
                    f"{key}={value}"
                    for key, value in counters.items()
                    if key != "total"
                )
            )

    print("[DONE] " + " ".join(f"{k}={v}" for k, v in counters.items()))
    return counters


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    # Required: the old default was IFA's raw folder, whose files are the POP3 mails already
    # in the table. Loading it again by accident made a second row for each.
    parser.add_argument("--input_dir", required=True)
    parser.add_argument(
        "--save_root",
        default=os.getenv("MAIL_ARCHIVE_SAVE_ROOT", "/config/work/sharedworkspace/mail_archive"),
    )
    parser.add_argument("--version_tag", default="", help="unused; the rule's action decides")
    parser.add_argument("--dry-run", action="store_true", help="classify only, write nothing")
    parser.add_argument("--rules-file", help="JSON rules to try instead of the table's (dry run)")
    parser.add_argument("--expect-site", help="department this folder should be, e.g. S3FA")
    parser.add_argument("--show-subjects", action="store_true", help="list subjects of files to check")
    parser.add_argument("--no-db", action="store_true", help="dry run without the DB (needs --rules-file)")
    args = parser.parse_args()
    if args.no_db and not (args.dry_run and args.rules_file):
        parser.error("--no-db needs --dry-run and --rules-file")
    main(args.input_dir, args.save_root, args.version_tag, dry=args.dry_run,
         rules_file=args.rules_file, expect_site=args.expect_site,
         show_subjects=args.show_subjects, use_db=not args.no_db)
