#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Turn exported .mysingle mail files into .eml files for a bulk load (ingest_folder.py).

A .mysingle file is the mail itself (RFC 822 / MIME) under another extension: the old
converter copied the bytes and renamed the file. This one does the same, and also

- writes only into the batch folder, never next to the source (the old one made an `eml`
  folder inside mail_archive, the live archive),
- names each file `<name>__<sha256[:12]>.eml`, so two files with the same name in different
  folders do not overwrite each other and a re-run finds what it already copied,
- copies a file with the same bytes once,
- skips a file that does not look like a mail, and says why in convert_log.jsonl.

Folder layout (outside the deployed code, so a redeploy does not remove it):

    /config/work/sharedworkspace/bulk_import/{SITE}/{BATCH}/
        mysingle/            the exported files (or pass --src elsewhere)
        eml/                 written here
        convert_log.jsonl    one line per source file

    python convert_mysingle.py --site S3FA --batch 2026-12_initial
    python convert_mysingle.py --site IFA --batch 2020_backfill --src /some/export --dry-run
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
from datetime import datetime
from email import policy
from email.parser import BytesHeaderParser
from pathlib import Path
from typing import Dict, Iterable, List, Optional

DEFAULT_ROOT = "/config/work/sharedworkspace/bulk_import"
SITE_RE = re.compile(r"^[A-Z0-9][A-Z0-9_-]{0,31}$")
BATCH_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$")
# Headers every mail carries at least one of. A file with none of them is not a mail.
MAIL_HEADERS = ("from", "subject", "date", "message-id", "received", "mime-version")
HEADER_PEEK_BYTES = 64 * 1024


def safe_stem(name: str, max_len: int = 80) -> str:
    stem = re.sub(r"[\\/:*?\"<>|\x00-\x1f]+", "_", name).strip(" ._")
    return (stem or "mail")[:max_len]


def looks_like_mail(raw: bytes) -> bool:
    if not raw.strip():
        return False
    try:
        headers = BytesHeaderParser(policy=policy.compat32).parsebytes(raw[:HEADER_PEEK_BYTES])
    except Exception:
        return False
    keys = {k.lower() for k in headers.keys()}
    return any(h in keys for h in MAIL_HEADERS)


def find_sources(src: Path, pattern: str) -> List[Path]:
    suffix = pattern.lower()
    return sorted(p for p in src.rglob("*") if p.is_file() and p.name.lower().endswith(suffix))


def target_name(source: Path, sha256: str) -> str:
    return f"{safe_stem(source.stem)}__{sha256[:12]}.eml"


def convert(src: Path, out_dir: Path, log_path: Path, *, pattern: str = ".mysingle",
            dry_run: bool = False) -> Dict[str, int]:
    if not src.is_dir():
        raise ValueError(f"source folder does not exist: {src}")
    if out_dir.resolve() == src.resolve():
        raise ValueError("output folder must differ from the source folder")
    counters = {"found": 0, "copied": 0, "exists": 0, "duplicate": 0, "not_mail": 0, "failed": 0}
    seen: Dict[str, str] = {}
    records: List[Dict[str, object]] = []
    if not dry_run:
        out_dir.mkdir(parents=True, exist_ok=True)
    for source in find_sources(src, pattern):
        counters["found"] += 1
        rec: Dict[str, object] = {"source": str(source)}
        try:
            raw = source.read_bytes()
            sha = hashlib.sha256(raw).hexdigest()
            rec.update(sha256=sha, bytes=len(raw))
            if not looks_like_mail(raw):
                rec["result"] = "not_mail"
            elif sha in seen:
                rec.update(result="duplicate", same_as=seen[sha])
            else:
                target = out_dir / target_name(source, sha)
                seen[sha] = str(target)
                rec["target"] = str(target)
                if target.exists() and hashlib.sha256(target.read_bytes()).hexdigest() == sha:
                    rec["result"] = "exists"
                else:
                    if not dry_run:
                        tmp = target.with_name(target.name + ".partial")
                        shutil.copy2(source, tmp)
                        os.replace(tmp, target)
                    rec["result"] = "copied"
        except Exception as exc:  # one bad file does not stop the batch
            rec.update(result="failed", error=str(exc))
        counters[str(rec["result"])] += 1
        records.append(rec)
    if not dry_run:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        stamp = datetime.now().isoformat(timespec="seconds")
        with log_path.open("a", encoding="utf-8") as fh:
            for rec in records:
                fh.write(json.dumps({"ts": stamp, **rec}, ensure_ascii=False) + "\n")
    return counters


def batch_paths(root: Path, site: str, batch: str) -> Dict[str, Path]:
    base = root / site / batch
    return {"base": base, "src": base / "mysingle", "eml": base / "eml", "log": base / "convert_log.jsonl"}


def main(argv: Optional[Iterable[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--site", required=True, help="department: IFA, S3FA, S1FA, PKG …")
    parser.add_argument("--batch", required=True, help="batch name, e.g. 2026-12_initial")
    parser.add_argument("--root", default=os.getenv("BULK_IMPORT_ROOT", DEFAULT_ROOT))
    parser.add_argument("--src", help="folder holding the .mysingle files (default: <batch>/mysingle)")
    parser.add_argument("--pattern", default=".mysingle", help="file name ending to pick up")
    parser.add_argument("--dry-run", action="store_true", help="count only, write nothing")
    args = parser.parse_args(list(argv) if argv is not None else None)

    site = args.site.strip().upper()
    if not SITE_RE.match(site):
        parser.error(f"bad --site: {args.site!r}")
    if not BATCH_RE.match(args.batch):
        parser.error(f"bad --batch: {args.batch!r} (letters, digits, . _ - only)")
    paths = batch_paths(Path(args.root), site, args.batch)
    src = Path(args.src) if args.src else paths["src"]
    counters = convert(src, paths["eml"], paths["log"], pattern=args.pattern, dry_run=args.dry_run)
    mode = "DRY-RUN (nothing written)" if args.dry_run else f"eml -> {paths['eml']}"
    print(f"[CONVERT] site={site} batch={args.batch} {mode}")
    print("[DONE] " + " ".join(f"{k}={v}" for k, v in counters.items()))
    return 1 if counters["failed"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
