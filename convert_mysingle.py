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
- skips a file that does not look like a mail, and says why in convert_log.jsonl,
- reads the .mysingle files inside .zip files too (a zip inside a zip as well): the members
  are read straight from the archive, so nothing else in the zip is unpacked onto the disk.
  Korean file names stored by Windows zip tools (cp949, no UTF-8 flag) are decoded as such.

Folder layout (outside the deployed code, so a redeploy does not remove it):

    /config/work/sharedworkspace/bulk_import/{SITE}/{BATCH}/
        mysingle/            the exported files or zips of them (or pass --src elsewhere)
        eml/                 written here
        convert_log.jsonl    one line per source file

    python convert_mysingle.py --site S3FA --batch 2026-12_initial
    python convert_mysingle.py --site IFA --batch 2020_backfill --src /some/export --dry-run
"""
from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import re
import zipfile
from dataclasses import dataclass
from datetime import datetime
from email import policy
from email.parser import BytesHeaderParser
from pathlib import Path
from typing import Callable, Dict, Iterable, Iterator, List, Optional

DEFAULT_ROOT = "/config/work/sharedworkspace/bulk_import"
SITE_RE = re.compile(r"^[A-Z0-9][A-Z0-9_-]{0,31}$")
BATCH_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,79}$")
# Headers every mail carries at least one of. A file with none of them is not a mail.
MAIL_HEADERS = ("from", "subject", "date", "message-id", "received", "mime-version")
HEADER_PEEK_BYTES = 64 * 1024
MAX_ZIP_DEPTH = 3          # a zip in a zip in a zip; deeper ones are reported, not opened
# Files locked by the company DRM start with a marker like "<## NASCA DRM FILE ...##>" instead of
# mail headers. They cannot be read here: they must be released on a PC with the DRM agent first.
DRM_MARKERS = (b"<## NASCA",)


def safe_stem(name: str, max_len: int = 80) -> str:
    stem = re.sub(r"[\\/:*?\"<>|\x00-\x1f]+", "_", name).strip(" ._")
    return (stem or "mail")[:max_len]


def is_drm_locked(raw: bytes) -> bool:
    head = raw[:64].lstrip(b"\xef\xbb\xbf \t\r\n")
    return any(head.startswith(m) for m in DRM_MARKERS)


def looks_like_mail(raw: bytes) -> bool:
    if not raw.strip():
        return False
    try:
        headers = BytesHeaderParser(policy=policy.compat32).parsebytes(raw[:HEADER_PEEK_BYTES])
    except Exception:
        return False
    keys = {k.lower() for k in headers.keys()}
    return any(h in keys for h in MAIL_HEADERS)


@dataclass
class Source:
    label: str                      # what the log shows: a path, or "<zip>!<member>"
    name: str                       # file name the .eml name is made from
    read: Callable[[], bytes]


def find_sources(src: Path, pattern: str) -> List[Path]:
    suffix = pattern.lower()
    return sorted(p for p in src.rglob("*") if p.is_file() and p.name.lower().endswith(suffix))


def find_zips(src: Path) -> List[Path]:
    return sorted(p for p in src.rglob("*") if p.is_file() and p.name.lower().endswith(".zip"))


def member_name(info: zipfile.ZipInfo) -> str:
    """The member's name as its tool meant it: names without the UTF-8 flag are cp437 in
    zipfile's eyes, but Korean Windows tools write cp949."""
    name = info.filename
    if not info.flag_bits & 0x800:
        try:
            name = name.encode("cp437").decode("cp949")
        except (UnicodeEncodeError, UnicodeDecodeError):
            pass
    return name


def zip_sources(zf: zipfile.ZipFile, label: str, pattern: str, problems: List[Dict[str, object]],
                depth: int = 1) -> Iterator[Source]:
    suffix = pattern.lower()
    for info in sorted(zf.infolist(), key=lambda i: i.filename):
        if info.is_dir():
            continue
        name = member_name(info)
        where = f"{label}!{name}"
        base = name.replace("\\", "/").rsplit("/", 1)[-1]
        if base.lower().endswith(suffix):
            yield Source(where, base, lambda zf=zf, info=info: zf.read(info))
        elif base.lower().endswith(".zip"):
            if depth >= MAX_ZIP_DEPTH:
                problems.append({"source": where, "result": "failed", "error": "zip nested too deep"})
                continue
            try:
                inner = zipfile.ZipFile(io.BytesIO(zf.read(info)))
            except Exception as exc:
                problems.append({"source": where, "result": "bad_zip", "error": str(exc)})
                continue
            yield from zip_sources(inner, where, pattern, problems, depth + 1)


def all_sources(src: Path, pattern: str, problems: List[Dict[str, object]],
                counters: Dict[str, int]) -> Iterator[Source]:
    for path in find_sources(src, pattern):
        yield Source(str(path), path.name, path.read_bytes)
    for path in find_zips(src):
        counters["zips"] += 1
        try:
            zf = zipfile.ZipFile(path)
        except Exception as exc:
            problems.append({"source": str(path), "result": "bad_zip", "error": str(exc)})
            continue
        with zf:
            yield from zip_sources(zf, str(path), pattern, problems)


def target_name(source, sha256: str) -> str:
    stem = Path(source.name if isinstance(source, Source) else source).stem
    return f"{safe_stem(stem)}__{sha256[:12]}.eml"


def convert(src: Path, out_dir: Path, log_path: Path, *, pattern: str = ".mysingle",
            dry_run: bool = False) -> Dict[str, int]:
    if not src.is_dir():
        raise ValueError(f"source folder does not exist: {src}")
    if out_dir.resolve() == src.resolve():
        raise ValueError("output folder must differ from the source folder")
    counters = {"zips": 0, "found": 0, "copied": 0, "exists": 0, "duplicate": 0, "not_mail": 0,
                "drm": 0, "bad_zip": 0, "failed": 0}
    seen: Dict[str, str] = {}
    records: List[Dict[str, object]] = []
    problems: List[Dict[str, object]] = []
    if not dry_run:
        out_dir.mkdir(parents=True, exist_ok=True)
    for source in all_sources(src, pattern, problems, counters):
        counters["found"] += 1
        rec: Dict[str, object] = {"source": source.label}
        try:
            raw = source.read()
            sha = hashlib.sha256(raw).hexdigest()
            rec.update(sha256=sha, bytes=len(raw))
            if is_drm_locked(raw):
                rec["result"] = "drm"
            elif not looks_like_mail(raw):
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
                        tmp.write_bytes(raw)
                        os.replace(tmp, target)
                    rec["result"] = "copied"
        except Exception as exc:  # one bad file does not stop the batch
            rec.update(result="failed", error=str(exc))
        counters[str(rec["result"])] += 1
        records.append(rec)
    for rec in problems:                      # a broken zip does not stop the batch either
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
    parser.add_argument("--src", help="folder holding the .mysingle files and/or .zip files of them "
                                      "(default: <batch>/mysingle)")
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
    if counters["drm"]:
        print(f"[DRM] {counters['drm']} files are DRM-locked and were not converted. "
              "Release the DRM first (on a PC with the DRM agent), then run this again.")
    return 1 if counters["failed"] or counters["bad_zip"] or counters["drm"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
