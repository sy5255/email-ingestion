#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import argparse
import os
import poplib
import signal
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Iterable

from file_archive_queue import (
    archive_file_row,
    find_existing_uidls,
    ingestion_lock,
    list_file_archive_ready,
    mark_file_source_missing,
    should_mark_source_missing,
)
import pipeline_state as ps
import store_to_s3
from mail_routing import (
    DBConfig,
    ensure_schema,
    MailRepository,
    classify_mail,
    load_enabled_rules,
    parse_mail_for_routing,
)


SAVE_ROOT = Path(
    os.getenv(
        "MAIL_ARCHIVE_SAVE_ROOT",
        "/config/work/sharedworkspace/mail_archive",
    )
)

POP3_HOST = os.getenv("POP3_HOST", "pop3.ss.net")
POP3_PORT = int(os.getenv("POP3_PORT", "995"))
POP3_USER = os.getenv("POP3_USER", "ae_agent")
POP3_PASS = os.getenv("POP3_PASSWORD", "")
POP3_USE_SSL = os.getenv("POP3_USE_SSL", "true").strip().lower() in {
    "1",
    "true",
    "yes",
    "y",
    "on",
}
POP3_TIMEOUT_SECONDS = int(os.getenv("POP3_TIMEOUT_SECONDS", "30"))

# 사내 시간 단위 스케줄러의 기본 실행 주기:
# 55분 동안 POP3/DB 큐를 반복 처리하고 3분 동안 유휴 상태로 대기한 뒤 종료합니다.
POLL_SECONDS = int(os.getenv("POLL_SECONDS", "60"))
ACTIVE_WINDOW_SECONDS = int(
    os.getenv("INGESTION_ACTIVE_WINDOW_SECONDS", str(55 * 60))
)
REST_WINDOW_SECONDS = int(
    os.getenv("INGESTION_REST_WINDOW_SECONDS", str(3 * 60))
)
RUN_ONCE = os.getenv("RUN_ONCE", "false").strip().lower() in {
    "1",
    "true",
    "yes",
    "y",
    "on",
}

MAILBOX_KEY = os.getenv("MAILBOX_KEY", POP3_USER or "default")
MAX_RETRY_COUNT = int(os.getenv("MAX_RETRY_COUNT", "3"))
STALE_PROCESSING_MINUTES = int(os.getenv("STALE_PROCESSING_MINUTES", "15"))
FILE_ARCHIVE_BATCH_SIZE = int(os.getenv("FILE_ARCHIVE_BATCH_SIZE", "100"))
FILE_ARCHIVE_SOURCE_MISSING_GRACE_MINUTES = int(
    os.getenv("FILE_ARCHIVE_SOURCE_MISSING_GRACE_MINUTES", "10")
)
FILE_ARCHIVE_MODE = os.getenv("FILE_ARCHIVE_MODE", "NIGHT").strip().upper()
# NIGHT 모드 자동 저장 시간대(서버 로컬 시각, 시작 시 포함 ~ 끝 시 미포함). 기본 04:00 ~ 05:00
# 이 시간대의 일반 실행(python ingest_pop3.py)은 수집 후 FILE_ARCHIVE 저장 대기열까지 처리합니다.
# 시작과 끝을 같게 두면 자동 저장을 끕니다.
FILE_ARCHIVE_AUTO_START_HOUR = int(os.getenv("FILE_ARCHIVE_AUTO_START_HOUR", "4"))
FILE_ARCHIVE_AUTO_END_HOUR = int(os.getenv("FILE_ARCHIVE_AUTO_END_HOUR", "5"))

INGESTION_LOCK_NAME = os.getenv(
    "INGESTION_LOCK_NAME",
    "email_ingestion_pop3",
).strip()
INGESTION_LOCK_WAIT_SECONDS = int(os.getenv("INGESTION_LOCK_WAIT_SECONDS", "0"))

VALID_FILE_ARCHIVE_MODES = {"REALTIME", "NIGHT", "DISABLED"}
STOP_EVENT = threading.Event()


def _handle_stop_signal(signum: int, _frame: Any) -> None:
    print(f"[STOP_SIGNAL] signal={signum}")
    STOP_EVENT.set()


def _validate_settings() -> None:
    missing = []
    if not POP3_HOST:
        missing.append("POP3_HOST")
    if not POP3_USER:
        missing.append("POP3_USER")
    if not POP3_PASS:
        missing.append("POP3_PASSWORD")
    if missing:
        raise RuntimeError(f"Missing required settings: {', '.join(missing)}")
    if FILE_ARCHIVE_MODE not in VALID_FILE_ARCHIVE_MODES:
        raise RuntimeError(
            "FILE_ARCHIVE_MODE must be REALTIME, NIGHT, or DISABLED"
        )
    for name, hour in (
        ("FILE_ARCHIVE_AUTO_START_HOUR", FILE_ARCHIVE_AUTO_START_HOUR),
        ("FILE_ARCHIVE_AUTO_END_HOUR", FILE_ARCHIVE_AUTO_END_HOUR),
    ):
        if not 0 <= hour <= 23:
            raise RuntimeError(f"{name} must be between 0 and 23")
    if FILE_ARCHIVE_BATCH_SIZE < 1:
        raise RuntimeError("FILE_ARCHIVE_BATCH_SIZE must be at least 1")
    if FILE_ARCHIVE_SOURCE_MISSING_GRACE_MINUTES < 0:
        raise RuntimeError(
            "FILE_ARCHIVE_SOURCE_MISSING_GRACE_MINUTES must be 0 or greater"
        )
    if not INGESTION_LOCK_NAME or len(INGESTION_LOCK_NAME) > 64:
        raise RuntimeError("INGESTION_LOCK_NAME must contain 1 to 64 characters")
    if INGESTION_LOCK_WAIT_SECONDS < 0:
        raise RuntimeError("INGESTION_LOCK_WAIT_SECONDS must be 0 or greater")
    if POLL_SECONDS < 1:
        raise RuntimeError("POLL_SECONDS must be at least 1")
    if ACTIVE_WINDOW_SECONDS < 1:
        raise RuntimeError("INGESTION_ACTIVE_WINDOW_SECONDS must be at least 1")
    if REST_WINDOW_SECONDS < 0:
        raise RuntimeError("INGESTION_REST_WINDOW_SECONDS must be 0 or greater")


def _now() -> datetime:
    return datetime.now()


def in_auto_archive_window(now: datetime) -> bool:
    """서버 시각이 자동 저장 시간대(시작 시 포함 ~ 끝 시 미포함)인지. 자정을 넘는 구간도 지원."""
    start, end = FILE_ARCHIVE_AUTO_START_HOUR, FILE_ARCHIVE_AUTO_END_HOUR
    if start == end:
        return False
    if start < end:
        return start <= now.hour < end
    return now.hour >= start or now.hour < end


def _connect_pop3():
    client_cls = poplib.POP3_SSL if POP3_USE_SSL else poplib.POP3
    server = client_cls(
        POP3_HOST,
        POP3_PORT,
        timeout=POP3_TIMEOUT_SECONDS,
    )
    server.user(POP3_USER)
    server.pass_(POP3_PASS)
    return server


def _load_uidl_map(server: Any) -> Dict[int, str]:
    _ok, uidl_lines, _size = server.uidl()
    uidl_map: Dict[int, str] = {}
    for line in uidl_lines:
        parts = line.decode("utf-8", errors="replace").split(maxsplit=1)
        if len(parts) != 2:
            continue
        uidl_map[int(parts[0])] = parts[1]
    return uidl_map


def _retrieve_raw_mail(server: Any, message_no: int) -> bytes:
    _ok, raw_lines, _size = server.retr(message_no)
    return b"\r\n".join(raw_lines) + b"\r\n"


# S3 upload right after each archive pass (store_to_s3.py). Short, so a pass that has a large
# backlog to upload still gets back to collecting new mail within minutes.
STORE_BUDGET_PER_RUN_SEC = int(os.getenv("STORE_BUDGET_PER_RUN_SEC", "300"))


_S3_OFF_REPORTED = False
# Set when a pass stopped on the same error over and over: a setting or the store, not a mail. The
# rest of this run (the night loop passes every 60 seconds) leaves S3 alone instead of failing more.
_S3_PAUSED_REASON = ""


def _store_archived_to_s3(db_config: DBConfig, counters: Dict[str, int]) -> None:
    """Upload what the archive step saved. Never fails the ingestion run."""
    global _S3_PAUSED_REASON
    if _S3_PAUSED_REASON:
        return
    try:
        result = store_to_s3.run_once(
            ps.DBConfig(host=db_config.host, port=db_config.port, database=db_config.database,
                        user=db_config.user, password=db_config.password),
            time_budget_sec=STORE_BUDGET_PER_RUN_SEC,
        )
    except Exception as exc:
        counters["s3_store_error"] += 1
        print(f"[S3_STORE_ERROR] {type(exc).__name__}: {exc}")
        return
    if result.get("disabled"):
        global _S3_OFF_REPORTED
        if not _S3_OFF_REPORTED:          # once per process: the night loop passes every 60 seconds
            _S3_OFF_REPORTED = True
            print(f"[S3_STORE_OFF] S3_STORE_ENABLED is not true (environment or {store_to_s3.ENV_FILE}); "
                  "upload skipped")
        return
    if not result:
        print("[S3_STORE_BUSY] another S3 upload run (store_to_s3.py) is active; this pass skipped it")
        return
    if result.get("s3_unreachable") and len(result) == 1:
        counters["s3_unreachable"] += 1
        print("[S3_STORE_UNREACHABLE] S3 not reachable; nothing claimed, the next pass tries again")
        return
    if result.get("misconfigured"):
        counters["s3_store_error"] += 1
        missing = ", ".join(store_to_s3.missing_settings(store_to_s3.settings()))   # names only, never values
        print(f"[S3_STORE_ERROR] S3_STORE_ENABLED=true but S3 settings are missing or wrong: {missing}")
        return
    if result.get("stopped_on_repeated_error"):
        _S3_PAUSED_REASON = "the same error on several mails in a row"
        print("[S3_STORE_STOPPED] the same S3 error on several mails in a row; S3 upload is off for the rest "
              "of this run. See the warnings above, fix the setting, then reset with: python store_reset.py")
    for key in ("stored", "reused", "retry", "failed", "s3_unreachable", "local_deleted"):
        counters[key if key.startswith("s3_") else f"s3_{key}"] += int(result.get(key, 0) or 0)
    print("[S3_STORE] " + " ".join(f"{key}={value}" for key, value in sorted(result.items())))


def _new_counters() -> Dict[str, int]:
    return {
        "new": 0,
        "api_routed": 0,
        "file_routed": 0,
        "ignored": 0,
        "conflict": 0,
        "existing": 0,
        "duplicate_mail": 0,
        "file_completed": 0,
        "file_source_missing": 0,
        "file_source_missing_deferred": 0,
        "claim_skipped": 0,
        "failed": 0,
        "s3_stored": 0,
        "s3_reused": 0,
        "s3_retry": 0,
        "s3_failed": 0,
        "s3_store_error": 0,
        "s3_unreachable": 0,
        "s3_local_deleted": 0,
    }


def _collect_new_mail(
    *,
    server: Any,
    uidl_map: Dict[int, str],
    db_config: DBConfig,
    repository: MailRepository,
    rules: Iterable[Dict[str, Any]],
    counters: Dict[str, int],
) -> None:
    rules = list(rules)
    existing_uidls = find_existing_uidls(db_config, uidl_map.values())
    counters["existing"] += len(existing_uidls)

    for message_no in sorted(uidl_map, reverse=True):
        uidl = uidl_map[message_no]
        if uidl in existing_uidls:
            continue

        try:
            raw_mail = _retrieve_raw_mail(server, message_no)
            parsed = parse_mail_for_routing(raw_mail)
            decision = classify_mail(parsed, rules)
            # A report already loaded from an old-mail folder (ingest_folder.py) gets a row so
            # it is not fetched again, but is not archived a second time (plan F0-3).
            same = (
                repository.find_same_mail(message_id=parsed.message_id, raw_hash=parsed.raw_hash)
                if decision.route_type == "FILE_ARCHIVE" else None
            )
            # Only a copy that came from a folder load. Two POP3 copies (a recalled and resent
            # mail) keep today's handling: the first may never have been saved.
            if same is not None and (same.get("route_type") != "FILE_ARCHIVE"
                                     or same.get("source_type") != "FOLDER"):
                same = None
            request_id = repository.insert_routed_mail(
                uidl=uidl,
                mailbox_key=MAILBOX_KEY,
                source_type="POP3",
                parsed=parsed,
                decision=decision,
                same_as=same,
            )
            counters["new"] += 1
            if same is not None:
                counters["duplicate_mail"] += 1
                print(f"[DUPLICATE_MAIL] id={request_id} uidl={uidl} same_as={same['id']} by={same['_same_by']}")
                continue

            print(
                f"[ROUTED] id={request_id} uidl={uidl} "
                f"type={decision.route_type} case={decision.route_case} "
                f"rule={decision.rule_key}"
            )

            if decision.route_type == "FILE_ARCHIVE":
                counters["file_routed"] += 1
            elif decision.route_type == "API_ANALYSIS":
                counters["api_routed"] += 1
            elif decision.route_type == "IGNORE":
                counters["ignored"] += 1
            elif decision.route_type == "CONFLICT":
                counters["conflict"] += 1
                print(f"[CONFLICT] id={request_id} reason={decision.reason}")
        except Exception as exc:
            counters["failed"] += 1
            print(f"[MAIL_ERROR] uidl={uidl} -> {exc}")


def _process_file_archive_queue(
    *,
    server: Any,
    uidl_map: Dict[int, str],
    db_config: DBConfig,
    repository: MailRepository,
    counters: Dict[str, int],
) -> None:
    SAVE_ROOT.mkdir(parents=True, exist_ok=True)

    recovered = repository.recover_stale_file_processing(
        STALE_PROCESSING_MINUTES,
        max_retry_count=MAX_RETRY_COUNT,
    )
    if recovered:
        print(f"[RECOVERED] stale FILE_ARCHIVE rows={recovered}")

    rows = list_file_archive_ready(
        db_config,
        limit=FILE_ARCHIVE_BATCH_SIZE,
        max_retry_count=MAX_RETRY_COUNT,
    )
    if not rows:
        print("[FILE_QUEUE] ready=0")
        return

    message_no_by_uidl = {uidl: number for number, uidl in uidl_map.items()}
    print(
        f"[FILE_QUEUE] ready={len(rows)} "
        f"batch_size={FILE_ARCHIVE_BATCH_SIZE}"
    )

    for row in rows:
        request_id = int(row["id"])
        uidl = str(row["uidl"])
        message_no = message_no_by_uidl.get(uidl)

        if message_no is None:
            if should_mark_source_missing(
                row,
                FILE_ARCHIVE_SOURCE_MISSING_GRACE_MINUTES,
            ):
                changed = mark_file_source_missing(
                    db_config,
                    request_id,
                    "POP3 source disappeared before FILE_ARCHIVE save",
                )
                if changed:
                    counters["file_source_missing"] += 1
                    print(f"[SOURCE_MISSING] id={request_id} uidl={uidl}")
                else:
                    counters["claim_skipped"] += 1
            else:
                counters["file_source_missing_deferred"] += 1
                print(
                    f"[SOURCE_MISSING_DEFERRED] id={request_id} uidl={uidl} "
                    f"grace_minutes={FILE_ARCHIVE_SOURCE_MISSING_GRACE_MINUTES}"
                )
            continue

        try:
            raw_mail = _retrieve_raw_mail(server, message_no)
            outcome = archive_file_row(
                repository=repository,
                row=row,
                raw_mail=raw_mail,
                save_root=SAVE_ROOT,
                max_retry_count=MAX_RETRY_COUNT,
            )
            if outcome == "completed":
                counters["file_completed"] += 1
                print(f"[FILE_COMPLETED] id={request_id} uidl={uidl}")
            elif outcome == "claim_skipped":
                counters["claim_skipped"] += 1
                print(f"[CLAIM_SKIP] id={request_id} uidl={uidl}")
            else:
                counters["failed"] += 1
                print(f"[FILE_ERROR] id={request_id} uidl={uidl}")
        except Exception as exc:
            repository.mark_retry(
                request_id,
                str(exc),
                max_retry_count=MAX_RETRY_COUNT,
            )
            counters["failed"] += 1
            print(f"[FILE_ERROR] id={request_id} uidl={uidl} -> {exc}")


def run_once(*, archive_only: bool = False) -> None:
    _validate_settings()

    db_config = DBConfig()
    with ingestion_lock(
        db_config,
        INGESTION_LOCK_NAME,
        INGESTION_LOCK_WAIT_SECONDS,
    ) as acquired:
        if not acquired:
            print(
                "[LOCK_SKIP] another email-ingestion run is active "
                f"lock={INGESTION_LOCK_NAME}"
            )
            return

        ensure_schema(db_config)
        repository = MailRepository(db_config)
        counters = _new_counters()

        if archive_only and FILE_ARCHIVE_MODE == "DISABLED":
            print("[FILE_ARCHIVE_DISABLED] archive-only run skipped")
            return

        rules = []
        if not archive_only:
            rules = load_enabled_rules(db_config)
            if not rules:
                raise RuntimeError(
                    "No enabled rules exist in ae_llm_agent_mail_rule"
                )

        server = _connect_pop3()
        try:
            uidl_map = _load_uidl_map(server)

            if not archive_only:
                _collect_new_mail(
                    server=server,
                    uidl_map=uidl_map,
                    db_config=db_config,
                    repository=repository,
                    rules=rules,
                    counters=counters,
                )

            auto_archive = (
                not archive_only
                and FILE_ARCHIVE_MODE == "NIGHT"
                and in_auto_archive_window(_now())
            )
            should_archive = (
                archive_only
                or FILE_ARCHIVE_MODE == "REALTIME"
                or auto_archive
            )
            if auto_archive:
                print(
                    "[FILE_ARCHIVE_AUTO] auto archive window "
                    f"{FILE_ARCHIVE_AUTO_START_HOUR:02d}:00-"
                    f"{FILE_ARCHIVE_AUTO_END_HOUR:02d}:00"
                )
            if should_archive:
                _process_file_archive_queue(
                    server=server,
                    uidl_map=uidl_map,
                    db_config=db_config,
                    repository=repository,
                    counters=counters,
                )
            elif FILE_ARCHIVE_MODE == "NIGHT":
                print(
                    "[FILE_ARCHIVE_DEFERRED] FILE_ARCHIVE rows remain ROUTED "
                    "until ingest_pop3.py --archive-only runs or the auto archive "
                    f"window {FILE_ARCHIVE_AUTO_START_HOUR:02d}:00-"
                    f"{FILE_ARCHIVE_AUTO_END_HOUR:02d}:00"
                )
            else:
                print(
                    "[FILE_ARCHIVE_DISABLED] FILE_ARCHIVE rows remain in DB "
                    "without filesystem saving"
                )
        finally:
            try:
                server.quit()
            except Exception:
                server.close()

        if should_archive:
            # After the POP3 session is closed: the upload reads the saved folders, not the mailbox.
            _store_archived_to_s3(db_config, counters)

        print(
            f"[{datetime.now().strftime('%Y-%m-%d %H:%M:%S')}] "
            f"operation={'archive' if archive_only else 'collect'} "
            f"archive_mode={FILE_ARCHIVE_MODE} "
            + " ".join(f"{key}={value}" for key, value in counters.items())
        )


def _run_iteration(*, archive_only: bool, iteration: int) -> None:
    print(f"[ITERATION_START] iteration={iteration}")
    try:
        run_once(archive_only=archive_only)
    except Exception as exc:
        # 일시적인 POP3/DB 오류가 발생해도 시간 단위 실행 프로세스는 유지합니다.
        print(f"[ERROR] iteration={iteration} -> {exc}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=(
            "POP3 메일을 DB에 라우팅하고 FILE_ARCHIVE 저장 시점을 "
            "REALTIME 또는 야간 archive-only 실행으로 분리합니다."
        )
    )
    parser.add_argument(
        "--archive-only",
        action="store_true",
        help=(
            "신규 메일 수집 없이 DB의 FILE_ARCHIVE ROUTED/RETRY 행만 "
            "현재 POP3 UIDL과 대조해 저장합니다."
        ),
    )
    args = parser.parse_args()

    signal.signal(signal.SIGTERM, _handle_stop_signal)
    signal.signal(signal.SIGINT, _handle_stop_signal)

    _validate_settings()

    if RUN_ONCE:
        _run_iteration(archive_only=args.archive_only, iteration=1)
        return

    started_at = time.monotonic()
    active_deadline = started_at + ACTIVE_WINDOW_SECONDS
    shutdown_deadline = active_deadline + REST_WINDOW_SECONDS
    iteration = 0

    print(
        "[SCHEDULER_START] "
        f"active_window_seconds={ACTIVE_WINDOW_SECONDS} "
        f"rest_window_seconds={REST_WINDOW_SECONDS} "
        f"poll_seconds={POLL_SECONDS}"
    )

    while not STOP_EVENT.is_set():
        active_remaining = active_deadline - time.monotonic()
        if active_remaining <= 0:
            break

        iteration += 1
        _run_iteration(archive_only=args.archive_only, iteration=iteration)

        active_remaining = active_deadline - time.monotonic()
        if active_remaining <= 0 or STOP_EVENT.is_set():
            break

        wait_seconds = min(POLL_SECONDS, active_remaining)
        print(
            f"[ITERATION_WAIT] iteration={iteration} "
            f"next_poll_seconds={int(wait_seconds)}"
        )
        STOP_EVENT.wait(timeout=wait_seconds)

    if not STOP_EVENT.is_set():
        # 마지막 처리 작업이 55분 경계를 넘긴 경우 휴식 시간을 줄여
        # 전체 프로세스가 시작 후 58분을 기준으로 종료되도록 합니다.
        rest_seconds = max(0.0, shutdown_deadline - time.monotonic())
        print(
            f"[ACTIVE_WINDOW_FINISHED] iterations={iteration} "
            f"rest_seconds={int(rest_seconds)}"
        )
        STOP_EVENT.wait(timeout=rest_seconds)

    elapsed_seconds = time.monotonic() - started_at
    print(
        f"[SCHEDULER_FINISHED] iterations={iteration} "
        f"elapsed_seconds={int(elapsed_seconds)}"
    )


if __name__ == "__main__":
    main()
