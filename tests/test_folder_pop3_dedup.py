"""Plan F0-3: the same mail from an old-mail folder and from POP3 is archived once."""
from email.message import EmailMessage

import ingest_folder
import ingest_pop3
from mail_routing import MAIL_TABLE, MailRepository, connect, load_enabled_rules
from tests.test_ingest_folder_dry_run import S3FA_RULE, _rules_file


def _raw(subject, message_id, extra_header=None):
    msg = EmailMessage()
    msg["From"] = "a@b.com"
    msg["Subject"] = subject
    msg["Message-ID"] = message_id
    msg["Date"] = "Mon, 01 Jan 2024 10:00:00 +0900"
    if extra_header:
        msg["X-Exported-By"] = extra_header          # the folder copy's bytes differ from POP3's
    msg.set_content("body")
    return msg.as_bytes()


class FakeServer:
    def __init__(self, mailbox):
        self._items = list(mailbox.items())

    def retr(self, no):
        return (b"+OK", self._items[no - 1][1].split(b"\n"), 0)


def _pop3(cfg, mailbox, rules=None):
    server = FakeServer(mailbox)
    uidl_map = {i: uidl for i, (uidl, _) in enumerate(mailbox.items(), 1)}
    counters = ingest_pop3._new_counters()
    ingest_pop3._collect_new_mail(server=server, uidl_map=uidl_map, db_config=cfg,
                                  repository=MailRepository(cfg),
                                  rules=rules or load_enabled_rules(cfg), counters=counters)
    return counters


def _rows(cfg):
    conn = connect(cfg)
    cur = conn.cursor(dictionary=True)
    cur.execute(f"SELECT id, uidl, source_type, route_type, status, route_reason FROM `{MAIL_TABLE}` ORDER BY id")
    rows = cur.fetchall()
    cur.close()
    conn.close()
    return rows


def _folder(tmp_path, files):
    d = tmp_path / "eml"
    d.mkdir(exist_ok=True)
    for name, raw in files.items():
        (d / name).write_bytes(raw)
    return d


def test_message_id_index_exists(db_config):
    conn = connect(db_config)
    cur = conn.cursor()
    cur.execute(f"SHOW INDEX FROM `{MAIL_TABLE}` WHERE Key_name='idx_ae_llm_agent_mail_message_id'")
    assert cur.fetchall()
    cur.close()
    conn.close()


def test_pop3_first_then_folder_is_not_loaded_again(db_config, tmp_path, monkeypatch):
    monkeypatch.setattr(ingest_folder, "DBConfig", lambda: db_config)
    _pop3(db_config, {"u1": _raw("[Inline FA Report] one", "<m1@x>")})
    d = _folder(tmp_path, {"one.eml": _raw("[Inline FA Report] one", "<m1@x>", "export")})
    counters = ingest_folder.main(str(d), str(tmp_path / "out"))
    assert counters["duplicate_mail"] == 1 and counters["new"] == 0
    assert [r["uidl"] for r in _rows(db_config)] == ["u1"]
    assert not list((tmp_path / "out").rglob("*.enriched.eml"))


def test_same_bytes_without_message_id_is_found_by_hash(db_config, tmp_path, monkeypatch):
    monkeypatch.setattr(ingest_folder, "DBConfig", lambda: db_config)
    msg = EmailMessage()
    msg["From"] = "a@b.com"
    msg["Subject"] = "[Inline FA Report] no id"
    msg.set_content("body")
    raw = msg.as_bytes()
    first = ingest_folder.main(str(_folder(tmp_path, {"a.eml": raw})), str(tmp_path / "out"))
    assert first["new"] == 1
    other = tmp_path / "other"
    other.mkdir()
    (other / "copy.eml").write_bytes(raw)
    # same bytes = same pseudo uidl: seen as this file again, not a new row
    again = ingest_folder.main(str(other), str(tmp_path / "out"))
    assert again["existing"] == 1 and len(_rows(db_config)) == 1


def test_folder_first_then_pop3_row_is_marked_not_archived(db_config, tmp_path, monkeypatch):
    monkeypatch.setattr(ingest_folder, "DBConfig", lambda: db_config)
    d = _folder(tmp_path, {"one.eml": _raw("[Inline FA Report] one", "<m2@x>", "export")})
    ingest_folder.main(str(d), str(tmp_path / "out"))
    counters = _pop3(db_config, {"u2": _raw("[Inline FA Report] one", "<m2@x>")})
    assert counters["duplicate_mail"] == 1 and counters["file_routed"] == 0
    rows = _rows(db_config)
    assert [r["source_type"] for r in rows] == ["FOLDER", "POP3"]
    assert rows[1]["status"] == "DUPLICATE_MAIL"
    assert f"id={rows[0]['id']}" in rows[1]["route_reason"]
    assert len(list((tmp_path / "out").rglob("*.enriched.eml"))) == 1


def test_pop3_duplicate_check_only_for_reports(db_config):
    _pop3(db_config, {"u3": _raw("hello", "<m3@x>")})
    counters = _pop3(db_config, {"u4": _raw("hello", "<m3@x>")})     # an ignored mail twice: no check
    assert counters["duplicate_mail"] == 0
    assert [r["status"] for r in _rows(db_config)] == ["IGNORED", "IGNORED"]


def test_ignored_before_its_rule_is_reclassified_by_folder_load(db_config, tmp_path, monkeypatch):
    monkeypatch.setattr(ingest_folder, "DBConfig", lambda: db_config)
    # arrived over POP3 before the S3FA rule existed
    _pop3(db_config, {"u5": _raw("[S3FA Report] early", "<m5@x>")})
    assert _rows(db_config)[0]["status"] == "IGNORED"
    rules = _rules_file(tmp_path, db_config, [S3FA_RULE])
    d = _folder(tmp_path, {"early.eml": _raw("[S3FA Report] early", "<m5@x>", "export")})
    counters = ingest_folder.main(str(d), str(tmp_path / "out"), rules_file=rules)
    assert counters["reclassified"] == 1 and counters["file_completed"] == 1 and counters["new"] == 0
    [row] = _rows(db_config)
    assert row["uidl"] == "u5" and row["route_type"] == "FILE_ARCHIVE" and row["status"] == "COMPLETED"
    assert list((tmp_path / "out" / "s3fa_report").rglob("*.enriched.eml"))


def test_pop3_copy_that_was_never_saved_does_not_block_folder(db_config, tmp_path, monkeypatch):
    monkeypatch.setattr(ingest_folder, "DBConfig", lambda: db_config)
    _pop3(db_config, {"u6": _raw("[Inline FA Report] gone", "<m6@x>")})
    conn = connect(db_config)
    cur = conn.cursor()
    cur.execute(f"UPDATE `{MAIL_TABLE}` SET status='SOURCE_MISSING' WHERE uidl='u6'")
    conn.commit()
    cur.close()
    conn.close()
    d = _folder(tmp_path, {"gone.eml": _raw("[Inline FA Report] gone", "<m6@x>", "export")})
    counters = ingest_folder.main(str(d), str(tmp_path / "out"))
    assert counters["new"] == 1 and counters["file_completed"] == 1


def test_two_pop3_copies_keep_todays_handling(db_config):
    _pop3(db_config, {"u7": _raw("[Inline FA Report] twice", "<m7@x>")})
    counters = _pop3(db_config, {"u8": _raw("[Inline FA Report] twice", "<m7@x>")})
    assert counters["duplicate_mail"] == 0 and counters["file_routed"] == 1
