import json
from email.message import EmailMessage

import pytest

import ingest_folder
from mail_routing import MAIL_TABLE, connect, load_enabled_rules


def _raw(subject, message_id):
    msg = EmailMessage()
    msg["From"] = "a@b.com"
    msg["Subject"] = subject
    msg["Message-ID"] = message_id
    msg["Date"] = "Mon, 01 Jan 2024 10:00:00 +0900"
    msg.set_content("body")
    return msg.as_bytes()


def _folder(tmp_path):
    d = tmp_path / "eml"
    d.mkdir()
    (d / "a.eml").write_bytes(_raw("[Inline FA Report] one", "<a@x>"))
    (d / "b.eml").write_bytes(_raw("[S3FA Report] two", "<b@x>"))
    (d / "c.eml").write_bytes(_raw("hello", "<c@x>"))
    return d


S3FA_RULE = {
    "rule_key": "file_s3fa_report_v1", "route_type": "FILE_ARCHIVE", "route_case": "S3FA_REPORT",
    "priority": 100,
    "match_config_json": {"subject": {"operator": "contains_any", "values": ["s3fa report"], "prefix_len": 50},
                          "banned_before_match": ["re:", "fw:"]},
    "action_config_json": {"site": "S3FA", "report_kind": "s3fa_report", "save_root_subdir": "s3fa_report",
                           "version_tag": "ver3", "overwrite_policy": "skip", "save_raw_separately": True},
}


def _rules_file(tmp_path, db_config=None, extra=()):
    rules = []
    if db_config is not None:
        for r in load_enabled_rules(db_config):
            rules.append({k: r[k] for k in ("id", "rule_key", "route_type", "route_case", "priority",
                                            "rule_version", "match_config_json", "action_config_json")})
    rules.extend(extra)
    path = tmp_path / "rules.json"
    path.write_text(json.dumps(rules, ensure_ascii=False), encoding="utf-8")
    return str(path)


def _count(cfg):
    conn = connect(cfg)
    cur = conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM `{MAIL_TABLE}`")
    n = cur.fetchone()[0]
    cur.close()
    conn.close()
    return n


def test_dry_run_writes_nothing_and_counts(db_config, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(ingest_folder, "DBConfig", lambda: db_config)
    d = _folder(tmp_path)
    out = tmp_path / "out"
    result = ingest_folder.main(str(d), str(out), dry=True)
    assert _count(db_config) == 0 and not out.exists()
    assert result["by_route"] == {"FILE_ARCHIVE": 1, "IGNORE": 2}
    assert result["by_site"] == {"IFA/inline_fa_report": 1}
    assert result["actions"]["insert"] == 3
    printed = capsys.readouterr().out
    assert "[S3FA Report] two" not in printed          # subjects hidden by default


def test_rules_file_and_expect_site(db_config, tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(ingest_folder, "DBConfig", lambda: db_config)
    d = _folder(tmp_path)
    rules = _rules_file(tmp_path, db_config, [S3FA_RULE])
    result = ingest_folder.main(str(d), str(tmp_path / "out"), dry=True, rules_file=rules,
                                expect_site="s3fa", show_subjects=True)
    assert result["by_site"] == {"IFA/inline_fa_report": 1, "S3FA/s3fa_report": 1}
    assert result["notes"]["other_site"] == 1
    lines = [l.strip() for l in capsys.readouterr().out.splitlines()]
    assert any(l.startswith("[OTHER_SITE] IFA: a.eml") for l in lines)    # listed with --show-subjects


def test_ignore_with_keyword_is_flagged(db_config, tmp_path, monkeypatch):
    monkeypatch.setattr(ingest_folder, "DBConfig", lambda: db_config)
    d = tmp_path / "eml"
    d.mkdir()
    (d / "x.eml").write_bytes(_raw("RE: [Inline FA Report] answer", "<x@x>"))
    result = ingest_folder.main(str(d), str(tmp_path / "out"), dry=True)
    assert result["by_route"] == {"IGNORE": 1}
    assert result["notes"]["ignore_keyword"] == 1


def test_dry_run_sees_rows_already_loaded(db_config, tmp_path, monkeypatch):
    monkeypatch.setattr(ingest_folder, "DBConfig", lambda: db_config)
    d = _folder(tmp_path)
    ingest_folder.main(str(d), str(tmp_path / "out"))
    result = ingest_folder.main(str(d), str(tmp_path / "out"), dry=True)
    assert result["actions"] == {"existing_uidl": 3}


def test_no_db_dry_run_needs_only_rules(tmp_path, monkeypatch):
    def no_db():
        raise AssertionError("DB must not be opened")
    monkeypatch.setattr(ingest_folder, "DBConfig", no_db)
    d = _folder(tmp_path)
    rules = _rules_file(tmp_path, None, [S3FA_RULE])
    result = ingest_folder.main(str(d), str(tmp_path / "out"), dry=True, rules_file=rules, use_db=False)
    assert result["by_site"] == {"S3FA/s3fa_report": 1}


def test_missing_input_dir_stops(tmp_path):
    with pytest.raises(SystemExit):
        ingest_folder.main(str(tmp_path / "nope"), str(tmp_path / "out"), dry=True)
