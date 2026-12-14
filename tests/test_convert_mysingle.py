import json

import convert_mysingle as cm

MAIL = (b"From: a@example.com\r\nSubject: [S3FA Report] test\r\nMessage-ID: <1@x>\r\n"
        b"Date: Mon, 14 Dec 2026 10:00:00 +0900\r\n\r\nbody\r\n")


def _batch(tmp_path):
    paths = cm.batch_paths(tmp_path, "S3FA", "b1")
    paths["src"].mkdir(parents=True)
    return paths


def test_copies_bytes_unchanged_with_hash_suffix(tmp_path):
    paths = _batch(tmp_path)
    (paths["src"] / "one.mysingle").write_bytes(MAIL)
    counters = cm.convert(paths["src"], paths["eml"], paths["log"])
    assert counters["copied"] == 1
    [out] = list(paths["eml"].iterdir())
    assert out.suffix == ".eml" and out.name.startswith("one__")
    assert out.read_bytes() == MAIL


def test_same_name_in_two_folders_does_not_overwrite(tmp_path):
    paths = _batch(tmp_path)
    for sub, extra in (("a", b"1"), ("b", b"2")):
        (paths["src"] / sub).mkdir()
        (paths["src"] / sub / "same.mysingle").write_bytes(MAIL + extra)
    counters = cm.convert(paths["src"], paths["eml"], paths["log"])
    assert counters["copied"] == 2
    assert len(list(paths["eml"].iterdir())) == 2


def test_duplicate_bytes_copied_once_and_rerun_finds_existing(tmp_path):
    paths = _batch(tmp_path)
    (paths["src"] / "x.mysingle").write_bytes(MAIL)
    (paths["src"] / "y.MYSINGLE").write_bytes(MAIL)
    first = cm.convert(paths["src"], paths["eml"], paths["log"])
    assert first["copied"] == 1 and first["duplicate"] == 1
    second = cm.convert(paths["src"], paths["eml"], paths["log"])
    assert second["copied"] == 0 and second["exists"] == 1


def test_not_mail_is_skipped_and_logged(tmp_path):
    paths = _batch(tmp_path)
    (paths["src"] / "bad.mysingle").write_bytes(b"\x00\x01binary junk")
    counters = cm.convert(paths["src"], paths["eml"], paths["log"])
    assert counters["not_mail"] == 1 and counters["copied"] == 0
    lines = [json.loads(l) for l in paths["log"].read_text(encoding="utf-8").splitlines()]
    assert lines[0]["result"] == "not_mail"


def test_dry_run_writes_nothing(tmp_path):
    paths = _batch(tmp_path)
    (paths["src"] / "one.mysingle").write_bytes(MAIL)
    counters = cm.convert(paths["src"], paths["eml"], paths["log"], dry_run=True)
    assert counters["copied"] == 1
    assert not paths["eml"].exists() and not paths["log"].exists()


def test_cli_rejects_bad_site(tmp_path):
    import pytest
    with pytest.raises(SystemExit):
        cm.main(["--site", "../x", "--batch", "b1", "--root", str(tmp_path)])
