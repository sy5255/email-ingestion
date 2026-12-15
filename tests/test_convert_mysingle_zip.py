"""convert_mysingle.py: .mysingle files inside .zip files (and a zip inside a zip) become .eml."""
import io
import json
import zipfile

import convert_mysingle as cm

MAIL = (b"From: a@example.com\r\nSubject: [S3FA Report] test\r\nMessage-ID: <1@x>\r\n"
        b"Date: Mon, 14 Dec 2026 10:00:00 +0900\r\n\r\nbody\r\n")


def _batch(tmp_path):
    paths = cm.batch_paths(tmp_path, "S3FA", "b1")
    paths["src"].mkdir(parents=True)
    return paths


def _zip_bytes(members):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, data in members.items():
            zf.writestr(name, data)
    return buf.getvalue()


def test_mysingle_inside_zips_become_eml(tmp_path):
    paths = _batch(tmp_path)
    (paths["src"] / "2020.zip").write_bytes(_zip_bytes({
        "folder/a.mysingle": MAIL + b"1",
        "folder/sub/b.MYSINGLE": MAIL + b"2",
        "readme.txt": b"not a mail file name",
    }))
    (paths["src"] / "loose.mysingle").write_bytes(MAIL + b"3")
    counters = cm.convert(paths["src"], paths["eml"], paths["log"])
    assert counters["zips"] == 1 and counters["found"] == 3 and counters["copied"] == 3
    names = sorted(p.name.split("__")[0] for p in paths["eml"].iterdir())
    assert names == ["a", "b", "loose"]
    out = next(p for p in paths["eml"].iterdir() if p.name.startswith("a__"))
    assert out.read_bytes() == MAIL + b"1"
    # the zip's other files are not unpacked anywhere
    assert not any(p.name == "readme.txt" for p in tmp_path.rglob("*"))
    logged = [json.loads(l)["source"] for l in paths["log"].read_text(encoding="utf-8").splitlines()]
    assert any(s.endswith("2020.zip!folder/a.mysingle") for s in logged)


def test_zip_inside_zip(tmp_path):
    paths = _batch(tmp_path)
    inner = _zip_bytes({"c.mysingle": MAIL + b"inner"})
    (paths["src"] / "outer.zip").write_bytes(_zip_bytes({"part1.zip": inner, "d.mysingle": MAIL + b"outer"}))
    counters = cm.convert(paths["src"], paths["eml"], paths["log"])
    assert counters["copied"] == 2
    assert sorted(p.name.split("__")[0] for p in paths["eml"].iterdir()) == ["c", "d"]


def test_rerun_and_same_mail_in_zip_and_folder(tmp_path):
    paths = _batch(tmp_path)
    (paths["src"] / "x.zip").write_bytes(_zip_bytes({"m.mysingle": MAIL}))
    (paths["src"] / "m.mysingle").write_bytes(MAIL)      # same bytes outside the zip
    first = cm.convert(paths["src"], paths["eml"], paths["log"])
    assert first["copied"] == 1 and first["duplicate"] == 1
    second = cm.convert(paths["src"], paths["eml"], paths["log"])
    assert second["copied"] == 0 and second["exists"] == 1


def test_korean_names_from_windows_zip_tools(tmp_path):
    paths = _batch(tmp_path)
    raw = "보고서.mysingle".encode("cp949")
    placeholder = b"X" * (len(raw) - len(b".mysingle")) + b".mysingle"
    # zipfile itself would write a UTF-8 flagged name: put the cp949 bytes in by hand, as
    # Korean Windows zip tools do (no UTF-8 flag)
    data = _zip_bytes({placeholder.decode("ascii"): MAIL}).replace(placeholder, raw)
    (paths["src"] / "k.zip").write_bytes(data)
    cm.convert(paths["src"], paths["eml"], paths["log"])
    [out] = list(paths["eml"].iterdir())
    assert out.name.startswith("보고서__")


def test_broken_zip_is_reported_and_others_continue(tmp_path):
    paths = _batch(tmp_path)
    (paths["src"] / "broken.zip").write_bytes(b"not a zip")
    (paths["src"] / "ok.zip").write_bytes(_zip_bytes({"a.mysingle": MAIL}))
    counters = cm.convert(paths["src"], paths["eml"], paths["log"])
    assert counters["bad_zip"] == 1 and counters["copied"] == 1
    assert cm.main(["--site", "S3FA", "--batch", "b1", "--root", str(tmp_path), "--dry-run"]) == 1


def test_dry_run_reads_zip_but_writes_nothing(tmp_path):
    paths = _batch(tmp_path)
    (paths["src"] / "x.zip").write_bytes(_zip_bytes({"a.mysingle": MAIL, "b.mysingle": b"no headers here"}))
    counters = cm.convert(paths["src"], paths["eml"], paths["log"], dry_run=True)
    assert counters["found"] == 2 and counters["copied"] == 1 and counters["not_mail"] == 1
    assert not paths["eml"].exists() and not paths["log"].exists()
