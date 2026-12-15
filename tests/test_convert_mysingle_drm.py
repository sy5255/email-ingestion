"""DRM-locked .mysingle files are reported as `drm`, not as `not_mail`, and nothing is written."""
import zipfile

import convert_mysingle as cm

MAIL = b"From: a@example.com\r\nSubject: t\r\nDate: Mon, 14 Dec 2026 09:00:00 +0900\r\n\r\nbody\r\n"
DRM = b"<## NASCA DRM FILE - VER1.00 ##>" + bytes(range(256)) * 4


def test_is_drm_locked():
    assert cm.is_drm_locked(DRM)
    assert cm.is_drm_locked(b"\xef\xbb\xbf" + DRM)
    assert not cm.is_drm_locked(MAIL)
    assert not cm.is_drm_locked(b"random bytes")


def test_drm_counted_separately_in_zip(tmp_path):
    src = tmp_path / "src"
    src.mkdir()
    with zipfile.ZipFile(src / "22Y.zip", "w") as zf:
        zf.writestr("a.mysingle", DRM)
        zf.writestr("b.mysingle", MAIL)
        zf.writestr("c.mysingle", b"not a mail at all")
    out = tmp_path / "eml"
    counters = cm.convert(src, out, tmp_path / "log.jsonl")
    assert counters["drm"] == 1
    assert counters["copied"] == 1
    assert counters["not_mail"] == 1
    assert len(list(out.glob("*.eml"))) == 1


def test_main_exits_1_and_explains(tmp_path, capsys):
    src = tmp_path / "src"
    src.mkdir()
    (src / "x.mysingle").write_bytes(DRM)
    rc = cm.main(["--site", "IFA", "--batch", "t1", "--root", str(tmp_path / "root"),
                  "--src", str(src), "--dry-run"])
    out = capsys.readouterr().out
    assert rc == 1
    assert "drm=1" in out
    assert "[DRM]" in out
