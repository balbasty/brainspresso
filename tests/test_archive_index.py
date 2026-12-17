"""
Archive member indexes (`brainspresso.sources.index`): the format, the
keying and stale rules, their attachment to the entries of a harvest,
and `info` / `harvest --dry-run` with and without an index (ABIDE-II
and CoRR, with fixture indexes).
"""

import datetime
import gzip
import io
import json
import logging
import stat
import tarfile
import zipfile
from pathlib import Path

import pytest
from cli_utils import bx
from fake_archive_host import ArchiveHost, tar_bytes, zip_bytes

from brainspresso.bids.select import Selection
from brainspresso.datasets.catalog import load
from brainspresso.datasets.gsp.dataset import GSP
from brainspresso.datasets.indi import dataset as indi_dataset
from brainspresso.datasets.indi.abide.ii.dataset import ABIDE2
from brainspresso.datasets.indi.cobre.dataset import COBRE
from brainspresso.datasets.indi.corr.dataset import CoRR
from brainspresso.datasets.indi.dataset import INDIDataset
from brainspresso.datasets.oasis.ii.dataset import OASIS2
from brainspresso.download import remote
from brainspresso.sources import index as idx
from brainspresso.sources.base import (
    CompositeSource,
    DownloadOptions,
    RemoteEntry,
    StaticURLs,
)
from brainspresso.sources.index import (
    ASSUMED,
    MATCH,
    STALE,
    UNKNOWN,
    ArchiveIndex,
    ArchiveIndexes,
    IndexFileError,
    IndexMember,
    archive_format,
    attach_indexes,
    tar_members,
    zip_members,
)
from brainspresso.sources.s3 import S3Object

UTC = datetime.timezone.utc
WHEN = datetime.datetime(2016, 6, 24, 0, 55, 30, tzinfo=UTC)


def make_index(name="a.tar.gz", size=1000, members=None, **kwargs):
    members = (
        members
        if members is not None
        else [("a/1/x.nii.gz", 10, 0), ("a/2/y.nii.gz", 20, 512)]
    )
    kwargs.setdefault("built", {"date": "2026-11-29", "by": "test"})
    return ArchiveIndex(name, size, members, **kwargs)


# ----------------------------------------------------------------------
#   Format
# ----------------------------------------------------------------------


def test_round_trip(tmp_path):
    index = make_index(
        url="https://host/a.tar.gz", etag='"abc"', last_modified=WHEN
    )
    path = index.dump(tmp_path)
    assert path.name == "a.tar.gz.json.gz"
    assert [p.name for p in tmp_path.iterdir()] == [path.name]  # (atomic)
    back = ArchiveIndex.load(path)
    assert back == index
    assert back.members[1] == IndexMember("a/2/y.nii.gz", 20, 512)
    assert back.format == "tar.gz"
    assert back.uncompressed == 30
    doc = json.loads(gzip.decompress(path.read_bytes()))
    assert doc["schema"] == 1
    assert doc["archive"] == {
        "name": "a.tar.gz",
        "url": "https://host/a.tar.gz",
        "size": 1000,
        "etag": '"abc"',
        "last_modified": "2016-06-24T00:55:30Z",
        "format": "tar.gz",
    }
    assert doc["members"] == [
        ["a/1/x.nii.gz", 10, 0],
        ["a/2/y.nii.gz", 20, 512],
    ]
    # reproducible: the same index gives the same bytes
    assert index.dumps() == back.dumps() == path.read_bytes()


def test_load_rejects(tmp_path):
    index = make_index()
    # another archive's index under this name
    (tmp_path / "b.tar.gz.json.gz").write_bytes(index.dumps())
    with pytest.raises(IndexFileError, match="index of 'a.tar.gz'"):
        ArchiveIndex.load(tmp_path / "b.tar.gz.json.gz")
    # a newer schema, garbage, malformed
    doc = index.to_json()
    doc["schema"] = 2
    with pytest.raises(IndexFileError, match="schema 2"):
        ArchiveIndex.from_json(doc)
    with pytest.raises(IndexFileError, match="gzipped JSON"):
        ArchiveIndex.loads(b"not gzip")
    with pytest.raises(IndexFileError, match="malformed"):
        ArchiveIndex.from_json({"schema": 1, "archive": {"name": "x"}})


def test_indexes_folder(tmp_path, caplog):
    assert not ArchiveIndexes(None)
    assert not ArchiveIndexes(tmp_path / "missing")
    make_index("a.tar.gz").dump(tmp_path)
    make_index("b.zip", members=[]).dump(tmp_path)
    (tmp_path / "c.tar.json.gz").write_bytes(b"garbage")
    (tmp_path / ".d.tar.json.gz.123.part").write_bytes(b"left over")
    indexes = ArchiveIndexes(tmp_path)
    assert indexes.names() == ["a.tar.gz", "b.zip", "c.tar"]
    assert "a.tar.gz" in indexes and len(indexes) == 3
    assert indexes.get("a.tar.gz").size == 1000
    assert indexes.get("nothing.tar") is None
    with caplog.at_level(logging.WARNING):
        assert indexes.get("c.tar") is None
        assert indexes.get("c.tar") is None  # (reported once)
    assert (
        sum(
            "c.tar: archive index ignored" in r.message for r in caplog.records
        )
        == 1
    )
    assert [i.name for i in indexes] == ["a.tar.gz", "b.zip"]
    # a local copy: name and size
    local = tmp_path / "a.tar.gz"
    local.write_bytes(b"x" * 1000)
    assert indexes.for_file(local).name == "a.tar.gz"
    local.write_bytes(b"x" * 999)
    assert indexes.for_file(local) is None


def test_archive_format():
    assert archive_format("ABIDEII-KUL_3.tar.gz") == "tar.gz"
    assert archive_format("COBRE_scan_data.tgz") == "tar.gz"
    assert archive_format("GSP_part1_140630.tar") == "tar"
    assert archive_format("x.TAR.BZ2") == "tar.bz2"
    assert archive_format("x.zip") == "zip"
    assert archive_format("x.csv") is None
    assert archive_format("x.nii.gz") is None


def test_tar_members_offsets_and_types():
    files = {
        "top/1/a.nii.gz": b"a" * 700,
        "top/2/b.txt": b"bb",
        "top/" + "long/" * 30 + "c.txt": b"c",
    }
    folder = tarfile.TarInfo("top/1")
    folder.type = tarfile.DIRTYPE
    link = tarfile.TarInfo("top/link")
    link.type = tarfile.SYMTYPE
    link.linkname = "top/2/b.txt"
    for mode in ("w", "w:gz", "w:bz2"):
        data = tar_bytes(files, mode, extra=[folder, link])
        members = tar_members(io.BytesIO(data))
        assert [m.path for m in members] == list(files)  # regular files
        assert [m.size for m in members] == [700, 2, 1]
        raw = tar_bytes(files, "w", extra=[folder, link])
        for m in members:
            # the offset is that of the member's header (uncompressed)
            info = tarfile.TarInfo.frombuf(
                raw[m.offset : m.offset + 512], "utf-8", "surrogateescape"
            )
            if info.type not in (tarfile.GNUTYPE_LONGNAME, tarfile.XHDTYPE):
                assert info.name == m.path


def test_zip_members():
    data = zip_bytes({"top/a.txt": b"aaa", "top/b/c.txt": b"c"})
    buf = io.BytesIO(data)
    with zipfile.ZipFile(buf, "a") as zf:  # (a link is dropped)
        link = zipfile.ZipInfo("top/link")
        link.external_attr = (stat.S_IFLNK | 0o777) << 16
        zf.writestr(link, "top/a.txt")
    data = buf.getvalue()
    members = zip_members(io.BytesIO(data))
    assert [(m.path, m.size) for m in members] == [
        ("top/a.txt", 3),
        ("top/b/c.txt", 1),
    ]
    assert data[members[0].offset : members[0].offset + 4] == b"PK\x03\x04"


# ----------------------------------------------------------------------
#   Keying and stale rules
# ----------------------------------------------------------------------


def test_match_rules():
    index = make_index(size=1000, etag='"abc"', last_modified=WHEN)
    # the size first
    assert index.match() == UNKNOWN
    assert index.match(999, '"abc"', WHEN) == STALE
    # the ETag when both have one (weak prefix and quotes ignored)...
    assert index.match(1000, '"abc"') == MATCH
    assert index.match(1000, 'W/"abc"') == MATCH
    assert index.match(1000, '"xyz"', WHEN) == STALE
    # ... it decides alone
    assert index.match(1000, '"abc"', WHEN.replace(year=2020)) == MATCH
    # else the Last-Modified time (to the second, any time zone)
    later = WHEN + datetime.timedelta(seconds=1)
    assert index.match(1000, None, WHEN) == MATCH
    assert index.match(1000, None, "Fri, 24 Jun 2016 00:55:30 GMT") == MATCH
    assert (
        index.match(
            1000,
            None,
            WHEN.astimezone(datetime.timezone(datetime.timedelta(hours=2))),
        )
        == MATCH
    )
    assert index.match(1000, None, later) == STALE
    # else the size alone
    assert index.match(1000) == ASSUMED
    assert make_index(size=1000).match(1000, '"abc"', WHEN) == ASSUMED
    assert (
        make_index(size=1000, last_modified=WHEN).match(1000, '"zzz"', WHEN)
        == MATCH
    )
    status, why = index.compare(1000, '"x"')
    assert status == STALE and "ETag" in why


def test_attach_absent_unchanged():
    entries = [RemoteEntry("a.tar.gz", "http://h/a.tar.gz", size=1000)]
    out = attach_indexes(entries, None)
    assert out == entries and out[0] is entries[0]
    assert "index" not in out[0].meta
    # a source without indexes: entries untouched, even lazily
    gen = (e for e in entries)
    assert StaticURLs({}).attach_indexes(gen) is gen


def test_attach_match_stale_unknown(tmp_path, caplog):
    make_index("a.tar.gz", etag='"abc"').dump(tmp_path)
    make_index("b.tar.gz", size=50).dump(tmp_path)
    make_index("c.tar.gz").dump(tmp_path)
    indexes = ArchiveIndexes(tmp_path)
    a = RemoteEntry(
        "x/a.tar.gz", "http://h/a.tar.gz", size=1000, meta={"etag": '"abc"'}
    )
    b = RemoteEntry("b.tar.gz", "http://h/b.tar.gz", size=51)
    b2 = RemoteEntry("again/b.tar.gz", "http://h/b.tar.gz", size=51)
    c = RemoteEntry("c.tar.gz", "http://h/c.tar.gz")  # no size
    d = RemoteEntry("d.csv", "http://h/d.csv")
    with caplog.at_level(logging.DEBUG, logger="brainspresso"):
        out = attach_indexes([a, b, b2, c, d], indexes, source="nitrc")
    assert out[0].meta["index"].name == "a.tar.gz"
    assert out[0].meta["index_match"] == MATCH
    assert "index" not in a.meta and out[0] is not a  # (a copy)
    assert "index" not in out[1].meta and "index" not in out[2].meta
    # not checked (no size, no probe): attached, marked as such
    assert out[3].meta["index_match"] == UNKNOWN and out[4] is d
    stale = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(stale) == 1  # one warning per archive
    assert stale[0].message.startswith(
        "nitrc: b.tar.gz: the bundled index does not match"
    )
    assert "size 51 instead of 50" in stale[0].message
    assert any(
        "c.tar.gz: the bundled index is not checked" in r.message
        for r in caplog.records
    )


@pytest.fixture
def host():
    server = ArchiveHost().start()
    yield server
    server.stop()


def test_attach_probe(host, tmp_path):
    data = tar_bytes({"a/1/x.nii.gz": b"x"})
    url = host.put("a.tar.gz", data)
    etag = host.files["a.tar.gz"]["etag"]
    make_index("a.tar.gz", size=len(data), etag=etag).dump(tmp_path)
    entry = RemoteEntry("a.tar.gz", url)
    out = attach_indexes([entry], ArchiveIndexes(tmp_path), probe=True)
    assert out[0].meta["index_match"] == MATCH
    assert out[0].size == len(data) and out[0].meta["etag"] == etag
    assert out[0].mtime is not None
    assert [m for m, *_ in host.requests] == ["HEAD"]
    assert entry.size is None  # (unchanged)
    # a host that does not answer (404): not checked, no error
    gone = RemoteEntry("a.tar.gz", f"{host.url}/files/gone.tar.gz")
    out = attach_indexes([gone], ArchiveIndexes(tmp_path), probe=True)
    assert out[0].meta["index_match"] == UNKNOWN


def test_source_dry_run(host, tmp_path, capsys):
    data = tar_bytes({"a/1/x.nii.gz": b"x" * 10, "a/2/y.nii.gz": b"y"})
    url = host.put("a.tar.gz", data)
    folder = tmp_path / "index"
    make_index(
        "a.tar.gz",
        size=len(data),
        members=[
            ("a/1/x.nii.gz", 10, 0),
            ("a/2/y.nii.gz", 1, 1024),
            ("a/README", 5, 2048),
        ],
        etag=host.files["a.tar.gz"]["etag"],
    ).dump(folder)
    indexes = ArchiveIndexes(folder, lambda p, a: p[1] if len(p) > 2 else None)
    source = StaticURLs({"raw": [url]}).with_indexes(indexes)
    source.harvest(
        tmp_path / "ds",
        Selection(sub={"2"}),
        options=DownloadOptions(dry_run=True),
    )
    out = capsys.readouterr().out
    assert not (tmp_path / "ds").exists()
    assert [m for m, *_ in host.requests] == ["HEAD"]  # no GET
    assert f"{len(data)} Bytes" in out.splitlines()[0]  # (its size)
    assert "Indexed archives (members for this selection):" in out
    assert "a.tar.gz (" in out
    assert "2 of 3 members, 6 Bytes uncompressed, 1 of 2 subjects" in out
    assert "index of 2026-11-29" in out
    # every subject
    source.harvest(
        tmp_path / "ds", None, options=DownloadOptions(dry_run=True)
    )
    assert "3 of 3 members" in capsys.readouterr().out


def test_source_archives():
    source = StaticURLs(
        {
            "raw": [
                "http://h/a.tar.gz",
                "http://h/b.tgz",
                RemoteEntry("c.zip", "http://h/c.zip", meta={"x": 1}),
            ],
            "fs": ["http://h/a.tar.gz"],
            "meta": ["http://h/p.csv"],
        }
    )
    archives = {e.name: e for e in source.archives()}
    assert list(archives) == ["a.tar.gz", "b.tgz", "c.zip"]
    assert archives["a.tar.gz"].meta["keys"] == ("raw", "fs")
    assert archives["c.zip"].meta == {"x": 1, "keys": ("raw",)}
    assert source.urls["raw"][2].meta == {"x": 1}  # (copies)
    both = CompositeSource(StaticURLs({"raw": ["http://h/a.tar.gz"]}), source)
    assert [e.name for e in both.archives()] == ["a.tar.gz", "b.tgz", "c.zip"]


def test_s3_entries_carry_etag():
    entry = S3Object("k", 1, etag='"abc-2"').entry("http://h/k")
    assert entry.meta == {"key": "k", "etag": '"abc-2"'}
    assert S3Object("k", 1).entry("http://h/k").meta == {"key": "k"}


# ----------------------------------------------------------------------
#   Datasets: `info` and `harvest --dry-run` (fixture indexes)
# ----------------------------------------------------------------------

KUL = [
    ("ABIDEII-KUL_3/29658/session_1/anat_1/anat.nii.gz", 5242880, 1536),
    ("ABIDEII-KUL_3/29658/session_1/rest_1/rest.nii.gz", 9000000, 5245440),
    ("ABIDEII-KUL_3/29659/session_1/anat_1/anat.nii.gz", 5242880, 14246400),
    ("ABIDEII-KUL_3/README.txt", 100, 19489792),
]


@pytest.fixture
def abide2_index(tmp_path, monkeypatch):
    folder = tmp_path / "index"
    monkeypatch.setattr(ABIDE2, "index_folder", lambda self: folder)
    return folder


def test_abide2_info(abide2_index, capsys):
    bx("abide2", "info")
    before = capsys.readouterr().out
    assert "archive indexes" not in before  # no index: as today
    make_index("ABIDEII-KUL_3.tar.gz", 3776905385, KUL).dump(abide2_index)
    bx("abide2", "info")
    out = capsys.readouterr().out
    assert out.startswith(before)
    lines = out[len(before) :].splitlines()
    n = len(ABIDE2().sources()["nitrc"].archives())
    assert lines[0] == (
        f"  archive indexes: 1 of {n} archives (built "
        f"2026-11-29), not checked against the hosts"
    )
    assert lines[1].startswith(
        f"    raw: 1 of {n} archives, 3.8 GB, 4 members, "
    )
    assert lines[1].endswith("uncompressed, 2 subjects")
    assert lines[2].startswith("      ABIDEII-KUL_3.tar.gz: 3.8 GB, ")


def test_abide2_dry_run(abide2_index, tmp_path, monkeypatch, capsys, caplog):
    def no_probe(entries, insecure=False):
        raise AssertionError("no request without an index")

    monkeypatch.setattr(idx, "probe_entries", no_probe)
    bx("abide2", "harvest", tmp_path / "data", "--site", "KUL", "--dry-run")
    before = capsys.readouterr().out
    assert "Indexed archives" not in before
    assert "2 files, 0 Bytes" in before

    make_index(
        "ABIDEII-KUL_3.tar.gz",
        3776905385,
        KUL,
        etag='"e11f00a9-535fba089c480"',
    ).dump(abide2_index)
    host = {
        "size": 3776905385,
        "etag": '"e11f00a9-535fba089c480"',
        "last_modified": WHEN,
    }
    asked = []

    def probe(entries, insecure=False):
        asked.extend(e.name for e in entries)
        assert insecure is True  # (NITRC's default)
        return [dict(host) for _ in entries]

    monkeypatch.setattr(idx, "probe_entries", probe)
    bx("abide2", "harvest", tmp_path / "data", "--site", "KUL", "--dry-run")
    out = capsys.readouterr().out
    assert asked == ["ABIDEII-KUL_3.tar.gz"]
    assert "2 files, 3.8 GB" in out
    assert (
        "  ABIDEII-KUL_3.tar.gz (3.8 GB): 4 of 4 members, 19.5 MB "
        "uncompressed, 2 of 2 subjects; index of 2026-11-29"
    ) in out
    assert not (tmp_path / "data").exists()

    # stale: one warning, and the archive is as without an index
    host["etag"] = '"replaced"'
    with caplog.at_level(logging.WARNING):
        bx(
            "abide2",
            "harvest",
            tmp_path / "data",
            "--site",
            "KUL",
            "--dry-run",
        )
    out = capsys.readouterr().out
    assert "Indexed archives" not in out
    warnings = [
        r.message
        for r in caplog.records
        if "does not match the host copy" in r.message
    ]
    assert len(warnings) == 1 and "ABIDEII-KUL_3.tar.gz" in warnings[0]


def test_corr_dry_run_selection(tmp_path, monkeypatch, capsys):
    folder = tmp_path / "index"
    monkeypatch.setattr(CoRR, "index_folder", lambda self: folder)
    make_index(
        "BMB_1_0003001_0003042.tar.gz",
        2000,
        [
            ("0003001/session_1/anat_1/anat.nii.gz", 100, 0),
            ("0003001/session_1/rest_1/rest.nii.gz", 200, 1024),
            ("0003002/session_1/anat_1/anat.nii.gz", 100, 2048),
            ("README", 1, 4096),
        ],
    ).dump(folder)
    make_index(
        "BMB_1_0003044_0003064.tar.gz",
        1000,
        [
            ("0003044/session_1/anat_1/anat.nii.gz", 100, 0),
        ],
    ).dump(folder)
    # the host gives sizes only: the index is assumed to match
    sizes = {
        "BMB_1_0003001_0003042.tar.gz": 2000,
        "BMB_1_0003044_0003064.tar.gz": 1000,
    }
    monkeypatch.setattr(
        idx,
        "probe_entries",
        lambda entries, insecure=False: [
            {"size": sizes[e.name], "etag": None, "last_modified": None}
            for e in entries
        ],
    )
    bx(
        "corr",
        "harvest",
        tmp_path / "data",
        "--source",
        "nitrc",
        "--site",
        "BMB",
        "--sub",
        "3001",
        "--dry-run",
    )
    out = capsys.readouterr().out
    assert (
        "BMB_1_0003001_0003042.tar.gz (2.0 kB): 3 of 4 members, "
        "301 Bytes uncompressed, 1 of 2 subjects; index of 2026-11-29 "
        "(size checked only)"
    ) in out
    assert (
        "BMB_1_0003044_0003064.tar.gz (1.0 kB): 0 of 1 member, "
        "0 Bytes uncompressed, 0 of 1 subject (none selected)"
    ) in out
    assert "2 indexed archives, 3.0 kB: 3 members, 301 Bytes" in out

    bx("corr", "info")
    out = capsys.readouterr().out
    assert "    raw: 2 of " in out and ", 3 subjects" in out
    assert (
        "      BMB_1_0003044_0003064.tar.gz: 1.0 kB, 1 member, "
        "100 Bytes uncompressed, 1 subject" in out
    )


def test_index_subjects_of_datasets():
    corr, abide2, cobre = CoRR(), ABIDE2(), COBRE()
    rng = "BMB_1_0003001_0003042.tar.gz"
    # CoRR: the tarballs hold `<id>/session_<n>/...` (or below a site)
    assert (
        corr.index_subject(
            ("0003001", "session_1", "anat_1", "anat.nii.gz"), rng
        )
        == "3001"
    )
    assert (
        corr.index_subject(
            ("BMB_1", "0003001", "session_1", "anat_1", "anat.nii.gz"), rng
        )
        == "3001"
    )
    assert corr.index_subject(("BMB_1", "README"), rng) is None
    assert corr.index_subject(("0003001",), rng) is None  # (a file)
    # ... or a subject's scans, of the one subject the name gives
    utah = "Utah_2_0026017_part1.tar.gz"
    assert (
        corr.index_subject(("session_6", "rest_10", "rest.nii"), utah)
        == "26017"
    )
    assert (
        corr.index_subject(
            ("session_6", "rest_10", "rest.nii"), "XHCUMS_0025982.tar.gz"
        )
        == "25982"
    )
    assert (
        corr.index_subject(("session_6", "rest_10", "rest.nii"), rng) is None
    )
    assert (
        abide2.index_subject(
            ("ABIDEII-KUL_3", "29658", "session_1", "anat_1", "anat.nii.gz"),
            "x",
        )
        == "29658"
    )
    assert (
        abide2.index_subject(("ABIDEII-KUL_3", "29658", "notes.txt"), "x")
        is None
    )
    assert (
        cobre.index_subject(
            ("COBRE", "40000", "session_1", "anat_1", "mprage.nii.gz"), "x"
        )
        == "0040000"
    )
    assert cobre.index_subject(("COBRE", "README"), "x") is None
    # by default: subjects unknown
    assert GSP().index_subject(("a", "b"), "x") is None
    assert not GSP().archive_indexes().knows_subjects
    assert not OASIS2().archive_indexes()  # (none bundled)


def test_host_down_probe_is_not_checked(tmp_path):
    make_index("a.tar.gz").dump(tmp_path)
    entry = RemoteEntry("a.tar.gz", "http://127.0.0.1:9/a.tar.gz")
    out = attach_indexes([entry], ArchiveIndexes(tmp_path), probe=True)
    assert out[0].meta["index_match"] == UNKNOWN and out[0].size is None
    lines = idx.dry_run_lines(out)
    assert lines[1].endswith("(not checked against the host)")


def test_corr_utah_parts_name_their_subject(tmp_path, monkeypatch, capsys):
    folder = tmp_path / "index"
    monkeypatch.setattr(CoRR, "index_folder", lambda self: folder)
    for part in (1, 2):
        make_index(
            f"Utah_2_0026017_part{part}.tar.gz",
            1000,
            [("session_6/rest_10/rest.nii", 100, 0)],
        ).dump(folder)
    monkeypatch.setattr(
        idx,
        "probe_entries",
        lambda entries, insecure=False: [
            {"size": 1000, "etag": None, "last_modified": None}
            for e in entries
        ],
    )
    bx(
        "corr",
        "harvest",
        tmp_path / "data",
        "--source",
        "nitrc",
        "--site",
        "Utah",
        "--sub",
        "3001",
        "--dry-run",
    )
    out = capsys.readouterr().out
    assert (
        "Utah_2_0026017_part1.tar.gz (1.0 kB): 0 of 1 member, 0 Bytes "
        "uncompressed, 0 of 1 subject (none selected)"
    ) in out
    bx(
        "corr",
        "harvest",
        tmp_path / "data",
        "--source",
        "nitrc",
        "--site",
        "Utah",
        "--sub",
        "26017",
        "--dry-run",
    )
    out = capsys.readouterr().out
    assert "Utah_2_0026017_part2.tar.gz (1.0 kB): 1 of 1 member, " in out


def test_etag_without_size():
    index = make_index(size=1000, etag='"abc"')
    assert index.match(None, '"abc"') == MATCH
    assert index.match(None, '"xyz"') == STALE
    assert index.match(None, None, WHEN) == UNKNOWN
    assert make_index().match(None, '"abc"') == UNKNOWN


UNSAFE = ["../evil", "/abs/x", "C:/x", "a\\b", "a//b"]


def test_unsafe_names_are_not_selected(tmp_path, capsys):
    index = make_index(
        members=[("a/1/x", 10, 0)]
        + [(name, 1, 512 * (i + 1)) for i, name in enumerate(UNSAFE)]
    )
    assert [m.path for m in index.unsafe] == UNSAFE
    assert not index.members[0].unsafe

    def subject(parts, archive):
        return parts[1] if len(parts) > 2 else None

    assert [m.path for m in index.select(subject)] == ["a/1/x"]
    assert [m.path for m in index.select(subject, Selection(sub={"1"}))] == [
        "a/1/x"
    ]
    assert list(index.subjects(subject)) == ["1"]
    entry = RemoteEntry(
        "a.tar.gz", meta={"index": index, "index_match": MATCH}
    )
    line = idx.dry_run_lines([entry], None, subject)[1]
    assert "1 of 6 members, 10 Bytes uncompressed" in line
    assert "5 members of unsafe names skipped" in line
    index.dump(tmp_path)
    lines = idx.info_lines(ArchiveIndexes(tmp_path, subject))
    assert lines[-1].endswith("1 subject (5 of unsafe names)")


def test_probe_one_line_dead_host_budget(host, tmp_path, monkeypatch, caplog):
    calls = []
    stat = remote.RemoteFile.stat

    async def counted(self, strict=False):
        calls.append(self.url.geturl())
        return await stat(self, strict)

    monkeypatch.setattr(remote.RemoteFile, "stat", counted)
    monkeypatch.setattr(idx, "PROBE_JOBS", 1)
    dead = [
        RemoteEntry(f"{n}.tar", f"http://127.0.0.1:9/{n}.tar") for n in "abc"
    ]
    with caplog.at_level(logging.INFO):
        out = idx.probe_entries(dead)
    assert out == [None, None, None]
    assert len(calls) == 1  # (the host is not asked again)
    assert [
        r.message for r in caplog.records if r.message.startswith("Checking")
    ] == ["Checking 3 indexed archives against the host"]
    # a host that does not answer in time: the budget ends the probe
    host.delay = 5
    url = host.put("slow.tar", b"x")
    calls.clear()
    out = idx.probe_entries([RemoteEntry("slow.tar", url)], budget=0.3)
    assert out == [None]


def test_indi_info_prints_indexes(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(
        indi_dataset, "collect", lambda project, **kw: ([], None)
    )
    monkeypatch.setattr(INDIDataset, "index_folder", lambda self: tmp_path)
    make_index("x.tar.gz").dump(tmp_path)
    bx("sald", "info")
    out = capsys.readouterr().out
    assert "  archive indexes: 1 archive (built 2026-11-29)" in out
    assert "    (no source): 1 archive, " in out


def test_index_folder_per_dataset():
    folders = {
        name: load(name).index_folder()
        for name in ("sald", "slim", "nki-rs", "corr", "abide2")
    }
    paths = {k: Path(str(v)).as_posix() for k, v in folders.items()}
    assert paths["sald"].endswith("datasets/indi/sald/index/sald")
    assert paths["slim"].endswith("datasets/indi/slim/index/slim")
    assert paths["nki-rs"].endswith("datasets/indi/nki_rs/index/nki-rs")
    assert paths["corr"].endswith("datasets/indi/corr/index/corr")
    assert paths["abide2"].endswith("datasets/indi/abide/ii/index/abide2")
    assert len(set(paths.values())) == len(paths)
