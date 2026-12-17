"""
Archive indexes that decide what a harvest fetches (I3): archives that
hold no selected subject are skipped, and a `--sub` that no archive
holds is an error before any download, only from trusted indexes
("match", or "assumed" for a local copy that the harvest keeps); real
harvests check an index (one HEAD) only when it may decide something;
without an index, the requests are those of today.
"""

import json
import logging
import re
from pathlib import Path

import pytest
from cli_utils import bx
from fake_archive_host import ArchiveHost, tar_bytes
from humanize import naturalsize

from brainspresso.bids.layout import Layout
from brainspresso.bids.select import Selection
from brainspresso.cli import main
from brainspresso.datasets.catalog import load
from brainspresso.datasets.gsp.dataset import GSP
from brainspresso.datasets.indi.abide.ii.dataset import ABIDE2
from brainspresso.datasets.indi.cobre.dataset import COBRE
from brainspresso.datasets.indi.corr.dataset import CoRR
from brainspresso.datasets.ixi.dataset import IXI
from brainspresso.datasets.oasis.i.dataset import OASIS1
from brainspresso.datasets.oasis.ii.dataset import OASIS2
from brainspresso.datasets.options import SubjectOptions
from brainspresso.errors import UsageError
from brainspresso.sources import index as idx
from brainspresso.sources.base import (
    CompositeSource,
    DownloadOptions,
    RemoteEntry,
    StaticURLs,
)
from brainspresso.sources.index import (
    ASSUMED,
    LOCAL,
    MATCH,
    UNKNOWN,
    ArchiveIndex,
    ArchiveIndexes,
    plan_archives,
)


def subject(parts, archive):
    """`<archive>/<sub>/<file>`: the subject is the second part."""
    return parts[1] if len(parts) > 2 else None


def make_index(name, members, size=1000, **kwargs):
    kwargs.setdefault("built", {"date": "2026-11-29", "by": "test"})
    return ArchiveIndex(
        name, size, [(m, 10, 512 * i) for i, m in enumerate(members)], **kwargs
    )


def attached(index, match=MATCH, copy=None):
    meta = {"index": index, "index_match": match}
    if copy:
        meta["index_copy"] = copy
    return RemoteEntry(index.name, f"http://h/{index.name}", meta=meta)


A = make_index("a.tar.gz", ["a/1/x.nii.gz", "a/2/x.nii.gz"])
B = make_index("b.tar.gz", ["b/3/x.nii.gz"])


# ----------------------------------------------------------------------
#   Decisions (no request)
# ----------------------------------------------------------------------


@pytest.mark.parametrize(
    "match, copy, skipped",
    [
        (MATCH, None, True),  # size and a validator agree
        (ASSUMED, LOCAL, True),  # the local copy that is kept
        (ASSUMED, None, False),  # a host size alone: not enough
        (UNKNOWN, None, False),  # not checked
    ],
)
def test_skip_per_match_state(match, copy, skipped):
    indexes = ArchiveIndexes(None, subject)
    entries = [attached(A, match, copy), attached(B, match, copy)]
    kept, out, found = plan_archives(entries, indexes, Selection(sub={"1"}))
    assert [e.name for e in out] == (["b.tar.gz"] if skipped else [])
    assert [e.name for e in kept] == (
        ["a.tar.gz"] if skipped else ["a.tar.gz", "b.tar.gz"]
    )
    assert found is None  # (not a complete source)


def test_no_skip_without_selection_index_or_subjects():
    indexes = ArchiveIndexes(None, subject)
    entries = [attached(A), attached(B)]
    # no subject selection, or only sessions
    for selection in (None, Selection(ses={"1"})):
        assert plan_archives(entries, indexes, selection)[1] == []
    # stale or absent: no index attached
    bare = [RemoteEntry("b.tar.gz", "http://h/b.tar.gz")]
    assert plan_archives(
        bare, indexes, Selection(sub={"1"}), complete=True
    ) == (bare, [], None)
    # subjects unknown (a dataset without `index_subject`)
    assert plan_archives(
        entries, ArchiveIndexes(None), Selection(sub={"1"}), complete=True
    )[1:] == ([], None)
    # a dataset that never skips (IXI): `--sub` errors only
    noskip = ArchiveIndexes(None, subject, skip=False)
    assert plan_archives(entries, noskip, Selection(sub={"1"}), complete=True)[
        1:
    ] == ([], {"1", "2", "3"})


def test_exclude_sub_skips_archives_of_excluded_subjects_only():
    indexes = ArchiveIndexes(None, subject)
    entries = [attached(A), attached(B)]
    _, out, _ = plan_archives(entries, indexes, Selection(exclude_sub={"3"}))
    assert [e.name for e in out] == ["b.tar.gz"]
    _, out, _ = plan_archives(entries, indexes, Selection(exclude_sub={"1"}))
    assert out == []


def test_members_of_no_subject_keep_their_archive():
    readme = make_index("c.tar.gz", ["c/4/x.nii.gz", "c/README"])
    table = make_index("d.tar.gz", ["d/5/x.nii.gz", "d/phenotypes.csv"])
    entries = [attached(readme), attached(table)]
    selection = Selection(sub={"9"})
    # default: a member of no subject may be needed (unsure: kept)
    assert (
        plan_archives(entries, ArchiveIndexes(None, subject), selection)[1]
        == []
    )

    # the dataset says which ones a key needs: the tables, for "meta"
    def needs(parts, archive, wants):
        return parts[-1].endswith(".csv") and wants("meta")

    indexes = ArchiveIndexes(None, subject, needs)
    _, out, _ = plan_archives(
        entries, indexes, selection, lambda key: key == "raw"
    )
    assert [e.name for e in out] == ["c.tar.gz", "d.tar.gz"]
    _, out, _ = plan_archives(
        entries, indexes, selection, lambda key: key in ("raw", "meta")
    )
    assert [e.name for e in out] == ["c.tar.gz"]
    # a member of an unsafe name is never extracted: never needed
    evil = make_index("e.tar.gz", ["e/6/x.nii.gz", "../evil.csv"])
    _, out, _ = plan_archives([attached(evil)], indexes, selection)
    assert [e.name for e in out] == ["e.tar.gz"]


def test_subjects_of_complete_sources():
    indexes = ArchiveIndexes(None, subject)
    csv = RemoteEntry("p.csv", "http://h/p.csv")
    entries = [attached(A), attached(B), csv]
    selection = Selection(sub={"1", "9"})
    kept, out, found = plan_archives(
        entries, indexes, selection, complete=True
    )
    assert found == {"1", "2", "3"}
    assert [e.name for e in kept] == ["a.tar.gz", "p.csv"]
    # an archive without an index, or one not trusted: no subjects
    bare = RemoteEntry("z.tar.gz", "http://h/z.tar.gz")
    assert (
        plan_archives(entries + [bare], indexes, selection, complete=True)[2]
        is None
    )
    assert (
        plan_archives(
            [attached(A), attached(B, ASSUMED)],
            indexes,
            selection,
            complete=True,
        )[2]
        is None
    )
    # only `--exclude-sub`: nothing to check
    assert (
        plan_archives(
            entries, indexes, Selection(exclude_sub={"1"}), complete=True
        )[2]
        is None
    )
    # no archive at all: nothing to check
    assert plan_archives([csv], indexes, selection, complete=True)[2] is None


def test_decisive_entries():
    indexes = ArchiveIndexes(None, subject)
    found = {0: A, 1: B}
    entries = [attached(A, UNKNOWN), attached(B, UNKNOWN)]
    # nothing to decide without a subject selection
    assert idx.decisive(entries, found, indexes, None) == []
    # B may be skipped; A holds a selected subject
    assert idx.decisive(entries, found, indexes, Selection(sub={"1"})) == [1]
    # every archive indexed and a subject in none: all of them
    assert idx.decisive(
        entries, found, indexes, Selection(sub={"9"}), complete=True
    ) == [0, 1]
    assert (
        idx.decisive(
            entries, found, indexes, Selection(sub={"1", "3"}), complete=True
        )
        == []
    )
    # subjects unknown: nothing
    assert (
        idx.decisive(
            entries,
            found,
            ArchiveIndexes(None),
            Selection(sub={"9"}),
            complete=True,
        )
        == []
    )


# ----------------------------------------------------------------------
#   Real harvests on a fake host
# ----------------------------------------------------------------------


@pytest.fixture
def host():
    server = ArchiveHost().start()
    yield server
    server.stop()


class Archives(StaticURLs):
    """Archives and a table (the subjects are in the archives)."""

    def subjects_in_archives(self):
        return True


def serve(host, folder, index=("a", "b")):
    """Serve a.tar.gz (subjects 1, 2), b.tar.gz (3), p.csv; index some."""
    files = {
        "a": {"a/1/x.nii.gz": b"1", "a/2/x.nii.gz": b"2"},
        "b": {"b/3/x.nii.gz": b"3"},
    }
    urls = []
    for name, members in files.items():
        data = tar_bytes(members)
        urls.append(host.put(f"{name}.tar.gz", data))
        if name in index:
            ArchiveIndex(
                f"{name}.tar.gz",
                len(data),
                [(m, 1, 0) for m in members],
                etag=host.files[f"{name}.tar.gz"]["etag"],
            ).dump(folder)
    urls.append(host.put("p.csv", b"id\n1\n"))
    return {"raw": urls[:2], "meta": urls[2:]}


def requests(host):
    return sorted((m, n) for m, n, _ in host.requests)


def test_without_index_traffic_is_unchanged(host, tmp_path, monkeypatch):
    urls = serve(host, tmp_path / "index", index=())
    log = []
    selection = Selection(sub={"3"})
    plain = Archives(urls)
    plain.harvest(tmp_path / "ds1", selection)
    log.append(requests(host))
    host.requests.clear()
    # an empty index folder is no index
    Archives(urls).with_indexes(
        ArchiveIndexes(tmp_path / "index", subject)
    ).harvest(tmp_path / "ds2", selection)
    log.append(requests(host))
    assert (
        log[0]
        == log[1]
        == [("GET", "a.tar.gz"), ("GET", "b.tar.gz"), ("GET", "p.csv")]
    )
    host.requests.clear()
    # indexes, but no subject selection: no HEAD, everything fetched
    serve(host, tmp_path / "index")
    indexes = ArchiveIndexes(tmp_path / "index", subject)
    Archives(urls).with_indexes(indexes).harvest(tmp_path / "ds3")
    assert requests(host) == log[0]


def test_real_harvest_checks_then_skips(host, tmp_path, caplog):
    urls = serve(host, tmp_path / "index")
    indexes = ArchiveIndexes(tmp_path / "index", subject)
    source = Archives(urls).with_indexes(indexes)
    with caplog.at_level(logging.INFO, logger="brainspresso"):
        source.harvest(tmp_path / "ds", Selection(sub={"3"}))
    # one HEAD for the archive that may be skipped, then the downloads
    assert requests(host) == [
        ("GET", "b.tar.gz"),
        ("GET", "p.csv"),
        ("HEAD", "a.tar.gz"),
    ]
    assert sorted(p.name for p in (tmp_path / "ds").iterdir()) == [
        "b.tar.gz",
        "p.csv",
    ]
    checking = [
        r.message for r in caplog.records if r.message.startswith("Checking")
    ]
    assert checking == ["Checking 1 indexed archive against the host"]
    assert any(
        "1 archive not downloaded, their indexes hold no selected "
        "subject: a.tar.gz" in r.message
        for r in caplog.records
    )


def test_replaced_archive_is_not_skipped(host, tmp_path, caplog):
    urls = serve(host, tmp_path / "index")
    host.put("a.tar.gz", tar_bytes({"a/3/x.nii.gz": b"new"}))  # replaced
    source = Archives(urls).with_indexes(
        ArchiveIndexes(tmp_path / "index", subject)
    )
    with caplog.at_level(logging.WARNING):
        source.harvest(tmp_path / "ds", Selection(sub={"3"}))
    assert ("GET", "a.tar.gz") in requests(host)
    assert any(
        "a.tar.gz: the bundled index does not match" in r.message
        for r in caplog.records
    )


def test_unchecked_index_is_not_skipped(host, tmp_path):
    urls = serve(host, tmp_path / "index")
    host.no_length.add("a.tar.gz")  # HEAD: no size, no ETag
    source = Archives(urls).with_indexes(
        ArchiveIndexes(tmp_path / "index", subject)
    )
    source.harvest(tmp_path / "ds", Selection(sub={"3"}))
    assert ("GET", "a.tar.gz") in requests(host)


def test_early_sub_error_before_any_download(host, tmp_path, caplog):
    urls = serve(host, tmp_path / "index")
    source = Archives(urls).with_indexes(
        ArchiveIndexes(tmp_path / "index", subject)
    )
    with pytest.raises(
        UsageError,
        match=r"No selected subject is in the "
        r"archives of Archives \(archive indexes\): 9",
    ):
        source.harvest(tmp_path / "ds", Selection(sub={"9"}))
    assert requests(host) == [("HEAD", "a.tar.gz"), ("HEAD", "b.tar.gz")]
    assert not (tmp_path / "ds").exists()
    # some selected subjects missing: a warning, the others harvested
    host.requests.clear()
    with caplog.at_level(logging.WARNING):
        source.harvest(tmp_path / "ds", Selection(sub={"1", "9"}))
    assert any(
        "Selected subjects not in the archives of Archives "
        "(archive indexes): 9" in r.message
        for r in caplog.records
    )
    assert ("GET", "b.tar.gz") not in requests(host)


def test_no_early_error_unless_complete_and_all_indexed(host, tmp_path):
    urls = serve(host, tmp_path / "index", index=("a",))
    indexes = ArchiveIndexes(tmp_path / "index", subject)
    # b.tar.gz has no index: it may hold subject 9
    Archives(urls).with_indexes(indexes).harvest(
        tmp_path / "ds1", Selection(sub={"9"})
    )
    assert ("GET", "b.tar.gz") in requests(host)
    # every archive indexed, but a source that may hold other files
    host.requests.clear()
    serve(host, tmp_path / "index")
    StaticURLs(urls).with_indexes(indexes).harvest(
        tmp_path / "ds2", Selection(sub={"9"})
    )
    assert ("GET", "p.csv") in requests(host)
    # a composite with a part that is not complete: the same
    both = CompositeSource(Archives(urls), StaticURLs({"x": []}))
    assert not both.subjects_in_archives()
    assert CompositeSource(Archives(urls)).subjects_in_archives()


def test_local_copy_decides_without_request(tmp_path):
    folder, ds = tmp_path / "index", tmp_path / "ds"
    ds.mkdir()
    for name, sub in (("a.tar.gz", "1"), ("b.tar.gz", "3")):
        (ds / name).write_bytes(b"x" * 1000)
        make_index(name, [f"{name[0]}/{sub}/x.nii.gz"]).dump(folder)
    # an offline host (IXI's original one): only the local copies
    urls = {
        "raw": [f"http://127.0.0.1:9/{n}" for n in ("a.tar.gz", "b.tar.gz")]
    }
    source = Archives(urls).with_indexes(ArchiveIndexes(folder, subject))
    with pytest.raises(UsageError, match="No selected subject"):
        source.harvest(ds, Selection(sub={"9"}))
    entries = source.attach_indexes(source.list(), {}, layout=ds)
    assert [e.meta["index_copy"] for e in entries] == [LOCAL, LOCAL]
    # the copies are downloaded again (`--if-exists overwrite`): not used
    entries = source.attach_indexes(
        source.list(), {"ifexists": "overwrite"}, layout=ds
    )
    assert all("index_copy" not in e.meta for e in entries)
    # a partial copy: not used
    (ds / "b.tar.gz").write_bytes(b"x" * 10)
    entries = source.attach_indexes(source.list(), {}, layout=ds)
    assert "index_copy" not in entries[1].meta


def test_dry_run_reports_skipped_archives(host, tmp_path, capsys):
    urls = serve(host, tmp_path / "index")
    source = Archives(urls).with_indexes(
        ArchiveIndexes(tmp_path / "index", subject)
    )
    source.harvest(
        tmp_path / "ds",
        Selection(sub={"3"}),
        options=DownloadOptions(dry_run=True),
    )
    out = capsys.readouterr().out
    assert [m for m, _ in requests(host)] == ["HEAD", "HEAD"]  # no GET
    listing, report = out.split(
        "Indexed archives (members for this selection):\n"
    )
    assert "a.tar.gz" not in listing and "b.tar.gz" in listing
    size = naturalsize(host.files["a.tar.gz"]["data"].__len__())
    assert report.splitlines() == [
        f"  b.tar.gz ({naturalsize(len(host.files['b.tar.gz']['data']))}):"
        f" 1 of 1 member, 1 Byte uncompressed, 1 of 1 subject",
        f"  a.tar.gz ({size}): skipped, no selected subject in its 2 subjects",
        f"1 indexed archive, "
        f"{naturalsize(len(host.files['b.tar.gz']['data']))}: 1 member, "
        f"1 Byte uncompressed; 1 archive skipped ({size} not downloaded)",
    ]


# ----------------------------------------------------------------------
#   Datasets (fixture indexes, the host check replaced)
# ----------------------------------------------------------------------


def refused(capsys, match, *args):
    """`bx *args` exits with a usage error that matches `match`."""
    with pytest.raises(SystemExit) as e:
        main([str(a) for a in args])
    assert e.value.code == 1
    err = capsys.readouterr().err
    assert re.search(match, err), err


def checked(monkeypatch, sizes, etag='"same"'):
    """Replace the host check: every probed archive matches its index."""
    asked = []

    def probe(entries, insecure=False):
        asked.append([e.name for e in entries])
        return [
            {"size": sizes[e.name], "etag": etag, "last_modified": None}
            for e in entries
        ]

    monkeypatch.setattr(idx, "probe_entries", probe)
    return asked


def dump(folder, members_of: dict, size=1000):
    for name, members in members_of.items():
        make_index(name, members, size, etag='"same"').dump(folder)
    return dict.fromkeys(members_of, size)


def test_sub_offered_only_with_indexes(tmp_path, monkeypatch):
    for cls in (ABIDE2, COBRE, OASIS1, OASIS2):
        assert "subjects" not in cls().groups("harvest")  # (as today)
        monkeypatch.setattr(cls, "index_folder", lambda self: tmp_path)
        make_index("x.tar.gz", ["x/1/y"]).dump(tmp_path)
        assert "subjects" in cls().groups("harvest")
    # a dataset whose subjects are unknown: not with an index either
    monkeypatch.setattr(GSP, "index_folder", lambda self: tmp_path)
    assert "subjects" not in GSP().groups("harvest")
    assert GSP().index_subject(("GSP_part1", "Sub0001_Ses1", "x"), "y") is None
    assert not GSP().archive_indexes().knows_subjects


def test_abide2_skips_parts(tmp_path, monkeypatch, capsys):
    folder = tmp_path / "index"
    monkeypatch.setattr(ABIDE2, "index_folder", lambda self: folder)
    parts = {
        "ABIDEII-KKI_1_29273_29322.tar.gz": [
            "ABIDEII-KKI_1/29273/session_1/anat_1/anat.nii.gz",
            "ABIDEII-KKI_1/README.txt",
        ],
        "ABIDEII-KKI_1_29323_29372.tar.gz": [
            "ABIDEII-KKI_1/29323/session_1/anat_1/anat.nii.gz",
            "ABIDEII-KKI_1/README.txt",
        ],
    }
    asked = checked(monkeypatch, dump(folder, parts))
    bx(
        "abide2",
        "harvest",
        tmp_path / "data",
        "--site",
        "KKI",
        "--sub",
        "29273",
        "--dry-run",
    )
    out = capsys.readouterr().out
    assert asked == [list(parts)]
    # (the README of a part is not read by the roaster: the part goes)
    assert (
        "ABIDEII-KKI_1_29323_29372.tar.gz (1.0 kB): skipped, no "
        "selected subject in its 1 subject; index of 2026-11-29"
    ) in out
    assert "ABIDEII-KKI_1_29273_29322.tar.gz (1.0 kB): 2 of 2 members" in out
    listing = out.split("Indexed archives")[0]
    assert "29323_29372" not in listing and "29273_29322" in listing
    # two of the four parts are not indexed: no `--sub` error
    bx(
        "abide2",
        "harvest",
        tmp_path / "data",
        "--site",
        "KKI",
        "--sub",
        "99999",
        "--dry-run",
    )
    assert "0 of 1 subject" not in capsys.readouterr().out


def test_abide2_early_error(tmp_path, monkeypatch, capsys):
    folder = tmp_path / "index"
    monkeypatch.setattr(ABIDE2, "index_folder", lambda self: folder)
    checked(
        monkeypatch,
        dump(
            folder,
            {
                "ABIDEII-KUL_3.tar.gz": [
                    "ABIDEII-KUL_3/29658/session_1/anat_1/anat.nii.gz"
                ]
            },
        ),
    )
    refused(
        capsys,
        "No selected subject is in the "
        "archives of nitrc .archive indexes.: 99999",
        "abide2",
        "harvest",
        tmp_path / "data",
        "--site",
        "KUL",
        "--sub",
        "99999",
        "--dry-run",
    )
    bx(
        "abide2",
        "harvest",
        tmp_path / "data",
        "--site",
        "KUL",
        "--sub",
        "29658",
        "--dry-run",
    )


def test_corr_keeps_archives_with_other_members(tmp_path, monkeypatch, capsys):
    folder = tmp_path / "index"
    monkeypatch.setattr(CoRR, "index_folder", lambda self: folder)
    checked(
        monkeypatch,
        dump(
            folder,
            {
                "BMB_1_0003001_0003042.tar.gz": [
                    "0003001/session_1/anat_1/anat.nii.gz"
                ],
                "BMB_1_0003044_0003064.tar.gz": [
                    "0003044/session_1/anat_1/anat.nii.gz",
                    "README",
                ],
            },
        ),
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
        "3044",
        "--dry-run",
    )
    out = capsys.readouterr().out
    assert "BMB_1_0003001_0003042.tar.gz (1.0 kB): skipped" in out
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
    # CoRR has no roaster: a member of no subject may be wanted
    assert "skipped" not in out
    assert "BMB_1_0003044_0003064.tar.gz (1.0 kB): 1 of 2 members" in out
    refused(
        capsys,
        "No selected subject.*: 9999",
        "corr",
        "harvest",
        tmp_path / "data",
        "--source",
        "nitrc",
        "--site",
        "BMB",
        "--sub",
        "9999",
        "--dry-run",
    )
    # the bucket lists images (not archives): no error from the indexes
    assert not CoRR().sources()["s3"].subjects_in_archives()


def test_cobre_early_error(tmp_path, monkeypatch, capsys):
    folder = tmp_path / "index"
    monkeypatch.setattr(COBRE, "index_folder", lambda self: folder)
    checked(
        monkeypatch,
        dump(
            folder,
            {
                "COBRE_scan_data.tgz": [
                    "COBRE/0040000/session_1/anat_1/mprage.nii.gz"
                ]
            },
        ),
    )
    refused(
        capsys,
        "No selected subject.*: 0040001",
        "cobre",
        "harvest",
        tmp_path / "data",
        "--sub",
        "40001",
        "--dry-run",
    )
    bx("cobre", "harvest", tmp_path / "data", "--sub", "40000", "--dry-run")
    # meta only: no archive, nothing to check
    bx(
        "cobre",
        "harvest",
        tmp_path / "data",
        "--sub",
        "40001",
        "--keys",
        "meta",
        "--dry-run",
    )


def test_oasis1_skips_discs(tmp_path, monkeypatch, capsys):
    folder = tmp_path / "index"
    monkeypatch.setattr(OASIS1, "index_folder", lambda self: folder)
    checked(
        monkeypatch,
        dump(
            folder,
            {
                "oasis_cross-sectional_disc1.tar.gz": [
                    "disc1/OAS1_0001_MR1/RAW/OAS1_0001_MR1_mpr-1_anon.img",
                    "disc1/OAS1_0002_MR1/RAW/OAS1_0002_MR1_mpr-1_anon.img",
                ],
                "oasis_cross-sectional_disc2.tar.gz": [
                    "disc2/OAS1_0042_MR1/RAW/OAS1_0042_MR1_mpr-1_anon.img",
                    "disc2/OAS1_0042_MR2/RAW/OAS1_0042_MR2_mpr-1_anon.img",
                ],
                "oasis_cs_freesurfer_disc1.tar.gz": [
                    "disc1/OAS1_0001_MR1/mri/aseg.mgz"
                ],
            },
        ),
    )
    bx("oasis1", "harvest", tmp_path / "data", "--sub", "1", "--dry-run")
    out = capsys.readouterr().out
    assert "oasis_cross-sectional_disc2.tar.gz (1.0 kB): skipped" in out
    assert "oasis_cross-sectional_disc1.tar.gz (1.0 kB): 1 of 2" in out
    assert "oasis_cs_freesurfer_disc1.tar.gz (1.0 kB): 1 of 1" in out
    # the FreeSurfer disc 2 is not indexed: no `--sub` error
    bx(
        "oasis1",
        "harvest",
        tmp_path / "data",
        "--discs",
        "1",
        "2",
        "--sub",
        "9999",
        "--dry-run",
    )
    refused(
        capsys,
        "No selected subject.*: 9999",
        "oasis1",
        "harvest",
        tmp_path / "data",
        "--discs",
        "1",
        "2",
        "--keys",
        "raw",
        "--sub",
        "9999",
        "--dry-run",
    )


def test_oasis2_skips_parts(tmp_path, monkeypatch, capsys):
    folder = tmp_path / "index"
    monkeypatch.setattr(OASIS2, "index_folder", lambda self: folder)
    checked(
        monkeypatch,
        dump(
            folder,
            {
                "OAS2_RAW_PART1.tar.gz": [
                    "OAS2_RAW_PART1/OAS2_0001_MR1/RAW/mpr-1.nifti.img"
                ],
                "OAS2_RAW_PART2.tar.gz": [
                    "OAS2_RAW_PART2/OAS2_0100_MR2/RAW/mpr-1.nifti.img"
                ],
            },
        ),
    )
    bx("oasis2", "harvest", tmp_path / "data", "--sub", "100", "--dry-run")
    out = capsys.readouterr().out
    assert "OAS2_RAW_PART1.tar.gz (1.0 kB): skipped" in out
    refused(
        capsys,
        "No selected subject.*: 0002",
        "oasis2",
        "harvest",
        tmp_path / "data",
        "--sub",
        "2",
        "--dry-run",
    )


def test_ixi_errors_but_never_skips(tmp_path, monkeypatch, capsys):
    folder = tmp_path / "index"
    monkeypatch.setattr(IXI, "index_folder", lambda self: folder)
    checked(
        monkeypatch,
        dump(
            folder,
            {
                "IXI-T1.tar": [
                    "IXI002-Guys-0828-T1.nii.gz",
                    "IXI012-HH-1211-T1.nii.gz",
                ],
                "IXI-DTI.tar": ["IXI002-Guys-0828-DTI-00.nii.gz"],
            },
        ),
    )
    bx(
        "ixi",
        "harvest",
        tmp_path / "data",
        "--source",
        "imperial",
        "--keys",
        "T1w",
        "dwi",
        "--sub",
        "12",
        "--dry-run",
    )
    out = capsys.readouterr().out
    assert "skipped" not in out
    assert "IXI-DTI.tar (1.0 kB): 0 of 1 member" in out
    refused(
        capsys,
        "No selected subject.*: 099",
        "ixi",
        "harvest",
        tmp_path / "data",
        "--source",
        "imperial",
        "--keys",
        "T1w",
        "dwi",
        "--sub",
        "99",
        "--dry-run",
    )


def test_index_subjects_of_wired_datasets():
    oasis1, oasis2, ixi = OASIS1(), OASIS2(), IXI()
    disc = "oasis_cross-sectional_disc1.tar.gz"
    assert (
        oasis1.index_subject(
            ("disc1", "OAS1_0001_MR1", "RAW", "OAS1_0001_MR1_mpr-1_anon.img"),
            disc,
        )
        == "0001"
    )
    assert (
        oasis1.index_subject(
            ("disc1", "OAS1_0001_MR2", "mri", "aseg.mgz"), disc
        )
        == "0001"
    )
    assert oasis1.index_subject(("disc1", "README"), disc) is None
    assert (
        oasis2.index_subject(
            ("OAS2_RAW_PART1", "OAS2_0001_MR3", "RAW", "mpr-1.nifti.img"), "x"
        )
        == "0001"
    )
    assert oasis2.index_subject(("OAS2_0001_MR3",), "x") is None
    assert ixi.index_subject(("IXI002-Guys-0828-T1.nii.gz",), "x") == "002"
    assert ixi.index_subject(("bvals.txt",), "x") is None
    # roasters that read members of subjects only: nothing else needed
    for ds in (ABIDE2(), OASIS1(), OASIS2(), COBRE()):
        assert not ds.index_needs(("x", "README"), "x", lambda key: True)
    for ds in (CoRR(), IXI()):
        assert ds.index_needs(("x", "README"), "x", lambda key: True)
    # COBRE: a scan that the roaster reads, in a folder of no subject
    assert COBRE().index_needs(
        ("COBRE", "abc", "session_1", "anat_1", "mprage.nii.gz"),
        "x",
        lambda key: True,
    )
    assert not ixi.archive_indexes().skip and OASIS1().archive_indexes().skip


# ----------------------------------------------------------------------
#   Review fixes
# ----------------------------------------------------------------------


def test_warns_when_the_selection_cannot_be_applied(host, tmp_path, caplog):
    urls = serve(host, tmp_path / "index")
    host.no_length.add("a.tar.gz")  # (its check gives nothing)
    source = Archives(urls).with_indexes(
        ArchiveIndexes(tmp_path / "index", subject)
    )
    with caplog.at_level(logging.WARNING, logger="brainspresso"):
        source.harvest(tmp_path / "ds", Selection(sub={"3", "9"}))
    warnings = [
        r.message for r in caplog.records if r.levelno == logging.WARNING
    ]
    assert warnings == [
        "Archives: the subject selection is not applied to 1 of 2 archives"
        " (no bundled index, or one that does not match the host copy or "
        "could not be checked against it): it is downloaded whole; "
        "selected subjects in none of the checked indexes: 9"
    ]
    assert ("GET", "a.tar.gz") in requests(host)
    # every archive checked: no such warning
    caplog.clear()
    host.no_length.clear()
    with caplog.at_level(logging.WARNING, logger="brainspresso"):
        source.harvest(tmp_path / "ds", Selection(sub={"3"}))
    assert not [r for r in caplog.records if "not applied" in r.message]
    # a host that is down: the same warning, everything downloaded
    caplog.clear()
    down = Archives(
        {"raw": [f"http://127.0.0.1:9/{n}" for n in ("a.tar.gz", "b.tar.gz")]}
    )
    with caplog.at_level(logging.WARNING, logger="brainspresso"):
        entries = down.with_indexes(
            ArchiveIndexes(tmp_path / "index", subject)
        ).attach_indexes(down.list(), {}, selection=Selection(sub={"9"}))
        Archives({}).with_indexes(
            ArchiveIndexes(tmp_path / "index", subject)
        ).select_archives(entries, Selection(sub={"9"}))
    assert any(
        "not applied to 2 of 2 archives" in r.message for r in caplog.records
    )
    # no subject selection: nothing to say
    caplog.clear()
    with caplog.at_level(logging.WARNING, logger="brainspresso"):
        source.select_archives(entries, None)
    assert not caplog.records


def test_size_without_validator_is_checked(tmp_path, monkeypatch):
    make_index("b.tar.gz", ["b/3/x.nii.gz"], etag='"e"').dump(tmp_path)
    make_index("a.tar.gz", ["a/1/x.nii.gz"], etag='"e"').dump(tmp_path)
    asked = []

    def probe(entries, insecure=False):
        asked.extend(e.name for e in entries)
        return [
            {"size": 1000, "etag": '"e"', "last_modified": None}
            for e in entries
        ]

    monkeypatch.setattr(idx, "probe_entries", probe)
    # the listing gives sizes, no validator (a host without ETag)
    entries = [
        RemoteEntry(n, f"http://h/{n}", size=1000)
        for n in ("a.tar.gz", "b.tar.gz")
    ]
    out = idx.attach_indexes(
        entries,
        ArchiveIndexes(tmp_path, subject),
        decide=lambda entries, found: [1],
    )
    assert asked == ["b.tar.gz"]  # (only the decisive one)
    assert [e.meta["index_match"] for e in out] == [ASSUMED, MATCH]
    # one with a validator already: not asked again
    asked.clear()
    entries[1].meta["etag"] = '"e"'
    idx.attach_indexes(
        entries,
        ArchiveIndexes(tmp_path, subject),
        decide=lambda entries, found: [1],
    )
    assert asked == []


def test_composite_local_copy_resolves_through_its_part(tmp_path):
    folder, ds = tmp_path / "index", tmp_path / "ds"
    (ds / "nitrc").mkdir(parents=True)
    (ds / "nitrc" / "a.tar.gz").write_bytes(b"x" * 1000)
    make_index("a.tar.gz", ["a/1/x.nii.gz"]).dump(folder)
    part = Archives({"raw": ["http://127.0.0.1:9/a.tar.gz"]}, folder="nitrc")
    both = CompositeSource(StaticURLs({"meta": []}), part).with_indexes(
        ArchiveIndexes(folder, subject)
    )
    entries = both.attach_indexes(both.list(), {}, layout=ds)
    assert entries[0].meta.get("index_copy") == LOCAL
    assert both.resolve(ds, entries[0]) == ds / "nitrc" / "a.tar.gz"


def test_dry_run_lines_reuse_the_members_per_subject(monkeypatch):
    indexes = ArchiveIndexes(None, subject)
    entries = [attached(A), attached(B)]
    calls = []
    real = ArchiveIndex.subjects

    def counted(self, fn):
        calls.append(self.name)
        return real(self, fn)

    monkeypatch.setattr(ArchiveIndex, "subjects", counted)
    kept, out, _ = plan_archives(entries, indexes, Selection(sub={"1"}))
    lines = idx.dry_run_lines(
        kept, Selection(sub={"1"}), skipped=out, indexes=indexes
    )
    assert sorted(calls) == ["a.tar.gz", "b.tar.gz"]  # (once each)
    assert lines[1].startswith("  a.tar.gz (1.0 kB): 1 of 2 members")


def test_named_discs_and_parts_are_never_skipped(
    tmp_path, monkeypatch, capsys
):
    folder = tmp_path / "index"
    monkeypatch.setattr(OASIS1, "index_folder", lambda self: folder)
    checked(
        monkeypatch,
        dump(
            folder,
            {
                "oasis_cross-sectional_disc1.tar.gz": [
                    "disc1/OAS1_0001_MR1/RAW/OAS1_0001_MR1_mpr-1_anon.img"
                ],
                "oasis_cross-sectional_disc2.tar.gz": [
                    "disc2/OAS1_0042_MR1/RAW/OAS1_0042_MR1_mpr-1_anon.img"
                ],
                "oasis_cross-sectional_disc3.tar.gz": [
                    "disc3/OAS1_0080_MR1/RAW/OAS1_0080_MR1_mpr-1_anon.img"
                ],
            },
        ),
    )
    bx(
        "oasis1",
        "harvest",
        tmp_path / "data",
        "--keys",
        "raw",
        "--discs",
        "1",
        "2",
        "--sub",
        "1",
        "--dry-run",
    )
    out = capsys.readouterr().out
    assert "skipped" not in out  # (disc 2 is named)
    bx(
        "oasis1",
        "harvest",
        tmp_path / "data",
        "--keys",
        "raw",
        "--sub",
        "1",
        "--dry-run",
    )
    out = capsys.readouterr().out
    assert "oasis_cross-sectional_disc2.tar.gz (1.0 kB): skipped" in out
    assert "oasis_cross-sectional_disc3.tar.gz (1.0 kB): skipped" in out

    folder2 = tmp_path / "index2"
    monkeypatch.setattr(OASIS2, "index_folder", lambda self: folder2)
    checked(
        monkeypatch,
        dump(
            folder2,
            {
                "OAS2_RAW_PART1.tar.gz": ["OAS2_0001_MR1/RAW/mpr-1.nifti.img"],
                "OAS2_RAW_PART2.tar.gz": ["OAS2_0100_MR1/RAW/mpr-1.nifti.img"],
            },
        ),
    )
    bx(
        "oasis2",
        "harvest",
        tmp_path / "data2",
        "--parts",
        "1",
        "2",
        "--sub",
        "100",
        "--dry-run",
    )
    assert "skipped" not in capsys.readouterr().out
    bx("oasis2", "harvest", tmp_path / "data2", "--sub", "100", "--dry-run")
    assert "OAS2_RAW_PART1.tar.gz (1.0 kB): skipped" in capsys.readouterr().out


def test_harvest_records_skipped_archives(host, tmp_path):
    urls = serve(host, tmp_path / "index")
    layout = Layout(tmp_path / "ds")
    source = Archives(urls).with_indexes(
        ArchiveIndexes(tmp_path / "index", subject)
    )
    source.harvest(layout, Selection(sub={"3"}))
    record = idx.skipped_archives(layout)
    assert list(record) == ["a.tar.gz"]
    assert record["a.tar.gz"]["subjects"] == ["1", "2"]
    assert record["a.tar.gz"]["source"] == "Archives"
    # a dry run records nothing; a later harvest that fetches it forgets
    source.harvest(layout, None)
    assert idx.skipped_archives(layout) == {}
    assert not (Path(layout.state) / idx.SKIPPED).exists()


@pytest.mark.parametrize(
    "dataset, name, labels",
    [
        ("oasis1", "oasis_cross-sectional_disc2.tar.gz", ["0042"]),
        ("oasis2", "OAS2_RAW_PART2.tar.gz", ["0100"]),
    ],
)
def test_roast_quiet_on_archives_skipped_by_harvest(
    tmp_path, caplog, dataset, name, labels
):
    ds = load(dataset)
    layout = ds.layout(tmp_path / ds.folder)
    Path(layout.source).mkdir(parents=True)
    Path(layout.state).mkdir(parents=True, exist_ok=True)

    def roast(*options):
        caplog.clear()
        with caplog.at_level(logging.INFO, logger="brainspresso"):
            bx(dataset, "roast", tmp_path, "--keys", "raw", *options)
        return [r for r in caplog.records if name in r.getMessage()]

    # not recorded: missing, as before (a warning)
    records = roast("--sub", "1")
    assert [r.levelno for r in records] == [logging.WARNING]
    # skipped by harvest, none of its subjects selected: one info line
    (Path(layout.state) / idx.SKIPPED).write_text(
        json.dumps({name: {"source": "wustl", "subjects": labels}})
    )
    records = roast("--sub", "1")
    assert [r.levelno for r in records] == [logging.INFO]
    assert (
        "not harvested (its index holds no selected subject)"
        in records[0].getMessage()
    )
    # ... but a roast that selects one of them still misses it
    records = roast("--sub", labels[0])
    assert [r.levelno for r in records] == [logging.WARNING]


def test_sub_help_says_what_can_be_decided(tmp_path, monkeypatch):
    helps = SubjectOptions.helps(OASIS1(), "harvest")
    assert "is not downloaded" in helps["sub"]
    monkeypatch.setattr(OASIS1, "index_skip", False)
    helps = SubjectOptions.helps(OASIS1(), "harvest")
    assert (
        "not downloaded" not in helps["sub"]
        and "reported before any download" in helps["sub"]
    )
    assert "exclude_sub" not in helps
    assert SubjectOptions.helps(CoRR(), "harvest") == {}


def test_glob_subjects_of_complete_sources():
    # a glob label is held by the archives whose subjects it matches: no
    # more archive is fetched than for the labels it matches
    indexes = ArchiveIndexes(None, subject)
    entries = [attached(A), attached(B)]
    glob = plan_archives(
        entries, indexes, Selection(sub={"[12]"}), complete=True
    )
    labels = plan_archives(
        entries, indexes, Selection(sub={"1", "2"}), complete=True
    )
    assert glob == labels
    assert [e.name for e in glob[1]] == ["b.tar.gz"]
