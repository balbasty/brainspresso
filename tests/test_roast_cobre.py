"""Characterization tests for the COBRE roast step (on the roast engine)."""

import hashlib
import json
import os

import nibabel as nib
import numpy as np
import pytest
from cli_utils import bx
from roast_utils import (
    LAYOUTS,
    SCOPE_SCENARIOS,
    check_keys_rerun,
    check_scope,
    init_layout,
    layout_of,
    make_tar,
    nii_bytes,
    open_spy,
    raw_file,
    raw_tree,
    read_tsv,
    readme_counts,
)

from brainspresso.actions.locks import FileLock, find_dataset
from brainspresso.bids.layout import Layout
from brainspresso.datasets.indi.cobre import roaster
from brainspresso.datasets.indi.cobre.dataset import COBRE
from brainspresso.datasets.indi.cobre.roaster import roast

CSV = (
    ",Current Age,Gender,Handedness,Subject Type,Diagnosis\n"
    "0040000,20,Male,Right,Patient,295.70 depressed\n"
    "0040001,30,Female,Left,Control,None\n"
    "0040002,Disenrolled,Disenrolled,Disenrolled,Disenrolled,Disenrolled\n"
)


def make_source(root):
    """Write the harvested files of COBRE in `<root>/sourcedata/`."""
    src = root / "sourcedata"
    src.mkdir(parents=True)
    (src / "COBRE_phenotypic_data.csv").write_text(CSV)
    make_tar(
        src / "COBRE_scan_data.tgz",
        {
            "COBRE/0040000/session_1/anat_1/mprage.nii.gz": nii_bytes(),
            "COBRE/0040000/session_1/rest_1/rest.nii.gz": nii_bytes(
                (2, 2, 2, 3), tr=2.0
            ),
            "COBRE/0040001/session_1/anat_1/mprage.nii.gz": nii_bytes(),
        },
        dirs=["COBRE", "COBRE/0040000"],
    )
    return root


@pytest.fixture(params=LAYOUTS)
def root(tmp_path, request):
    root = tmp_path / "COBRE"
    init_layout(root, request.param)
    return make_source(root)


RAW = {
    "sub-0040000/anat/sub-0040000_T1w.nii.gz",
    "sub-0040000/anat/sub-0040000_T1w.json",
    "sub-0040000/func/sub-0040000_task-rest_bold.nii.gz",
    "sub-0040000/func/sub-0040000_task-rest_bold.json",
    "sub-0040001/anat/sub-0040001_T1w.nii.gz",
    "sub-0040001/anat/sub-0040001_T1w.json",
}
META = {
    "README",
    "dataset_description.json",
    "participants.json",
    "participants.tsv",
}
HEADER = [
    "participant_id",
    "age",
    "sex",
    "handedness",
    "patient",
    "icd9",
    "icd9_subtype",
]


def original(root, name="participants.tsv"):
    """Pristine copy of a table (all subjects, before trimming)."""
    return layout_of(root).original(raw_file(root, name))


def test_age_units():
    """`age` in years: BIDS unit "year" (not "years")"""
    for name in ("participants.json",):
        meta = json.loads((roaster.TEMPLATES / name).read_text())
        assert meta["age"]["Units"] == "year"


def test_roast_all(root):
    report = roast(root, keys={"meta", "T1w", "func"}, display=False)
    assert not report.errors
    assert raw_tree(root) == RAW | META
    img = nib.load(
        raw_file(root, "sub-0040000/func/sub-0040000_task-rest_bold.nii.gz")
    )
    assert img.shape == (2, 2, 2, 3)
    assert np.allclose(img.affine, np.diag([2.0, 2.0, 2.0, 1.0]))
    assert json.loads(
        raw_file(root, "sub-0040000/anat/sub-0040000_T1w.json").read_text()
    ) == json.loads((roaster.TEMPLATES / "T1w.json").read_text())


def test_study_readme(tmp_path, caplog):
    """A study gets a README through the engine, after the roaster (its
    title: the name of the raw description, not of the folder): its hash
    in the manifest, `--if-exists` as any output (an edit kept by
    `update`); none if the user has a README of any name or case; none
    in a flat layout"""
    root = tmp_path / "cobre-local"
    init_layout(root, "study")
    make_source(root)
    readme = root / "README"
    roast(root, keys={"meta"}, display=False)
    assert readme.read_text().startswith("# COBRE\n")
    assert "`rawbids/`" in readme.read_text()
    files = json.loads((root / ".brainspresso" / "manifest.json").read_text())[
        "files"
    ]
    assert (
        files["README"]["sha256"]
        == hashlib.sha256(readme.read_bytes()).hexdigest()
    )
    readme.write_text("edited")
    roast(root, keys={"meta"}, ifexists="update", display=False)
    assert readme.read_text() == "edited"
    assert "was edited" in caplog.text
    roast(root, keys={"meta"}, ifexists="overwrite", display=False)
    assert readme.read_text() != "edited"
    readme.unlink()
    (root / "readme.md").write_text("mine")
    report = roast(root, keys={"meta"}, ifexists="overwrite", display=False)
    assert "study" not in report.counts
    assert {p.name for p in root.glob("*") if "eadme" in p.name.lower()} == {
        "readme.md"
    }

    flat = tmp_path / "flat" / "COBRE"
    init_layout(flat, "flat")
    make_source(flat)
    roast(flat, keys={"meta"}, display=False)
    assert (flat / "README").read_text() == (
        roaster.TEMPLATES / "README"
    ).read_text()


@pytest.mark.parametrize(
    "policy", ["skip", "different", "overwrite", "update"]
)
def test_study_readme_of_user_never_written(tmp_path, policy):
    """A `<DS>/README` that we did not write (no hash in the manifest,
    not our text) is the user's: never written or replaced"""
    root = tmp_path / "COBRE"
    init_layout(root, "study")
    make_source(root)
    (root / "README").write_text("my study")
    report = roast(root, keys={"meta"}, ifexists=policy, display=False)
    assert not report.errors
    assert (root / "README").read_text() == "my study"
    assert "study" not in report.counts
    files = json.loads((root / ".brainspresso" / "manifest.json").read_text())[
        "files"
    ]
    assert "README" not in files


BOLD = "sub-0040000/func/sub-0040000_task-rest_bold.json"


def test_bold_sidecar(root):
    """The bold template has no RepetitionTime nor TaskName (REQUIRED):
    TaskName from the name, RepetitionTime from the NIfTI header (of the
    member under `--sidecars only`)"""
    template = json.loads((roaster.TEMPLATES / "bold.json").read_text())
    assert not {"RepetitionTime", "TaskName"} & set(template)
    for policy in ("only", "yes"):
        report = roast(
            root,
            keys={"func"},
            json=policy,
            ifexists="overwrite",
            display=False,
        )
        assert not report.errors, report.errors
        assert json.loads(raw_file(root, BOLD).read_text()) == {
            **template,
            "TaskName": "rest",
            "RepetitionTime": 2.0,
        }


@pytest.mark.parametrize("policy", ["yes", "only"])
def test_bold_sidecar_without_tr(tmp_path, caplog, policy):
    """No usable TR in the header (no time unit; out of range): the TR of
    the COBRE fact sheet (2 s), one warning per roast with a count"""
    root = tmp_path / "COBRE"
    init_layout(root, "flat")
    make_source(root)
    make_tar(
        root / "sourcedata" / "COBRE_scan_data.tgz",
        {
            "COBRE/0040000/session_1/rest_1/rest.nii.gz": nii_bytes(
                (2, 2, 2, 3)
            ),
            "COBRE/0040001/session_1/rest_1/rest.nii.gz": nii_bytes(
                (2, 2, 2, 3), tr=300.0
            ),
        },
    )
    assert "TR: 2 s" in (roaster.TEMPLATES / "README").read_text()
    report = roast(root, keys={"func"}, json=policy, display=False)
    assert not report.errors, report.errors
    template = json.loads((roaster.TEMPLATES / "bold.json").read_text())
    for sub in ("0040000", "0040001"):
        meta = json.loads(
            raw_file(
                root, f"sub-{sub}/func/sub-{sub}_task-rest_bold.json"
            ).read_text()
        )
        assert meta == {**template, "TaskName": "rest", "RepetitionTime": 2.0}
    assert caplog.text.count("without a usable RepetitionTime") == 1
    assert "2 bold image(s)" in caplog.text


def test_participants(root):
    roast(root, display=False)
    rows = read_tsv(raw_file(root, "participants.tsv"))
    assert rows[0] == HEADER
    assert rows[1] == [
        "sub-0040000",
        "20",
        "M",
        "R",
        "Y",
        "295.70",
        "depressed",
    ]
    assert rows[2][:5] == ["sub-0040001", "30", "F", "L", "N"]
    # trimmed to the subjects on disk; the pristine copy has them all
    assert [r[0] for r in rows[1:]] == ["sub-0040000", "sub-0040001"]
    rows = read_tsv(original(root))
    assert [r[0] for r in rows[1:]] == [
        "sub-0040000",
        "sub-0040001",
        "sub-0040002",
    ]
    assert raw_file(root, "participants.tsv").read_bytes() == b"".join(
        line
        for line in original(root).read_bytes().splitlines(keepends=True)
        if b"0040002" not in line
    )


def test_participants_subtype(caplog):
    """The word after a diagnosis code is a subtype only if
    `participants.json` declares it (else n/a, warned once)"""
    levels = json.loads((roaster.TEMPLATES / "participants.json").read_text())[
        "icd9_subtype"
    ]["Levels"]
    assert set(roaster.SUBTYPES) == set(levels)
    row = ["40000", "20", "Male", "Right", "Patient"]
    warned = set()
    assert roaster.participant_row(row + ["295.70 Bipolar"], warned)[-2:] == [
        "295.70",
        "bipolar",
    ]
    assert "WARNING" not in caplog.text
    for _ in range(2):
        assert roaster.participant_row(row + ["295.3 Schizophrenia"], warned)[
            -2:
        ] == ["295.3", "n/a"]
    assert caplog.text.count("is not a subtype") == 1


def test_participants_subtype_warned_per_roast(tmp_path, caplog):
    """The "not a subtype" warning: once per roast, not per process"""
    root = tmp_path / "COBRE"
    init_layout(root, "flat")
    make_source(root)
    (root / "sourcedata" / "COBRE_phenotypic_data.csv").write_text(
        CSV.splitlines(keepends=True)[0]
        + "0040000,20,Male,Right,Patient,295.3 Schizophrenia\n"
        + "0040001,30,Female,Left,Patient,295.3 Schizophrenia\n"
    )
    for _ in range(2):
        roast(root, keys={"meta"}, ifexists="overwrite", display=False)
    assert caplog.text.count("is not a subtype") == 2


def test_participants_meta_only(root):
    """`--keys meta`: the table lists the subjects on disk (none)"""
    roast(root, keys={"meta"}, display=False)
    assert raw_tree(root) == META
    assert read_tsv(raw_file(root, "participants.tsv")) == [HEADER]
    assert len(read_tsv(original(root))) == 4


def test_participants_sub_prefix(root):
    roast(root, keys={"meta"}, display=False)
    rows = read_tsv(original(root))
    assert rows[1][0] == "sub-0040000"


def test_participants_disenrolled(root):
    roast(root, keys={"meta"}, display=False)
    rows = read_tsv(original(root))
    assert rows[3] == ["sub-0040002"] + ["n/a"] * 6


def test_participants_missing_values(root):
    """No diagnosis or subtype: n/a (BIDS), not an empty cell"""
    roast(root, keys={"meta"}, display=False)
    rows = read_tsv(original(root))
    assert rows[2] == ["sub-0040001", "30", "F", "L", "N", "n/a", "n/a"]
    assert "" not in {cell for row in rows for cell in row}


def test_participants_unpadded_ids(root):
    """CSV ids that are not zero-padded match the tarball labels"""
    csv = root / "sourcedata" / "COBRE_phenotypic_data.csv"
    csv.write_text(CSV.replace("\n0040", "\n40"))
    assert "\n40000," in csv.read_text()
    roast(root, display=False)
    assert [r[0] for r in read_tsv(raw_file(root, "participants.tsv"))] == [
        "participant_id",
        "sub-0040000",
        "sub-0040001",
    ]


def test_participants_bad_rows(root, caplog):
    """Blank and short rows are skipped (short ones with a warning), empty
    cells are n/a"""
    csv = root / "sourcedata" / "COBRE_phenotypic_data.csv"
    csv.write_text(
        CSV + "\n0040003,40\n,,,,,\n,50,Male,Right,Patient,None\n"
        "0040004,,,,,\n"
    )
    report = roast(root, keys={"meta"}, display=False)
    assert not report.errors
    rows = read_tsv(original(root))
    assert [r[0] for r in rows[1:]] == [
        "sub-0040000",
        "sub-0040001",
        "sub-0040002",
        "sub-0040004",
    ]
    assert rows[4] == ["sub-0040004"] + ["n/a"] * 6
    assert caplog.text.count("row skipped") == 2


def test_participants_not_utf8(root, caplog):
    """A CSV file that is not UTF-8 is read as Windows-1252 (logged)"""
    csv = root / "sourcedata" / "COBRE_phenotypic_data.csv"
    csv.write_bytes(CSV.replace("Left", "L\xe9ft").encode("cp1252"))
    with caplog.at_level("INFO"):
        report = roast(root, keys={"meta"}, display=False)
    assert not report.errors
    rows = read_tsv(original(root))
    assert len(rows) == 4 and rows[2][3] == "L"
    assert "not UTF-8, read as cp1252" in caplog.text


def test_keys_and_subject_filters(root):
    roast(root, keys={"T1w"}, exclude_sub=[40001], display=False)
    assert raw_tree(root) == {
        "sub-0040000/anat/sub-0040000_T1w.nii.gz",
        "sub-0040000/anat/sub-0040000_T1w.json",
    }


@pytest.mark.parametrize(
    "filters,kept",
    [
        ({"datatype": ["anat"]}, "anat/"),
        ({"datatype": "func"}, "func/"),
        ({"suffix": ["T1w"]}, "_T1w."),
        ({"datatype": "func", "task": "task-rest"}, "_task-rest_"),
    ],
)
def test_bids_filters_in_python_api(root, filters, kept):
    """`roast(datatype=, suffix=, task=)`: the BIDS filters of the
    selection, as their command-line options (`FILTERS`)"""
    report = roast(root, keys={"T1w", "func"}, display=False, **filters)
    assert not report.errors
    tree = raw_tree(root)
    assert tree == {p for p in RAW if kept in p}


def test_bids_filter_excludes_all(root):
    roast(
        root,
        keys={"T1w", "func"},
        datatype="func",
        task=["other"],
        display=False,
    )
    assert not raw_tree(root)


def test_json_only_and_no(root):
    roast(root, keys={"T1w", "func"}, json="only", sub=[40000], display=False)
    assert raw_tree(root) == {
        p for p in RAW if p.endswith(".json") and "0040000" in p
    }
    roast(root, keys={"T1w"}, json="no", sub=[40001], display=False)
    assert "sub-0040001/anat/sub-0040001_T1w.nii.gz" in raw_tree(root)
    assert "sub-0040001/anat/sub-0040001_T1w.json" not in raw_tree(root)


def test_participants_refreshed_under_different(root):
    """The table is regenerated and compared (not skipped)."""
    csv = root / "sourcedata" / "COBRE_phenotypic_data.csv"
    roast(root, keys={"meta"}, ifexists="different", display=False)
    tsv = original(root)
    first = tsv.stat()
    # unchanged input: the table is left untouched
    roast(root, keys={"meta"}, ifexists="different", display=False)
    assert (tsv.stat().st_ino, tsv.stat().st_mtime_ns) == (
        first.st_ino,
        first.st_mtime_ns,
    )
    # new input (e.g. after a harvest): the table is rewritten
    csv.write_text(CSV.replace("0040001,30", "0040001,31"))
    os.utime(csv, (first.st_atime + 10, first.st_mtime + 10))
    roast(root, keys={"meta"}, ifexists="different", display=False)
    rows = read_tsv(tsv)
    assert rows[2][:2] == ["sub-0040001", "31"]
    assert tsv.stat().st_mtime_ns != first.st_mtime_ns


def test_state_folder_exists_before_locks(tmp_path, monkeypatch):
    """The roast creates `.brainspresso/` before any lock."""
    root = tmp_path / "COBRE"
    (root / "sourcedata").mkdir(parents=True)
    (root / "sourcedata" / "COBRE_phenotypic_data.csv").write_text(CSV)
    seen = []
    acquire = FileLock.acquire

    def spy(self):
        if self.path.is_relative_to(root):  # (not package templates)
            seen.append(find_dataset(self.path))
        return acquire(self)

    monkeypatch.setattr(FileLock, "acquire", spy)
    roast(root, keys={"meta"}, display=False)
    assert len(seen) >= 4 and set(seen) == {root}


def test_missing_archive(tmp_path):
    """A missing tarball is an error (it was a warning only)."""
    root = tmp_path / "COBRE"
    (root / "sourcedata").mkdir(parents=True)
    report = roast(root, keys={"T1w", "func"}, display=False)
    assert raw_tree(root) == set()
    assert len(report.errors) == 1
    assert roaster.TARBALL in str(report.errors[0])


def test_missing_phenotypes(tmp_path):
    root = make_source(tmp_path / "COBRE")
    (root / "sourcedata" / "COBRE_phenotypic_data.csv").unlink()
    report = roast(root, keys={"meta"}, display=False)
    assert raw_tree(root) == META - {"participants.tsv"}
    assert len(report.errors) == 1


def test_dataset_files_compared(root, caplog):
    """`dataset_description.json` and `participants.json` are left alone
    under `skip` (pure skip), compared under `update`, so that a new
    template replaces them"""
    roast(root, keys={"meta"}, display=False)
    files = [
        raw_file(root, n)
        for n in ("dataset_description.json", "participants.json")
    ]
    first = [f.stat().st_mtime_ns for f in files]
    roast(root, keys={"meta"}, display=False)
    assert [f.stat().st_mtime_ns for f in files] == first
    (root / "sourcedata" / "dataset_description.json").write_text(
        json.dumps({"Name": "COBRE (local)", "BIDSVersion": "1.8.0"})
    )
    caplog.clear()
    roast(root, keys={"meta"}, display=False)
    assert json.loads(files[0].read_text())["Name"] == "COBRE"
    assert [f.stat().st_mtime_ns for f in files] == first
    assert "WARNING" not in caplog.text
    roast(root, keys={"meta"}, ifexists="update", display=False)
    assert json.loads(files[0].read_text())["Name"] == "COBRE (local)"
    assert files[1].stat().st_mtime_ns == first[1]  # (unchanged)
    assert "WARNING" not in caplog.text


def test_subject_labels_in_python_api(root):
    roast(root, keys={"T1w"}, sub=["sub-0040001"], display=False)
    assert raw_tree(root) == {p for p in RAW if "0040001" in p}
    roast(
        root, keys={"T1w"}, sub=["0040000:0040001"], json="no", display=False
    )
    assert "sub-0040000/anat/sub-0040000_T1w.nii.gz" in raw_tree(root)


def test_missing_sidecar_template(root, monkeypatch):
    """A missing sidecar resource is an error only if sidecars are wanted"""
    monkeypatch.setattr(
        roaster.RoastContext, "resource", lambda self, name: None
    )
    report = roast(root, keys={"T1w"}, json="no", display=False)
    assert not report.errors
    assert raw_tree(root) == {p for p in RAW if p.endswith("T1w.nii.gz")}
    report = roast(root, keys={"T1w"}, ifexists="overwrite", display=False)
    assert len(report.errors) == 2


def test_tarball_read_once(root, monkeypatch):
    """Members are read lazily (no listing first: one decompression)"""

    def listing(self):
        raise AssertionError("the tarball is listed")

    monkeypatch.setattr(roaster.TarArchive, "getmembers", listing)
    monkeypatch.setattr(roaster.TarArchive, "getnames", listing)
    report = roast(root, display=False)
    assert not report.errors
    assert raw_tree(root) == RAW | META


def test_template_change_reruns_the_shard(root, monkeypatch):
    opened = []
    real = roaster.TarArchive

    def opener(path):
        opened.append(path)
        return real(path)

    monkeypatch.setattr(roaster, "TarArchive", opener)
    roast(root, keys={"T1w"}, display=False)
    roast(root, keys={"T1w"}, display=False)
    assert len(opened) == 1
    # (a new sidecar template: the shard signature changes, under `skip`)
    (root / "sourcedata" / "T1w.json").write_text('{"EchoTime": 1}')
    roast(root, keys={"T1w"}, display=False)
    assert len(opened) == 2
    roast(root, keys={"T1w"}, display=False)
    assert len(opened) == 2


def test_pure_skip_then_update(root, monkeypatch, caplog):
    """The owner's scenario: `skip` leaves existing sidecars and dataset
    files alone (no warning), `update` follows the templates but keeps
    an edit (with a warning), `different` replaces the edit too"""
    opened = []
    real = roaster.TarArchive

    def opener(path):
        opened.append(path)
        return real(path)

    monkeypatch.setattr(roaster, "TarArchive", opener)
    roast(root, keys={"T1w", "meta"}, display=False)
    t1w = [
        raw_file(root, f"sub-{s}/anat/sub-{s}_T1w.json")
        for s in ("0040000", "0040001")
    ]
    readme = raw_file(root, "README")
    old = [f.read_bytes() for f in (*t1w, readme)]
    (root / "sourcedata" / "T1w.json").write_text('{"EchoTime": 1}')
    (root / "sourcedata" / "README").write_text("A local README\n")
    # 1. skip: the shard runs again (new template), nothing is rewritten
    caplog.clear()
    roast(root, keys={"T1w", "meta"}, display=False)
    assert len(opened) == 2
    assert [f.read_bytes() for f in (*t1w, readme)] == old
    assert "WARNING" not in caplog.text
    # 2. skip again: the signature is up to date
    roast(root, keys={"T1w", "meta"}, display=False)
    assert len(opened) == 2
    # 3. update: every shard runs, an edit is kept with a warning
    t1w[1].write_text('{"EchoTime": 2, "Mine": true}')
    caplog.clear()
    roast(root, keys={"T1w", "meta"}, ifexists="update", display=False)
    assert len(opened) == 3
    assert json.loads(t1w[0].read_text()) == {"EchoTime": 1}
    assert readme.read_text() == "A local README\n"
    assert json.loads(t1w[1].read_text())["Mine"] is True
    assert "was edited" in caplog.text and t1w[1].name in caplog.text
    assert not [
        r
        for r in caplog.records
        if r.levelname == "WARNING" and t1w[0].name in r.getMessage()
    ]
    # 4. different: the edit is replaced
    roast(root, keys={"T1w", "meta"}, ifexists="different", display=False)
    assert json.loads(t1w[1].read_text()) == {"EchoTime": 1}
    # ... and is ours again: `update` leaves it, without a warning
    caplog.clear()
    roast(root, keys={"T1w", "meta"}, ifexists="update", display=False)
    assert "WARNING" not in caplog.text


def test_scoped_skip_then_update(root, monkeypatch, caplog):
    """A shard skipped by its scope under `skip`; after a template change,
    `update` rewrites its unedited sidecar and keeps an edited one, with
    a warning"""
    opened = open_spy(monkeypatch, roaster)
    roast(root, display=False)
    roast(root, sub=[40000], display=False)
    assert len(opened) == 1  # (skipped by its scope)
    t1w = [
        raw_file(root, f"sub-{s}/anat/sub-{s}_T1w.json")
        for s in ("0040000", "0040001")
    ]
    t1w[1].write_text('{"Mine": true}')
    (root / "sourcedata" / "T1w.json").write_text('{"EchoTime": 1}')
    caplog.clear()
    report = roast(root, ifexists="update", display=False)
    assert not report.errors and len(opened) == 2
    assert json.loads(t1w[0].read_text()) == {"EchoTime": 1}
    assert json.loads(t1w[1].read_text()) == {"Mine": True}
    assert "was edited" in caplog.text and t1w[1].name in caplog.text
    # (then skipped by its scope again, under `skip`)
    roast(root, sub=[40001], display=False)
    assert len(opened) == 2


def test_update_never_skips_by_scope(root, monkeypatch):
    """Under `update`, a narrower `--sub` covered by the record still runs
    the shard (shards are skipped under `skip` only): the sidecars of the
    selected subjects follow their template"""
    opened = open_spy(monkeypatch, roaster)
    roast(root, display=False)
    t1w = [
        raw_file(root, f"sub-{s}/anat/sub-{s}_T1w.json")
        for s in ("0040000", "0040001")
    ]
    old = t1w[1].read_bytes()
    (root / "sourcedata" / "T1w.json").write_text('{"EchoTime": 1}')
    roast(root, display=False)  # (pure skip: re-signed only)
    assert len(opened) == 2
    assert json.loads(t1w[0].read_text()) != {"EchoTime": 1}
    roast(root, sub=[40000], display=False)
    assert len(opened) == 2  # (covered, under `skip`)
    roast(root, sub=[40000], ifexists="update", display=False)
    assert len(opened) == 3
    assert json.loads(t1w[0].read_text()) == {"EchoTime": 1}
    assert t1w[1].read_bytes() == old  # (not selected)


def test_exclude_keys(root):
    roast(root, exclude_keys={"func", "meta"}, display=False)
    assert raw_tree(root) == {p for p in RAW if "/func/" not in p}


def test_subjects_pruned_before_extraction(root, monkeypatch):
    extracted = []
    real = roaster.ExtractMember

    def spy(archive, member, dst, **kwargs):
        extracted.append(member.name)
        return real(archive, member, dst, **kwargs)

    monkeypatch.setattr(roaster, "ExtractMember", spy)
    roast(root, keys={"T1w", "func"}, sub=[40001], display=False)
    assert extracted == ["COBRE/0040001/session_1/anat_1/mprage.nii.gz"]


def test_rerun_skips_by_signature(root, monkeypatch):
    """A re-run with the same inputs and options does not open the tarball,
    nor one that keeps fewer subjects (its scope); a new sidecar policy
    does"""
    opened = []
    real = roaster.TarArchive

    def opener(path):
        opened.append(path)
        return real(path)

    monkeypatch.setattr(roaster, "TarArchive", opener)
    roast(root, display=False)
    assert len(opened) == 1
    report = roast(root, display=False)
    assert not report.errors
    assert len(opened) == 1
    assert raw_tree(root) == RAW | META
    roast(root, sub=[40000], display=False)
    assert len(opened) == 1
    roast(root, json="no", display=False)
    assert len(opened) == 2


@pytest.mark.parametrize("scenario", SCOPE_SCENARIOS)
def test_scope_of_the_image_shard(root, monkeypatch, scenario):
    """`--sub` narrowing and `meta` skip the tarball, a new subject of
    it re-reads it (`roast.scope`)"""
    opened = open_spy(monkeypatch, roaster)
    check_scope(
        scenario,
        root,
        lambda **kw: roast(root, display=False, **kw),
        opened,
        a=40000,
        b=40001,
        label_a="0040000",
        label_b="0040001",
        archives={
            "COBRE_scan_data.tgz": ({"0040000", "0040001"}, "roast/scans")
        },
        keys={"meta", "T1w", "func"},
        key="func",
        absent=49999,
    )


def test_keys_of_the_image_shard(root):
    """Adding a key that the shard reads re-runs it"""
    check_keys_rerun(
        root,
        lambda **kw: roast(root, display=False, **kw),
        {"meta", "T1w", "func"},
        {"roast/scans": ("T1w", "func")},
    )


def test_skipped_shard_counts_what_is_expected(root):
    """A skipped shard counts the actions of the outputs that the roast
    selects, not those of its last run"""
    roast(root, sub=[40000], display=False)
    roast(root, sub=[40001], display=False)
    report = roast(root, keys={"T1w", "func"}, sub=[40000], display=False)
    assert report.summary() == {
        "T1w": {"skipped": 2},
        "func": {"skipped": 2},
        **readme_counts(root, "skipped"),
    }
    report = roast(root, keys={"T1w", "func"}, display=False)
    assert report.summary() == {
        "T1w": {"skipped": 4},
        "func": {"skipped": 2},
        **readme_counts(root, "skipped"),
    }


def test_jobs(root):
    report = roast(root, jobs=2, display=False)
    assert not report.errors
    assert raw_tree(root) == RAW | META


# ----------------------------------------------------------------------
#   Command line
# ----------------------------------------------------------------------


@pytest.mark.parametrize("layout", LAYOUTS)
def test_cli_layout(tmp_path, layout):
    root = make_source(tmp_path / "COBRE")
    bx("cobre", "roast", "--out", root, "--layout", layout)
    assert Layout.detect(root).kind == layout
    assert raw_tree(root) == RAW | META
    assert (root / "rawbids").is_dir() == (layout == "study")


def test_cli_keys_subjects_sidecars(tmp_path):
    root = make_source(tmp_path / "COBRE")
    bx(
        "cobre",
        "roast",
        "--out",
        root,
        "--keys",
        "T1w",
        "func",
        "--sub",
        "40000",
        "--sidecars",
        "no",
    )
    assert raw_tree(root) == {
        p for p in RAW if p.endswith(".nii.gz") and "0040000" in p
    }
    bx(
        "cobre",
        "roast",
        "--out",
        root,
        "--exclude-keys",
        "func",
        "meta",
        "--exclude-sub",
        "sub-0040000",
        "--sidecars",
        "only",
    )
    assert "sub-0040001/anat/sub-0040001_T1w.json" in raw_tree(root)
    assert "sub-0040001/anat/sub-0040001_T1w.nii.gz" not in raw_tree(root)
    assert "participants.tsv" not in raw_tree(root)


def test_cli_if_exists(tmp_path):
    root = make_source(tmp_path / "COBRE")
    bx("cobre", "roast", "--out", root, "--keys", "T1w")
    sidecar = raw_file(root, "sub-0040000/anat/sub-0040000_T1w.json")
    sidecar.write_text("{}")
    bx("cobre", "roast", "--out", root, "--keys", "T1w")
    assert sidecar.read_text() == "{}"  # skip (default)
    bx(
        "cobre",
        "roast",
        "--out",
        root,
        "--keys",
        "T1w",
        "--if-exists",
        "overwrite",
    )
    assert json.loads(sidecar.read_text()) == json.loads(
        (roaster.TEMPLATES / "T1w.json").read_text()
    )


def test_dataset_declares_the_roaster():
    cobre = COBRE()
    assert cobre.sources()["nitrc"].roaster is roaster.roast_cobre
    assert cobre.labels(["40000", "sub-0040001"]) == {"0040000", "0040001"}
