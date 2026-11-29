"""
PRIME-DE collections (`datasets/indi/prime/`): declarations, harvest,
roast and compost, on synthetic archives (never real data).

The fixture is a collection archive of pattern P1 (`site-<name>/sub-<6d>/
ses-<3d>/<datatype>/...`, the archive's minimal description stored last)
with the quirks seen on PRIME-DE: a sidecar stored before its image,
`run_1`, a bold sidecar without `TaskName` (one without
`RepetitionTime`), a misspelt key, macOS junk, a member outside the
subject folders, a sidecar without image.
"""
import asyncio
import dataclasses
import gzip
import hashlib
import json
import socket
import sys
import threading
from pathlib import Path
from xml.sax.saxutils import escape

import pytest
from aiohttp import web
from cli_utils import bx
from roast_utils import (
    LAYOUTS,
    SCOPE_SCENARIOS,
    check_scope,
    init_layout,
    layout_of,
    make_tar,
    nii_bytes,
    open_spy,
    raw_file,
    raw_tree,
    read_tsv,
)

from brainspresso.datasets import catalog
from brainspresso.datasets.indi.prime import (
    collection as collection_module,
)
from brainspresso.datasets.indi.prime import phenotype, roaster
from brainspresso.datasets.indi.prime.collection import (
    PRIME_DE,
    SUFFIX_KEYS,
    Collection,
)
from brainspresso.datasets.indi.prime.collections import COLLECTIONS
from brainspresso.datasets.indi.prime.dataset import (
    HELP_GROUP,
    PrimeDataset,
    dataset,
)
from brainspresso.roast.tables import TableError
from brainspresso.sources import fcp
from brainspresso.sources.s3 import S3Bucket

sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
import make_prime_phenotypes as script  # noqa: E402

ECNU = COLLECTIONS["ecnu"]
roast = roaster.python_roast("ecnu")
W = "site-ecnu"
S1, S2, S3 = "032209", "032210", "032211"

#: A synthetic page table (not the real one: its digest differs)
CSV = ("Subject ID,Age (years),Weight (kg),Sex\r\n"
       f"{int(S1)},3.5,3.7,M\r\n{int(S2)},4,4.4,Male\r\n"
       f"{int(S3)},2.75,4.6,F\r\n32299,5,6,M\r\n")


def js(obj) -> bytes:
    return json.dumps(obj, indent="\t").encode()


def bold_sidecar(**extra):
    return {"Manufacturer": "Siemens", "MagneticFieldStrenth": 3,
            "EchoTime": 0.044, **extra}


def anat(sub, name):
    return f"{W}/sub-{sub}/ses-001/anat/sub-{sub}_ses-001_{name}"


def func(sub, name):
    return f"{W}/sub-{sub}/ses-001/func/sub-{sub}_ses-001_{name}"


def dwi(sub, name):
    return f"{W}/sub-{sub}/ses-001/dwi/sub-{sub}_ses-001_{name}"


def members() -> dict:
    """Members of the synthetic `ecnu.tar.gz`, in archive order."""
    return {
        # a sidecar stored before its image
        anat(S1, "run-1_T1w.json"): js({"EchoTime": "0.00338",
                                        "RepetitionTime": 2.2}),
        anat(S1, "run-1_T1w.nii.gz"): nii_bytes(),
        f"{W}/sub-{S1}/ses-001/anat/._sub-{S1}_ses-001_run-1_T1w.json":
            b"\x00\x05junk",
        f"{W}/.DS_Store": b"junk",
        anat(S2, "run-1_T1w.nii.gz"): nii_bytes(),
        anat(S2, "run-1_T1w.json"): js({"EchoTime": 0.003}),
        # no TaskName; then no RepetitionTime either (from the header)
        func(S2, "task-resting_run-1_bold.nii.gz"):
            nii_bytes((2, 2, 2, 3), tr=3.0),
        func(S2, "task-resting_run-1_bold.json"):
            js(bold_sidecar(RepetitionTime=3)),
        func(S2, "task-resting_acq-motioncorrection_run-2_bold.nii.gz"):
            nii_bytes((2, 2, 2, 3), tr=3.0),
        func(S2, "task-resting_acq-motioncorrection_run-2_bold.json"):
            js(bold_sidecar()),
        # `run_1` (underscore)
        anat(S3, "run_1_T2w.nii.gz"): nii_bytes(),
        anat(S3, "run_1_T2w.json"): js({"EchoTime": 0.1}),
        dwi(S3, "run-1_dwi.nii.gz"): nii_bytes((2, 2, 2, 2)),
        dwi(S3, "run-1_dwi.bval"): b"0 1000\n",
        dwi(S3, "run-1_dwi.bvec"): b"0 1\n0 0\n0 0\n",
        dwi(S3, "run-1_dwi.json"): js({"EchoTime": 0.113}),
        # a sidecar without image; a member outside the subject folders
        anat(S3, "run-1_FLAIR.json"): js({}),
        f"{W}/extra/notes.txt": b"notes",
        # the archive's description, stored last (not copied)
        f"{W}/dataset_description.json":
            js({"Name": "ecnu", "BIDSVersion": "1.0.2"}),
    }


def make_source(root, csv=CSV):
    """Write the harvested files of `prime-ecnu` in `<root>/sourcedata/`."""
    src = root / "sourcedata"
    make_tar(src / "ecnu.tar.gz", members(),
             dirs=[W, f"{W}/sub-{S1}", f"{W}/sub-{S1}/ses-001"])
    if csv is not None:
        (src / "phenotype").mkdir(parents=True, exist_ok=True)
        (src / "phenotype" / "ecnu-kwok.csv").write_text(csv, newline="")
    return root


@pytest.fixture(params=LAYOUTS)
def root(tmp_path, request):
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, request.param)
    return make_source(root)


def ses(sub, datatype, name):
    return f"sub-{sub}/ses-001/{datatype}/sub-{sub}_ses-001_{name}"


RAW = {
    ses(S1, "anat", "run-1_T1w.nii.gz"), ses(S1, "anat", "run-1_T1w.json"),
    ses(S2, "anat", "run-1_T1w.nii.gz"), ses(S2, "anat", "run-1_T1w.json"),
    ses(S2, "func", "task-resting_run-1_bold.nii.gz"),
    ses(S2, "func", "task-resting_run-1_bold.json"),
    ses(S2, "func", "task-resting_acq-motioncorrection_run-2_bold.nii.gz"),
    ses(S2, "func", "task-resting_acq-motioncorrection_run-2_bold.json"),
    ses(S3, "anat", "run-1_T2w.nii.gz"), ses(S3, "anat", "run-1_T2w.json"),
    ses(S3, "dwi", "run-1_dwi.nii.gz"), ses(S3, "dwi", "run-1_dwi.bval"),
    ses(S3, "dwi", "run-1_dwi.bvec"), ses(S3, "dwi", "run-1_dwi.json"),
}
META = {"README", "dataset_description.json", "participants.json",
        "participants.tsv"}
KEYS = {"meta", "T1w", "T2w", "bold", "dwi"}


def sidecar(root, rel):
    return json.loads(raw_file(root, rel).read_text())


# ----------------------------------------------------------------------
#   Declarations
# ----------------------------------------------------------------------

@pytest.mark.parametrize("site", sorted(COLLECTIONS))
def test_declarations(site):
    """Every collection: a dataset of the catalog, in the PRIME-DE panel,
    with a readable bundled table and a description that names its
    licence and the PRIME-DE descriptor"""
    c = COLLECTIONS[site]
    assert c.name == f"prime-{site}" and c.folder == f"PRIME-DE/{site}"
    assert catalog.CATALOG[c.name][0] == \
        "brainspresso.datasets.indi.prime.dataset:dataset"
    assert catalog.GROUPS[c.name] == HELP_GROUP == "PRIME-DE collections"
    ds = catalog.load(c.name)
    assert isinstance(ds, PrimeDataset) and ds.collection is c
    assert ds.summary == f"PRIME-DE: {c.title}"
    assert ds.help_group == HELP_GROUP
    assert set(c.keys) <= set(SUFFIX_KEYS)
    rows = phenotype.read_fallback(c.fallback, c)
    assert rows[0] == phenotype.header(c) and len(rows) > 1
    assert {r[1] for r in rows[1:]} <= set(phenotype.SPECIES.values())
    desc = c.description()
    assert desc["License"] == c.licence
    assert PRIME_DE.url in desc["ReferencesAndLinks"]
    assert c.url in desc["ReferencesAndLinks"]
    assert c.licence in json.dumps(desc) and "PRIME-DE" in c.readme()
    if c.phenotype is not None:
        assert c.phenotype.url.endswith(f"/files/{c.phenotype.file}")
    with pytest.raises(Exception):
        dataset("prime-no-such-site")


def test_declaration_checks():
    base = dict(site="x", title="X", page="x.html", archives=("x.tar.gz",),
                species="Macaca mulatta", licence="CC-BY-NC-SA-4.0",
                keys=("T1w",))
    Collection(**base)
    for bad in ({"keys": ("FLAIR",)}, {"licence": "MIT"},
                {"archives": ()}):
        with pytest.raises(ValueError):
            Collection(**{**base, **bad})


def test_remap():
    parts = tuple(f"{W}/sub-{S1}/ses-001/anat/"
                  f"sub-{S1}_ses-001_run_1_T1w.nii.gz".split("/"))
    assert ECNU.remap(parts) == \
        f"sub-{S1}/ses-001/anat/sub-{S1}_ses-001_run-1_T1w.nii.gz"
    assert ECNU.subject_of(parts) == S1
    for junk in ((W, ".DS_Store"), (W, f"sub-{S1}", "._x.json"),
                 ("__MACOSX", W, "a"), ("other", f"sub-{S1}", "a"), (W,)):
        assert ECNU.remap(junk) is None
        assert ECNU.subject_of(junk) is None
    # top-level files are remapped, but have no subject
    assert ECNU.remap((W, "dataset_description.json")) == \
        "dataset_description.json"
    assert ECNU.subject_of((W, "dataset_description.json")) is None
    assert ECNU.subject_of((W, "extra", "notes.txt")) is None
    # rename rules come before the generic repairs
    renamed = dataclasses.replace(ECNU, renames=((r"_qcq-[^_/]+", ""),))
    assert renamed.remap((W, "sub-1", "anat", "sub-1_qcq-x_run_2_T1w.json")) \
        == "sub-1/anat/sub-1_run-2_T1w.json"


def test_index_subject():
    ds = dataset("prime-ecnu")
    assert ds.index_subject((W, f"sub-{S2}", "ses-001", "func", "x.nii.gz"),
                            "ecnu.tar.gz") == S2
    assert ds.index_subject((W, "dataset_description.json"),
                            "ecnu.tar.gz") is None


def test_archives_known_without_listing():
    """`info` and the index script get the archives without a listing"""
    [entry] = dataset("prime-ecnu").sources()["s3"].archives()
    assert entry.path == "ecnu.tar.gz" and entry.meta["keys"] == ("raw",)
    assert entry.url.endswith("/fcp-indi/data/Projects/INDI/PRIME/"
                              "ecnu.tar.gz")


# ----------------------------------------------------------------------
#   Roast
# ----------------------------------------------------------------------

def test_roast_all(root, caplog):
    report = roast(root, display=False)
    assert not report.errors, report.errors
    assert raw_tree(root) == RAW | META
    # the archive's sidecars, repaired: numbers stored as text, misspelt
    # keys, `TaskName` from the task entity; RepetitionTime from the
    # NIfTI header when the sidecar has none
    assert sidecar(root, ses(S1, "anat", "run-1_T1w.json")) == {
        "EchoTime": 0.00338, "RepetitionTime": 2.2}
    assert sidecar(root, ses(S2, "func", "task-resting_run-1_bold.json")) \
        == {"Manufacturer": "Siemens", "MagneticFieldStrength": 3,
            "EchoTime": 0.044, "RepetitionTime": 3, "TaskName": "resting"}
    moco = sidecar(root, ses(
        S2, "func", "task-resting_acq-motioncorrection_run-2_bold.json"))
    assert moco["TaskName"] == "resting" and moco["RepetitionTime"] == 3.0
    # images and companions as they are
    data = members()
    assert gzip.decompress(raw_file(
        root, ses(S3, "anat", "run-1_T2w.nii.gz")).read_bytes()) \
        == gzip.decompress(data[anat(S3, "run_1_T2w.nii.gz")])
    assert raw_file(root, ses(S3, "dwi", "run-1_dwi.bval")).read_bytes() \
        == b"0 1000\n"
    # curated top-level files (not the archive's description)
    desc = json.loads(raw_file(root, "dataset_description.json").read_text())
    assert desc == ECNU.description()
    assert desc["License"] == "CC-BY-NC-SA-4.0"
    assert raw_file(root, "README").read_text() == ECNU.readme()
    rows = read_tsv(raw_file(root, "participants.tsv"))
    assert rows == [
        ["participant_id", "species", "sex", "age", "weight"],
        [f"sub-{S1}", "Macaca mulatta", "M", "3.5", "3.7"],
        [f"sub-{S2}", "Macaca mulatta", "M", "4", "4.4"],
        [f"sub-{S3}", "Macaca mulatta", "F", "2.75", "4.6"],
    ]
    # the pristine copy has every subject of the table
    original = layout_of(root).original(raw_file(root, "participants.tsv"))
    assert read_tsv(original)[-1][0] == "sub-032299"
    meta = json.loads(raw_file(root, "participants.json").read_text())
    assert meta["age"]["Units"] == "year" and "species" in meta
    # warnings: the synthetic table is not the one of the map; the
    # sidecar without image; the member outside the subject folders
    assert "ecnu-kwok.csv changed since its column map" in caplog.text
    assert "1 sidecar(s) of ecnu.tar.gz without an image" in caplog.text
    assert f"{W}/extra/notes.txt" in caplog.text


def test_roast_selection(root):
    report = roast(root, keys=["T1w"], exclude_sub=[int(S1)], display=False)
    assert not report.errors, report.errors
    assert raw_tree(root) == {ses(S2, "anat", "run-1_T1w.nii.gz"),
                              ses(S2, "anat", "run-1_T1w.json")}
    report = roast(root, keys=["bold"], ses=["002"], display=False)
    assert not report.errors
    assert not any("func" in p for p in raw_tree(root))


@pytest.mark.parametrize("policy", ["only", "no"])
def test_roast_sidecar_policy(root, policy):
    report = roast(root, keys=KEYS - {"meta"}, json=policy, display=False)
    assert not report.errors, report.errors
    tree = raw_tree(root)
    jsons = {p for p in RAW if p.endswith(".json")}
    if policy == "only":
        # bval/bvec are metadata; the header TR is read from the member
        assert tree == {p for p in RAW if not p.endswith(".nii.gz")}
        moco = ses(S2, "func",
                   "task-resting_acq-motioncorrection_run-2_bold.json")
        assert sidecar(root, moco)["RepetitionTime"] == 3.0
    else:
        assert tree == RAW - jsons


def test_roast_bold_without_sidecar_or_tr(tmp_path):
    """A bold image without sidecar gets TaskName and the header's TR;
    a bold image with no TR anywhere: an error of its sidecar only"""
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_tar(root / "sourcedata" / "ecnu.tar.gz", {
        func(S2, "task-rest_run-1_bold.nii.gz"):
            nii_bytes((2, 2, 2, 3), tr=2.5),
        func(S3, "task-rest_run-1_bold.nii.gz"): nii_bytes((2, 2, 2, 3)),
        func(S3, "task-rest_run-1_bold.json"): js({}),
    })
    report = roast(root, keys=["bold"], display=False)
    assert sidecar(root, ses(S2, "func", "task-rest_run-1_bold.json")) == {
        "TaskName": "rest", "RepetitionTime": 2.5}
    assert [e[1] for e in report.errors] == \
        [f"sub-{S3}_ses-001_task-rest_run-1_bold.json"]
    assert raw_file(root, ses(S3, "func",
                              "task-rest_run-1_bold.nii.gz")).exists()


def test_roast_missing_or_corrupt_archive(tmp_path):
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(root)
    (root / "sourcedata" / "ecnu.tar.gz").unlink()
    report = roast(root, display=False)
    assert [e[1] for e in report.errors] == ["ecnu.tar.gz"]
    assert "harvest it first" in str(report.errors)
    assert raw_tree(root) == META             # (the metadata is written)
    (root / "sourcedata" / "ecnu.tar.gz").write_bytes(
        gzip.compress(b"not a tar" * 100))
    report = roast(root, display=False)
    assert [e[1] for e in report.errors] == ["ecnu.tar.gz"]
    assert "cannot be read" in str(report.errors)


def test_roast_rerun_skipped(root, monkeypatch):
    """A second roast opens no archive (shard signed by its archive and
    config); a change of the rules re-reads it"""
    opened = open_spy(monkeypatch, roaster)
    assert not roast(root, display=False).errors
    assert opened == ["ecnu.tar.gz"]
    assert not roast(root, display=False).errors
    assert opened == ["ecnu.tar.gz"]
    monkeypatch.setattr(roaster, "RULES", roaster.RULES + 1)
    assert not roast(root, display=False).errors
    assert opened == ["ecnu.tar.gz"] * 2


@pytest.mark.parametrize("scenario", SCOPE_SCENARIOS)
def test_scope(scenario, tmp_path, monkeypatch):
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(root)
    opened = open_spy(monkeypatch, roaster)
    check_scope(
        scenario, root, lambda **kw: roast(root, display=False, **kw),
        opened, a=int(S1), b=int(S3), label_a=S1, label_b=S3,
        archives={"ecnu.tar.gz": ({S1, S2, S3}, "roast/raw/ecnu.tar.gz")},
        keys=KEYS, key="T1w", absent=32299)


def test_sidecar_templates(tmp_path, monkeypatch):
    """`Collection.sidecars`: templates of `templates/<site>/` written as
    top-level sidecars (the archive's win by inheritance)"""
    templates = tmp_path / "templates"
    (templates / "ecnu").mkdir(parents=True)
    (templates / "ecnu" / "T1w.json").write_text('{"Manufacturer": "X"}')
    (templates / "ecnu" / "participants.tsv").write_bytes(
        ECNU.fallback.read_bytes())
    monkeypatch.setattr(collection_module, "TEMPLATES", templates)
    monkeypatch.setitem(COLLECTIONS, "ecnu", dataclasses.replace(
        ECNU, sidecars=("T1w.json",)))
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(root)
    report = roaster.python_roast("ecnu")(root, keys=["T1w"], display=False)
    assert not report.errors, report.errors
    assert json.loads((root / "T1w.json").read_text()) == {
        "Manufacturer": "X"}
    # the archive's T1w sidecars are written as they are (no merge)
    assert sidecar(root, ses(S2, "anat", "run-1_T1w.json")) == {
        "EchoTime": 0.003}


# ----------------------------------------------------------------------
#   Participants
# ----------------------------------------------------------------------

def test_participants_page_table_of_the_map(tmp_path, monkeypatch, caplog):
    """The table the map was written for: read without a warning"""
    csv = tmp_path / "t.csv"
    csv.write_text(CSV)
    digest = hashlib.sha256(csv.read_bytes()).hexdigest()
    monkeypatch.setitem(COLLECTIONS, "ecnu", dataclasses.replace(
        ECNU, phenotype=dataclasses.replace(ECNU.phenotype, sha256=digest)))
    rows = phenotype.participant_rows("ecnu", str(csv), str(ECNU.fallback))
    assert [r[0] for r in rows[1:]] == [f"sub-{S1}", f"sub-{S2}",
                                        f"sub-{S3}", "sub-032299"]
    assert "WARNING" not in caplog.text


@pytest.mark.parametrize("text,why", [
    ("Subject,Age (years),Weight (kg),Sex\n1,2,3,M\n", "no column"),
    ("Subject ID,Age (years),Weight (kg),Sex\n1,two,3,M\n",
     "not a number"),
    ("Subject ID,Age (years),Weight (kg),Sex\n1,2,3,X\n", "unknown sex"),
    ("Subject ID,Age (years),Weight (kg),Sex\n1,2,3,M\n1,2,3,M\n",
     "listed twice"),
    ("Subject ID,Age (years),Weight (kg),Sex\n1_a,2,3,M\n",
     "not a subject label"),
])
def test_participants_fallback(tmp_path, caplog, text, why):
    """A page table that the map does not read: the bundled table"""
    csv = tmp_path / "t.csv"
    csv.write_text(text)
    with pytest.raises(TableError, match=why):
        phenotype.read_phenotype(csv, ECNU)
    rows = phenotype.participant_rows("ecnu", str(csv), str(ECNU.fallback))
    assert rows == phenotype.read_fallback(ECNU.fallback, ECNU)
    assert why in caplog.text and "shipped with brainspresso" in caplog.text


def test_participants_without_page_table(tmp_path, caplog):
    """Not harvested: the bundled table, with a warning; a collection
    whose page has no table: the bundled table, silently"""
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(root, csv=None)
    report = roast(root, keys=["meta"], display=False)
    assert not report.errors
    original = layout_of(root).original(root / "participants.tsv")
    assert original.read_text() == ECNU.fallback.read_text()
    assert "ecnu-kwok.csv not found in sourcedata/phenotype/" in caplog.text
    caplog.clear()
    chen = COLLECTIONS["ecnu-chen"]
    rows = phenotype.participant_rows("ecnu-chen", None, str(chen.fallback))
    assert len(rows) == 11 and "WARNING" not in caplog.text


def test_participants_values():
    assert phenotype.participant_label(" 32209 ", 6) == "032209"
    assert phenotype.participant_label("sub-m01", 6) == "m01"
    assert phenotype.species("Macaca  fascicularis") == "Macaca fascicularis"
    assert phenotype.species("rhesus") == "Macaca mulatta"
    assert phenotype.sex("Female") == "F" and phenotype.sex("") == "n/a"
    assert phenotype.number("4.0", "age") == "4"
    with pytest.raises(TableError):
        phenotype.species("Homo sapiens")
    extra = dataclasses.replace(ECNU, phenotype=dataclasses.replace(
        ECNU.phenotype, extra={"scanner": ("Scanner", "Scanner of the scan")},
        columns={**ECNU.phenotype.columns, "species": "Species"}))
    assert phenotype.header(extra)[-1] == "scanner"
    assert phenotype.participants_json(extra)["scanner"] == {
        "Description": "Scanner of the scan"}


def test_make_prime_phenotypes(tmp_path, monkeypatch, capsys):
    """The script writes the bundled table from a page table (`--force`
    for a table of another digest), `--check` compares it"""
    templates = tmp_path / "templates"
    monkeypatch.setattr(collection_module, "TEMPLATES", templates)
    csv = tmp_path / "t.csv"
    csv.write_text(CSV)
    assert script.main(["ecnu", str(csv)]) == 2
    assert "is not the one of the map" in capsys.readouterr().err
    assert script.main(["ecnu", str(csv), "--force"]) == 0
    out = templates / "ecnu" / "participants.tsv"
    assert out.read_text().splitlines()[1] == \
        f"sub-{S1}\tMacaca mulatta\tM\t3.5\t3.7"
    assert script.main(["ecnu", str(csv), "--force", "--check"]) == 0
    out.write_text("edited")
    assert script.main(["ecnu", str(csv), "--force", "--check"]) == 1
    assert script.main(["ecnu-chen", str(csv)]) == 2


# ----------------------------------------------------------------------
#   Harvest, compost, info
# ----------------------------------------------------------------------

def serve(app):
    """Run an aiohttp app in a thread; return (base url, stop)."""
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    loop = asyncio.new_event_loop()
    runner = web.AppRunner(app)
    started = threading.Event()

    def run():
        asyncio.set_event_loop(loop)
        loop.run_until_complete(runner.setup())
        loop.run_until_complete(web.SockSite(runner, sock).start())
        started.set()
        loop.run_forever()

    threading.Thread(target=run, daemon=True).start()
    started.wait(10)
    return f"http://127.0.0.1:{port}", lambda: loop.call_soon_threadsafe(
        loop.stop)


class Host:
    """A fake `fcp-indi` bucket (listing, ranges, cut GETs) and INDI site."""

    def __init__(self):
        self.objects = {}           # key -> (bytes, Last-Modified)
        self.files = {}             # INDI files: name -> bytes
        self.cut = {}               # key -> number of GETs to cut
        self.gets = []              # (key, Range)

    def put(self, key, data, mtime="2020-01-01T00:00:00.000Z"):
        self.objects[f"data/Projects/INDI/PRIME/{key}"] = (data, mtime)

    def app(self):
        async def listing(request):
            prefix = request.query.get("prefix", "")
            contents = "".join(
                f"<Contents><Key>{escape(k)}</Key><LastModified>{m}"
                f"</LastModified><ETag>&quot;{hashlib.md5(d).hexdigest()}-2"
                f"&quot;</ETag><Size>{len(d)}</Size></Contents>"
                for k, (d, m) in sorted(self.objects.items())
                if k.startswith(prefix))
            return web.Response(
                text='<ListBucketResult xmlns="http://s3.amazonaws.com/doc/'
                     '2006-03-01/"><IsTruncated>false</IsTruncated>'
                     f'{contents}</ListBucketResult>',
                content_type="application/xml")

        async def get(request):
            key = request.match_info["key"]
            rng = request.headers.get("Range")
            self.gets.append((key, rng))
            if key not in self.objects:
                raise web.HTTPNotFound()
            data, _ = self.objects[key]
            status, start = 200, 0
            if rng:
                start = int(rng.removeprefix("bytes=").split("-")[0])
                status = 206
            body = data[start:]
            headers = {"Content-Length": str(len(body)),
                       "Accept-Ranges": "bytes"}
            if status == 206:
                headers["Content-Range"] = \
                    f"bytes {start}-{len(data) - 1}/{len(data)}"
            resp = web.StreamResponse(status=status, headers=headers)
            await resp.prepare(request)
            if self.cut.get(key):
                self.cut[key] -= 1
                await resp.write(body[:len(body) // 2])
                await asyncio.sleep(0.05)
                request.transport.close()
                return resp
            await resp.write(body)
            return resp

        async def indi(request):
            name = request.match_info["name"]
            if name not in self.files:
                raise web.HTTPNotFound()
            return web.Response(body=self.files[name])

        app = web.Application()
        app.router.add_get("/fcp-indi", listing)
        app.router.add_get("/fcp-indi/{key:.+}", get)
        app.router.add_get("/indi/files/{name}", indi)
        return app


@pytest.fixture
def host(monkeypatch):
    fake = Host()
    url, stop = serve(fake.app())
    monkeypatch.setattr(fcp, "get_bucket",
                        lambda: S3Bucket("fcp-indi", endpoint=url))
    monkeypatch.setattr(collection_module, "FILES", f"{url}/indi/files")
    yield fake
    stop()


def archive_bytes(tmp_path) -> bytes:
    make_tar(tmp_path / "a.tar.gz", members())
    return (tmp_path / "a.tar.gz").read_bytes()


def test_harvest_roast_compost(tmp_path, host):
    data = archive_bytes(tmp_path)
    host.put("ecnu.tar.gz", data)
    host.put("ecnu-chen.tar.gz", b"other collection")
    host.files["ecnu-kwok.csv"] = CSV.encode()
    bx("prime-ecnu", "harvest", tmp_path, "--layout", "flat")
    root = tmp_path / "PRIME-DE" / "ecnu"
    src = root / "sourcedata"
    assert (src / "ecnu.tar.gz").read_bytes() == data
    assert (src / "phenotype" / "ecnu-kwok.csv").read_bytes() == CSV.encode()
    assert not (src / "ecnu-chen.tar.gz").exists()
    # whole archives: a second harvest downloads nothing
    gets = len(host.gets)
    bx("prime-ecnu", "harvest", tmp_path)
    assert len(host.gets) == gets
    bx("prime-ecnu", "roast", tmp_path)
    assert raw_tree(root) == RAW | META
    bx("prime-ecnu", "compost", tmp_path, "--sourcedata", "--yes")
    assert not (src / "ecnu.tar.gz").exists()
    assert raw_tree(root) == RAW | META


def test_harvest_resumes_and_refreshes(tmp_path, host):
    """A cut download resumes from the partial file; `--if-exists refresh`
    downloads an archive whose size or date changed on the bucket"""
    data = archive_bytes(tmp_path)
    host.put("ecnu.tar.gz", data)
    host.cut["data/Projects/INDI/PRIME/ecnu.tar.gz"] = 1
    bx("prime-ecnu", "harvest", tmp_path, "--keys", "raw")
    archive = tmp_path / "PRIME-DE" / "ecnu" / "sourcedata" / "ecnu.tar.gz"
    assert archive.read_bytes() == data
    ranges = [r for k, r in host.gets if k.endswith("ecnu.tar.gz")]
    assert ranges[0] is None and ranges[-1] == f"bytes={len(data) // 2}-"
    host.put("ecnu.tar.gz", data + b"\0" * 1024,
             mtime="2021-01-01T00:00:00.000Z")
    bx("prime-ecnu", "harvest", tmp_path, "--keys", "raw")
    assert archive.read_bytes() == data         # (skip: the default)
    bx("prime-ecnu", "harvest", tmp_path, "--keys", "raw",
       "--if-exists", "refresh")
    assert archive.read_bytes() == data + b"\0" * 1024


def test_harvest_page_table_missing(tmp_path, host, caplog):
    """A page table that cannot be fetched: a failed download, the
    archive is harvested; the roast uses the bundled table"""
    host.put("ecnu.tar.gz", archive_bytes(tmp_path))
    bx("prime-ecnu", "harvest", tmp_path)
    root = tmp_path / "PRIME-DE" / "ecnu"
    assert (root / "sourcedata" / "ecnu.tar.gz").exists()
    assert not (root / "sourcedata" / "phenotype" / "ecnu-kwok.csv").exists()
    bx("prime-ecnu", "roast", tmp_path, "--keys", "meta")
    assert read_tsv(layout_of(root).original(
        raw_file(root, "participants.tsv")))[1][0] == "sub-032209"
    assert "shipped with brainspresso" in caplog.text


def test_harvest_archive_missing_from_bucket(tmp_path, host):
    with pytest.raises(AssertionError):
        bx("prime-ecnu", "harvest", tmp_path, "--keys", "raw")


def test_harvest_takes_no_sessions():
    ds = dataset("prime-ecnu")
    assert "sessions" not in ds.groups("harvest")
    assert "sessions" in ds.groups("roast")
    assert "subjects" not in ds.groups("harvest")


def test_info(capsys):
    bx("prime-ecnu", "info")
    out = capsys.readouterr().out
    for text in ("PRIME-DE East China Normal University (Kwok)",
                 "roast keys: meta, T1w, T2w, bold, dwi",
                 "species: Macaca mulatta", "license: CC-BY-NC-SA-4.0",
                 "archives: ecnu.tar.gz", "files/ecnu-kwok.csv"):
        assert text in out
    bx("prime-ecnu-chen", "info")
    assert "table shipped with brainspresso" in capsys.readouterr().out
