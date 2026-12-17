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
import csv
import dataclasses
import gzip
import hashlib
import io
import json
import re
import socket
import sys
import tarfile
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

from brainspresso.actions.state import read_task_states
from brainspresso.bids.layout import BIDS_VERSION
from brainspresso.bids.repair import ENTITY_ORDER, to_number
from brainspresso.datasets import bundled, catalog
from brainspresso.datasets.indi.prime import (
    collection as collection_module,
)
from brainspresso.datasets.indi.prime import phenotype, roaster
from brainspresso.datasets.indi.prime.collection import (
    ANY,
    JUNK,
    PRIME_DE,
    AfniOutput,
    Collection,
    Derivative,
    Phenotype,
)
from brainspresso.datasets.indi.prime.collections import COLLECTIONS
from brainspresso.datasets.indi.prime.dataset import (
    HELP_GROUP,
    PrimeDataset,
    dataset,
)
from brainspresso.errors import UsageError
from brainspresso.roast.tables import TableError
from brainspresso.sources import fcp
from brainspresso.sources.base import Wants
from brainspresso.sources.index import ArchiveIndex
from brainspresso.sources.s3 import S3Bucket

sys.path.insert(0, str(Path(__file__).parents[1] / "scripts"))
import make_prime_docs as docs_script  # noqa: E402
import make_prime_phenotypes as script  # noqa: E402

ECNU = COLLECTIONS["ecnu"]
DATA = Path(__file__).parent / "data" / "prime"
roast = roaster.python_roast("ecnu")
W = "site-ecnu"
S1, S2, S3 = "032209", "032210", "032211"
#: The curated tables, in messages
PKG = "brainspresso-data-nc package (`data-nc` extra)"

#: A synthetic page table (not the real one: its digest differs)
CSV = (
    "Subject ID,Age (years),Weight (kg),Sex\r\n"
    f"{int(S1)},3.5,3.7,M\r\n{int(S2)},4,4.4,Male\r\n"
    f"{int(S3)},2.75,4.6,F\r\n32299,5,6,M\r\n"
)


def js(obj) -> bytes:
    return json.dumps(obj, indent="\t").encode()


def bold_sidecar(**extra):
    return {
        "Manufacturer": "Siemens",
        "MagneticFieldStrenth": 3,
        "EchoTime": 0.044,
        **extra,
    }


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
        anat(S1, "run-1_T1w.json"): js(
            {"EchoTime": "0.00338", "RepetitionTime": 2.2}
        ),
        anat(S1, "run-1_T1w.nii.gz"): nii_bytes(),
        f"{W}/sub-{S1}/ses-001/anat/._sub-{S1}_ses-001_run-1_T1w.json": (
            b"\x00\x05junk"
        ),
        f"{W}/.DS_Store": b"junk",
        anat(S2, "run-1_T1w.nii.gz"): nii_bytes(),
        anat(S2, "run-1_T1w.json"): js({"EchoTime": 0.003}),
        # no TaskName; then no RepetitionTime either (from the header)
        func(S2, "task-resting_run-1_bold.nii.gz"): nii_bytes(
            (2, 2, 2, 3), tr=3.0
        ),
        func(S2, "task-resting_run-1_bold.json"): js(
            bold_sidecar(RepetitionTime=3)
        ),
        func(
            S2, "task-resting_acq-motioncorrection_run-2_bold.nii.gz"
        ): nii_bytes((2, 2, 2, 3), tr=3.0),
        func(S2, "task-resting_acq-motioncorrection_run-2_bold.json"): js(
            bold_sidecar()
        ),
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
        f"{W}/dataset_description.json": js(
            {"Name": "ecnu", "BIDSVersion": "1.0.2"}
        ),
    }


def make_source(root, csv=CSV):
    """Write the harvested files of `prime-ecnu` in `<root>/sourcedata/`."""
    src = root / "sourcedata"
    make_tar(
        src / "ecnu.tar.gz",
        members(),
        dirs=[W, f"{W}/sub-{S1}", f"{W}/sub-{S1}/ses-001"],
    )
    if csv is not None:
        (src / "phenotype").mkdir(parents=True, exist_ok=True)
        (src / "phenotype" / "ecnu-kwok.csv").write_text(
            csv, newline="", encoding="utf-8"
        )
    return root


@pytest.fixture(params=LAYOUTS)
def root(tmp_path, request):
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, request.param)
    return make_source(root)


def ses(sub, datatype, name):
    return f"sub-{sub}/ses-001/{datatype}/sub-{sub}_ses-001_{name}"


RAW = {
    ses(S1, "anat", "run-1_T1w.nii.gz"),
    ses(S1, "anat", "run-1_T1w.json"),
    ses(S2, "anat", "run-1_T1w.nii.gz"),
    ses(S2, "anat", "run-1_T1w.json"),
    ses(S2, "func", "task-resting_run-1_bold.nii.gz"),
    ses(S2, "func", "task-resting_run-1_bold.json"),
    ses(S2, "func", "task-resting_acq-motioncorrection_run-2_bold.nii.gz"),
    ses(S2, "func", "task-resting_acq-motioncorrection_run-2_bold.json"),
    ses(S3, "anat", "run-1_T2w.nii.gz"),
    ses(S3, "anat", "run-1_T2w.json"),
    ses(S3, "dwi", "run-1_dwi.nii.gz"),
    ses(S3, "dwi", "run-1_dwi.bval"),
    ses(S3, "dwi", "run-1_dwi.bvec"),
    ses(S3, "dwi", "run-1_dwi.json"),
}
META = {
    "README",
    "dataset_description.json",
    "participants.json",
    "participants.tsv",
}
KEYS = {"meta", "T1w", "T2w", "bold", "dwi"}


def sidecar(root, rel):
    return json.loads(raw_file(root, rel).read_text(encoding="utf-8"))


# ----------------------------------------------------------------------
#   Declarations
# ----------------------------------------------------------------------


@pytest.mark.requires_prime_data
@pytest.mark.parametrize("site", sorted(COLLECTIONS))
def test_declarations(site):
    """Every collection: a dataset of the catalog, in the PRIME-DE panel,
    with a readable bundled table (data package) and a description that
    names its licence and the PRIME-DE descriptor"""
    c = COLLECTIONS[site]
    assert c.name == f"prime-{site}" and c.folder == f"PRIME-DE/{site}"
    assert (
        catalog.CATALOG[c.name][0]
        == "brainspresso.datasets.indi.prime.dataset:dataset"
    )
    assert catalog.GROUPS[c.name] == HELP_GROUP == "PRIME-DE collections"
    ds = catalog.load(c.name)
    assert isinstance(ds, PrimeDataset) and ds.collection is c
    assert ds.summary == f"PRIME-DE: {c.title}"
    assert ds.help_group == HELP_GROUP
    assert c.kind == "derivative" or set(c.keys) <= set(c.predicates)
    assert c.access in ("public", "encrypted")
    assert c.kind in ("raw", "derivative")
    # a bundled table for every collection (the fallback of its page
    # tables, or the table of a page that has none), and a sessions table
    # for a collection with a page table of sessions
    rows = phenotype.read_bundled(c.fallback, phenotype.header(c))
    # (a mixed collection: `n/a` where no source says the species; one
    # whose labels hold the species: those it declares, NCBI names)
    assert rows and {r["species"] for r in rows} <= set(
        phenotype.SPECIES.values()
    ) | ({"n/a"} if c.mixed else set()) | (
        set(c.species_names) if c.label_species else set()
    )
    assert all(
        s in phenotype.SPECIES.values()
        or (c.label_species and re.fullmatch(r"[A-Z][a-z]+( [a-z]+){1,2}", s))
        for s in c.species_names
    )
    if c.page_tables("sessions"):
        sessions = phenotype.read_bundled(
            c.sessions_fallback,
            ["participant_id", *phenotype.session_header(c)],
        )
        assert sessions and all(
            r["session_id"].startswith("ses-") for r in sessions
        )
    # an SPDX licence with its name and URL
    short, url, _ = c.licence_info()
    assert short and url.startswith("https://")
    desc = c.description()
    assert desc["License"] == c.licence
    assert desc["BIDSVersion"] == BIDS_VERSION
    assert PRIME_DE.url in desc["ReferencesAndLinks"]
    assert c.url in desc["ReferencesAndLinks"]
    assert c.licence in json.dumps(desc) and "PRIME-DE" in c.readme()
    for table in c.phenotypes:
        assert table.url.endswith(f"/files/{table.file}")
    with pytest.raises(Exception):
        dataset("prime-no-such-site")


#: Collections whose listing (`tests/data/prime/<site>.txt`) is a sample:
#: the members of the first 32 MB of the archive -> their keys that the
#: sample does not show (from the modalities of the INDI page)
SAMPLED = {
    "amu": set(),
    "ion": {"fmap"},
    "mcgill": {"T2w"},
    "mountsinai-p": {"T2w", "fmap", "dwi"},
    "mountsinai-s": {"T2w", "dwi"},
    "newcastle": set(),
    "nin": {"T2w"},
    "nki": {"bold"},
    "princeton": {"T2w", "bold", "fmap", "dwi"},
    "sbri": {"T2w", "bold"},
    "ucdavis": {"T2w", "bold", "fmap", "dwi"},
    "uminn": {"bold", "fmap", "dwi"},
    "uwo": set(),
    "oxford-pm": set(),
    # batch B (no page table)
    "caltech": set(),
    "lyon": {"T2w", "bold"},
    "neurospin": {"T1w", "dwi"},
    "ohsu": {"T2w", "bold", "fmap"},
    "iscmj": set(),
    "rockefeller": {"fmap"},
    # batch C (rochester: listed in full; uwmadison: parts 1, 2 and 30)
    "uwmadison": {"bold", "dwi", "fmap"},
    # batches D and E
    "madi700": {"dwi", "fmap"},
    "utrecht": set(),
}
#: Top-level files of the archives besides their tables (dropped)
TOP_LEVEL = {"dataset_description.json", "README", "CHANGES"}
#: Wrappers that are not `site-<archive>`
WRAPPERS = {"madi700": ("MADI@700",)}
#: BIDS suffixes of each datatype (of the collections' images)
SUFFIXES = {
    "anat": {"T1w", "T2w", "FLAIR", "PDw", "T2starw", "MP2RAGE", "UNIT1"},
    "func": {"bold", "sbref"},
    "dwi": {"dwi", "sbref"},
    "fmap": {
        "phasediff",
        "magnitude1",
        "magnitude2",
        "phase1",
        "phase2",
        "fieldmap",
        "magnitude",
        "epi",
    },
}
#: Extensions of the members copied
EXTENSIONS = (".nii.gz", ".nii", ".json", ".bval", ".bvec")


def listing(site: str) -> list[str]:
    """Names of the listed members of a collection's archive (one per
    line: georgetown's readme has spaces)"""
    return [
        line
        for line in (DATA / f"{site}.txt")
        .read_text(encoding="utf-8")
        .splitlines()
        if line.strip()
    ]


#: Collections of BIDS-like raw archives that were listed (all but the
#: encrypted ones, whose contents were never seen, and the derivatives
#: collection, `test_prime_georgetown.py`)
LISTED = sorted(
    s for s, c in COLLECTIONS.items() if c.kind == "raw" and not c.encrypted
)


def test_listings():
    """Every collection whose archive can be read has a listing; the
    encrypted ones have none (`test_prime_encrypted.py`)"""
    listed = {
        p.stem
        for p in DATA.glob("*.txt")
        if not p.stem.endswith("-derivatives")
    }
    assert listed == {s for s, c in COLLECTIONS.items() if not c.encrypted}


@pytest.mark.parametrize("site", LISTED)
def test_keys_cover_the_archive(site):
    """The declared keys of a collection classify every image of its
    archive (the listing of the real archive, names only: a suffix with
    no key would only be selectable by `--keys` of nothing), and each
    key has images (in a sampled listing: those of the page excepted)"""
    c = COLLECTIONS[site]
    selection = c.key_aliases().selection()
    found = set()
    for name in listing(site):
        rel = c.remap(tuple(name.split("/")))
        if rel is None or "/" not in rel:
            continue
        if rel.endswith((".nii.gz", ".nii")):
            key = selection.key_of(rel)
            assert key is not None, rel
            found.add(key)
    assert found <= set(c.keys)
    assert set(c.keys) - found == SAMPLED.get(site, set())


def is_bids_name(rel: str) -> bool:
    """Whether a path is a BIDS image (or companion) of a subject folder:
    BIDS labels, known entities once each and in order, the subject (and
    session) of its folders, a suffix of its datatype"""
    if not roaster.bids_labels(rel) or not rel.endswith(EXTENSIONS):
        return False
    parts = rel.split("/")
    folders, name = parts[:-1], parts[-1]
    if len(folders) not in (2, 3) or folders[-1] not in SUFFIXES:
        return False
    stem = name.split(".", 1)[0]
    *entities, suffix = stem.split("_")
    pairs = [e.split("-", 1) for e in entities]
    keys = [k for k, _ in pairs]
    order = list(ENTITY_ORDER)
    if any(k not in order for k in keys) or keys != sorted(
        set(keys), key=order.index
    ):
        return False
    labels = dict(pairs)
    if f"sub-{labels['sub']}" != folders[0]:
        return False
    if len(folders) == 3 and f"ses-{labels.get('ses')}" != folders[1]:
        return False
    return suffix in SUFFIXES[folders[-1]]


@pytest.mark.parametrize("site", LISTED)
def test_rename_rules_give_bids_names(site):
    """Every member of the listing of a collection's archive (in a
    sample: the members seen) maps to a BIDS name of its subject (or to
    a top-level file), its sidecars next to their images"""
    c = COLLECTIONS[site]
    images, sidecars = set(), set()
    for name in listing(site):
        rel = c.remap(tuple(name.split("/")))
        if rel is None:
            # (macOS metadata: AppleDouble files, `.DS_Store`)
            assert any(
                p.startswith("._") or p in JUNK for p in name.split("/")
            ), name
            continue
        if "/" not in rel:
            # (the archive's own tables, with `participants="archive"`)
            assert rel in TOP_LEVEL or (
                c.participants == "archive" and rel in roaster.ARCHIVE_TABLES
            ), rel
            continue
        assert is_bids_name(rel), (name, rel)
        assert c.subject_of(tuple(name.split("/"))) == rel.split("/")[0][4:]
        stem = rel.split(".", 1)[0]
        (sidecars if rel.endswith(".json") else images).add(stem)
    # (a sample may end before the image of its last sidecar)
    assert len(sidecars - images) <= (site in SAMPLED), sidecars - images


def test_declaration_checks(tmp_path, monkeypatch):
    base = dict(
        site="x",
        title="X",
        page="x.html",
        archives=("x.tar.gz",),
        species="Macaca mulatta",
        licence="CC-BY-NC-SA-4.0",
        keys=("T1w",),
    )
    Collection(**base)
    # keys of its own; a licence not in LICENCES with its name
    c = Collection(
        **{
            **base,
            "keys": ("T1w", "epi"),
            "extra_keys": {"epi": {"datatype": ["fmap"], "suffix": ["epi"]}},
        }
    )
    assert c.key_aliases().key_of("sub-1/fmap/sub-1_epi.nii.gz") == "epi"
    dua = Collection(
        **{
            **base,
            "licence": "LicenseRef-NIMH-DUA",
            "licence_name": "NIMH data use agreement",
            "access": "encrypted",
            "password": "Ask INDI",
            "archives": ("x_encrypted.tar.gz",),
        }
    )
    assert dua.licence_info()[0] == "NIMH data use agreement"
    assert "Access: encrypted archive: Ask INDI" in dua.readme()
    afni = (AfniOutput("Anat", "anat", "anat/space-orig_T1w", "x"),)
    derivative = Collection(
        **{
            **base,
            "kind": "derivative",
            "afni_name": "x",
            "afni": afni,
            "keys": ("anat",),
        }
    )
    assert derivative.kind == "derivative"
    for bad in (
        {"keys": ("epi",)},
        {"licence": "MIT"},
        {"access": "encrypted"},  # (no password)
        {"access": "encrypted", "password": "x"},  # (its name)
        {"password": "x"},  # (not encrypted)
        {"kind": "derivative"},  # (no derivative)
        {"kind": "derivative", "afni_name": "x"},  # (no afni)
        {"kind": "derivative", "afni_name": "x", "afni": afni},
        {
            "kind": "derivative",
            "afni_name": "x",
            "afni": afni * 2,
            "keys": ("anat",),
        },
        # (a derivatives collection has no `derivatives` of r63,
        # nor their key)
        {
            "kind": "derivative",
            "afni_name": "x",
            "afni": afni,
            "keys": ("anat",),
            "derivatives": (Derivative("d", "D"),),
        },
        {
            "kind": "derivative",
            "afni_name": "x",
            "keys": ("derivatives",),
            "afni": (AfniOutput("A", "derivatives", "anat/x_T1w", "x"),),
        },
        {
            "kind": "derivative",
            "afni_name": "a_b",
            "afni": afni,
            "keys": ("anat",),
        },
        {"afni_name": "x"},
        {"afni": afni},
        {"licence": "not spdx!"},
        {"archives": ()},
        {"access": "secret"},
        {"kind": "mixed"},
        {"participants": "csv"},
        {"drop_entities": ("foo",)},
        {"entity_map": {"qcq": "bar"}},
        {"default_task": "a_b"},
        {"sidecars": ("missing.json",)},
        {"defaults": {"x": "1"}},
        {"species": ()},
        {"species": ("Macaca mulatta", "Macaca mulatta")},
    ):
        with pytest.raises(ValueError):
            Collection(**{**base, **bad})
    for bad in (
        {"level": "scans"},
        {"level": "sessions"},
        {"units": {"age": "decades"}},
        {"dob": "DOB"},
    ):
        with pytest.raises(ValueError):
            Phenotype("t.csv", "0", "ID", **bad)


def test_named_rules():
    """`drop_entities`, `entity_map`, `default_task` after the regexes
    and `repair_name`, then the entity order"""
    c = dataclasses.replace(
        ECNU,
        drop_entities=("rec",),
        entity_map={"desc": "acq"},
        default_task="rest",
    )
    assert (
        c.remap((W, "sub-1", "func", "sub-1_dir-FH_bold.nii.gz"))
        == "sub-1/func/sub-1_task-rest_dir-FH_bold.nii.gz"
    )
    assert (
        c.remap((W, "sub-1", "func", "sub-1_task-movie_bold.json"))
        == "sub-1/func/sub-1_task-movie_bold.json"
    )
    assert (
        c.remap((W, "sub-1", "anat", "sub-1_run_1_rec-x_desc-y_T1w.json"))
        == "sub-1/anat/sub-1_acq-y_run-1_T1w.json"
    )
    # anatomical files get no task
    assert (
        c.remap((W, "sub-1", "anat", "sub-1_T1w.json"))
        == "sub-1/anat/sub-1_T1w.json"
    )


def test_remap():
    parts = tuple(
        f"{W}/sub-{S1}/ses-001/anat/sub-{S1}_ses-001_run_1_T1w.nii.gz".split(
            "/"
        )
    )
    assert (
        ECNU.remap(parts)
        == f"sub-{S1}/ses-001/anat/sub-{S1}_ses-001_run-1_T1w.nii.gz"
    )
    assert ECNU.subject_of(parts) == S1
    for junk in (
        (W, ".DS_Store"),
        (W, f"sub-{S1}", "._x.json"),
        ("__MACOSX", W, "a"),
        ("other", f"sub-{S1}", "a"),
        (W,),
    ):
        assert ECNU.remap(junk) is None
        assert ECNU.subject_of(junk) is None
    # top-level files are remapped, but have no subject
    assert (
        ECNU.remap((W, "dataset_description.json"))
        == "dataset_description.json"
    )
    assert ECNU.subject_of((W, "dataset_description.json")) is None
    assert ECNU.subject_of((W, "extra", "notes.txt")) is None
    # rename rules come before the generic repairs
    renamed = dataclasses.replace(ECNU, renames=((r"_qcq-[^_/]+", ""),))
    assert (
        renamed.remap((W, "sub-1", "anat", "sub-1_qcq-x_run_2_T1w.json"))
        == "sub-1/anat/sub-1_run-2_T1w.json"
    )


def test_index_subject():
    ds = dataset("prime-ecnu")
    assert (
        ds.index_subject(
            (W, f"sub-{S2}", "ses-001", "func", "x.nii.gz"), "ecnu.tar.gz"
        )
        == S2
    )
    assert (
        ds.index_subject((W, "dataset_description.json"), "ecnu.tar.gz")
        is None
    )


def test_archives_known_without_listing():
    """`info` and the index script get the archives without a listing"""
    [entry] = dataset("prime-ecnu").sources()["s3"].archives()
    assert entry.path == "ecnu.tar.gz" and entry.meta["keys"] == ("raw",)
    assert entry.url.endswith("/fcp-indi/data/Projects/INDI/PRIME/ecnu.tar.gz")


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
        "EchoTime": 0.00338,
        "RepetitionTime": 2.2,
    }
    assert sidecar(root, ses(S2, "func", "task-resting_run-1_bold.json")) == {
        "Manufacturer": "Siemens",
        "MagneticFieldStrength": 3,
        "EchoTime": 0.044,
        "RepetitionTime": 3,
        "TaskName": "resting",
    }
    moco = sidecar(
        root,
        ses(S2, "func", "task-resting_acq-motioncorrection_run-2_bold.json"),
    )
    assert moco["TaskName"] == "resting" and moco["RepetitionTime"] == 3.0
    # images and companions as they are
    data = members()
    assert gzip.decompress(
        raw_file(root, ses(S3, "anat", "run-1_T2w.nii.gz")).read_bytes()
    ) == gzip.decompress(data[anat(S3, "run_1_T2w.nii.gz")])
    assert (
        raw_file(root, ses(S3, "dwi", "run-1_dwi.bval")).read_bytes()
        == b"0 1000\n"
    )
    # curated top-level files (not the archive's description)
    desc = json.loads(
        raw_file(root, "dataset_description.json").read_text(encoding="utf-8")
    )
    assert desc == ECNU.description()
    assert desc["License"] == "CC-BY-NC-SA-4.0"
    assert (
        raw_file(root, "README").read_text(encoding="utf-8") == ECNU.readme()
    )
    rows = read_tsv(raw_file(root, "participants.tsv"))
    assert rows == [
        ["participant_id", "species", "sex", "age", "weight"],
        [f"sub-{S1}", "Macaca mulatta", "M", "3.5", "3.7"],
        [f"sub-{S2}", "Macaca mulatta", "M", "4", "4.4"],
        [f"sub-{S3}", "Macaca mulatta", "F", "2.75", "4.6"],
    ]
    # the pristine copy has every subject of the archive: a row of the
    # page table of a subject that the archive does not hold is dropped,
    # with a note naming it
    original = layout_of(root).original(raw_file(root, "participants.tsv"))
    assert [r[0] for r in read_tsv(original)[1:]] == [
        f"sub-{S1}",
        f"sub-{S2}",
        f"sub-{S3}",
    ]
    assert (
        "phenotype rows for subjects not in the archive, not written: "
        "sub-032299" in caplog.text
    )
    meta = json.loads(
        raw_file(root, "participants.json").read_text(encoding="utf-8")
    )
    assert meta["age"]["Units"] == "year" and "species" in meta
    # warnings: the synthetic table is not the one of the map; the
    # sidecar without image; the member outside the subject folders
    assert "ecnu-kwok.csv changed since its column map" in caplog.text
    assert "1 sidecar(s) of ecnu.tar.gz without an image" in caplog.text
    assert f"{W}/extra/notes.txt" in caplog.text


def test_roast_selection(root):
    report = roast(root, keys=["T1w"], exclude_sub=[int(S1)], display=False)
    assert not report.errors, report.errors
    assert raw_tree(root) == {
        ses(S2, "anat", "run-1_T1w.nii.gz"),
        ses(S2, "anat", "run-1_T1w.json"),
    }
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
        moco = ses(
            S2, "func", "task-resting_acq-motioncorrection_run-2_bold.json"
        )
        assert sidecar(root, moco)["RepetitionTime"] == 3.0
    else:
        assert tree == RAW - jsons


def test_roast_bold_without_sidecar_or_tr(tmp_path):
    """A bold image without sidecar gets TaskName and the header's TR;
    a bold image with no TR anywhere: an error of its sidecar only"""
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_tar(
        root / "sourcedata" / "ecnu.tar.gz",
        {
            func(S2, "task-rest_run-1_bold.nii.gz"): nii_bytes(
                (2, 2, 2, 3), tr=2.5
            ),
            func(S3, "task-rest_run-1_bold.nii.gz"): nii_bytes((2, 2, 2, 3)),
            func(S3, "task-rest_run-1_bold.json"): js({}),
        },
    )
    report = roast(root, keys=["bold"], display=False)
    assert sidecar(root, ses(S2, "func", "task-rest_run-1_bold.json")) == {
        "TaskName": "rest",
        "RepetitionTime": 2.5,
    }
    assert [e[1] for e in report.errors] == [
        f"sub-{S3}_ses-001_task-rest_run-1_bold.json"
    ]
    assert raw_file(
        root, ses(S3, "func", "task-rest_run-1_bold.nii.gz")
    ).exists()


def test_roast_missing_or_corrupt_archive(tmp_path):
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(root)
    (root / "sourcedata" / "ecnu.tar.gz").unlink()
    report = roast(root, display=False)
    assert [e[1] for e in report.errors] == ["ecnu.tar.gz"]
    assert "harvest it first" in str(report.errors)
    assert raw_tree(root) == META  # (the metadata is written)
    (root / "sourcedata" / "ecnu.tar.gz").write_bytes(
        gzip.compress(b"not a tar" * 100)
    )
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
        scenario,
        root,
        lambda **kw: roast(root, display=False, **kw),
        opened,
        a=int(S1),
        b=int(S3),
        label_a=S1,
        label_b=S3,
        archives={"ecnu.tar.gz": ({S1, S2, S3}, "roast/raw/ecnu.tar.gz")},
        keys=KEYS,
        key="T1w",
        absent=32299,
    )


@pytest.fixture
def templates(tmp_path, monkeypatch):
    """Sidecar templates of `prime-ecnu` in a folder of the test"""
    folder = tmp_path / "templates"
    (folder / "ecnu").mkdir(parents=True)
    monkeypatch.setattr(collection_module, "TEMPLATES", folder)

    def declare(**files):
        for name, content in files.items():
            (folder / "ecnu" / name).write_text(
                json.dumps(content), encoding="utf-8"
            )
        monkeypatch.setitem(
            COLLECTIONS,
            "ecnu",
            dataclasses.replace(ECNU, sidecars=tuple(files)),
        )
        return roaster.python_roast("ecnu")

    return declare


def test_sidecar_templates(tmp_path, templates):
    """`Collection.sidecars`: templates of `templates/<site>/` written as
    top-level sidecars (the archive's win by inheritance)"""
    roast_t = templates(**{"T1w.json": {"Manufacturer": "X"}})
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(root)
    report = roast_t(root, keys=["T1w"], display=False)
    assert not report.errors, report.errors
    assert json.loads((root / "T1w.json").read_text(encoding="utf-8")) == {
        "Manufacturer": "X"
    }
    # the archive's T1w sidecars are written as they are (no merge)
    assert sidecar(root, ses(S2, "anat", "run-1_T1w.json")) == {
        "EchoTime": 0.003
    }


@pytest.mark.parametrize("header_tr", [None, 1.0])
def test_sidecar_templates_give_required_fields(
    tmp_path, templates, header_tr
):
    """A template that gives `RepetitionTime` and `TaskName`: an empty
    archive sidecar is not an error without a header TR, and the header
    TR and the task label do not override the template (inheritance)"""
    roast_t = templates(
        **{
            "task-rest_bold.json": {
                "RepetitionTime": 2.5,
                "TaskName": "Resting state",
            }
        }
    )
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    shape = (2, 2, 2, 3)
    make_tar(
        root / "sourcedata" / "ecnu.tar.gz",
        {
            func(S2, "task-rest_run-1_bold.nii.gz"): nii_bytes(
                shape, tr=header_tr
            ),
            func(S2, "task-rest_run-1_bold.json"): js({}),
            # no sidecar at all: none is written (the template has it all)
            func(S3, "task-rest_run-1_bold.nii.gz"): nii_bytes(
                shape, tr=header_tr
            ),
        },
    )
    report = roast_t(root, keys=["bold"], display=False)
    assert not report.errors, report.errors
    assert sidecar(root, ses(S2, "func", "task-rest_run-1_bold.json")) == {}
    assert not raw_file(
        root, ses(S3, "func", "task-rest_run-1_bold.json")
    ).exists()
    assert json.loads(
        (root / "task-rest_bold.json").read_text(encoding="utf-8")
    ) == {"RepetitionTime": 2.5, "TaskName": "Resting state"}


def test_duplicate_outputs(tmp_path):
    """Two members of one output: an error naming both"""
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_tar(
        root / "sourcedata" / "ecnu.tar.gz",
        {
            anat(S1, "run-1_T1w.nii.gz"): nii_bytes(value=1),
            anat(S1, "run_1_T1w.nii.gz"): nii_bytes(value=2),
        },
    )
    report = roast(root, keys=["T1w"], display=False)
    [error] = report.errors
    assert anat(S1, "run-1_T1w.nii.gz") in error[2]
    assert anat(S1, "run_1_T1w.nii.gz") in error[2]


def test_members_skipped_and_sidecars_read(tmp_path, caplog):
    """Labels that are not BIDS labels, unsafe names and links are
    skipped (notes); a sidecar with a BOM is read, an empty one is {}"""
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    archive = root / "sourcedata" / "ecnu.tar.gz"
    archive.parent.mkdir(parents=True)
    with tarfile.open(archive, "w:gz") as tar:
        for name, data in {
            anat(S1, "run-1_T1w.nii.gz"): nii_bytes(),
            anat(S1, "run-1_T1w.json"): b"\xef\xbb\xbf" + js({"A": 1}),
            anat(S2, "run-1_T1w.nii.gz"): nii_bytes(),
            anat(S2, "run-1_T1w.json"): b"",
            f"{W}/sub-03_2/anat/sub-03_2_T1w.nii.gz": nii_bytes(),
            f"{W}/../evil.nii.gz": b"x",
        }.items():
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
        link = tarfile.TarInfo(anat(S3, "run-1_T1w.nii.gz"))
        link.type = tarfile.SYMTYPE
        link.linkname = "/etc/passwd"
        tar.addfile(link)
    report = roast(root, keys=["T1w"], display=False)
    assert not report.errors, report.errors
    assert sidecar(root, ses(S1, "anat", "run-1_T1w.json")) == {"A": 1}
    assert sidecar(root, ses(S2, "anat", "run-1_T1w.json")) == {}
    assert not any("03" in p and "032" not in p for p in raw_tree(root))
    assert report.counts["notes"]["done"] == 4
    for text in (
        "empty sidecar",
        "without BIDS labels",
        "unsafe name",
        "link(s) of ecnu.tar.gz",
    ):
        assert text in caplog.text, text


# ----------------------------------------------------------------------
#   Participants
# ----------------------------------------------------------------------


def tables_of(tmp_path, text=None, collection=ECNU, name="ecnu-kwok.csv"):
    """`page_tables` of a `sourcedata/` with one page table"""
    source = tmp_path / "sourcedata"
    (source / "phenotype").mkdir(parents=True, exist_ok=True)
    if text is not None:
        (source / "phenotype" / name).write_text(text, encoding="utf-8")
    return phenotype.page_tables(collection, source)


def test_participants_page_table_of_the_map(tmp_path, monkeypatch):
    """The table the map was written for: read without a note"""
    digest = hashlib.sha256(CSV.encode()).hexdigest()
    c = dataclasses.replace(
        ECNU,
        phenotypes=(dataclasses.replace(ECNU.phenotypes[0], sha256=digest),),
    )
    csv = tmp_path / "t.csv"
    csv.write_bytes(CSV.encode())
    tables = tables_of(tmp_path, collection=c)
    (tmp_path / "sourcedata" / "phenotype" / "ecnu-kwok.csv").write_bytes(
        CSV.encode()
    )
    tables = phenotype.page_tables(c, tmp_path / "sourcedata")
    assert [r["participant_id"] for r in tables.participants] == [
        f"sub-{S1}",
        f"sub-{S2}",
        f"sub-{S3}",
        "sub-032299",
    ]
    assert tables.notes == [] and tables.sessions == []


@pytest.mark.requires_prime_data
@pytest.mark.parametrize(
    "text,why",
    [
        ("Subject,Age (years),Weight (kg),Sex\n1,2,3,M\n", "no column"),
        (
            "Subject ID,Age (years),Weight (kg),Sex\n1,two,3,M\n",
            "not a number",
        ),
        ("Subject ID,Age (years),Weight (kg),Sex\n1,2,3,X\n", "unknown sex"),
        (
            "Subject ID,Age (years),Weight (kg),Sex\n1,2,3,M\n1,2,3,M\n",
            "listed twice",
        ),
        (
            "Subject ID,Age (years),Weight (kg),Sex\n1_a,2,3,M\n",
            "not a subject label",
        ),
    ],
)
def test_participants_fallback(tmp_path, text, why):
    """A page table that the map does not read: the bundled table"""
    tables = tables_of(tmp_path, text)
    with pytest.raises(TableError, match=why):
        phenotype.read_page(
            tmp_path / "sourcedata" / "phenotype" / "ecnu-kwok.csv",
            ECNU,
            ECNU.phenotypes[0],
        )
    assert tables.participants == phenotype.read_bundled(
        ECNU.fallback, phenotype.header(ECNU)
    )
    assert why in tables.notes[0]
    assert f"table of the {PKG} is used" in tables.notes[1]


@pytest.mark.requires_prime_data
def test_participants_without_page_table(tmp_path, capsys):
    """Not harvested: the bundled table, with a note at every roast (on
    the console after the display); a collection whose page has no
    table: the bundled table, silently"""
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(root, csv=None)
    for _ in range(2):
        bx("prime-ecnu", "roast", "--out", root, "--keys", "meta")
        out = capsys.readouterr().out
        assert "Notes (2):" in out
        assert "ecnu-kwok.csv not found in sourcedata/phenotype/" in out
        assert f"{PKG} is used" in out
    original = layout_of(root).original(root / "participants.tsv")
    assert original.read_text(encoding="utf-8") == ECNU.fallback.read_text(
        encoding="utf-8"
    )
    chen = COLLECTIONS["ecnu-chen"]
    tables = phenotype.page_tables(chen, tmp_path / "sourcedata")
    assert len(tables.participants) == 10 and tables.notes == []


def test_participants_without_data_package(tmp_path, monkeypatch, capsys):
    """Without the curated tables (the `data-nc` extra): the subjects
    on disk with their species (and the collection's defaults), one note
    that names the extra"""
    monkeypatch.setattr(bundled, "package_root", lambda package: None)
    assert ECNU.fallback is None
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(root, csv=None)
    bx("prime-ecnu", "roast", "--out", root, "--keys", "meta", "T1w")
    out = capsys.readouterr().out
    # one note: why the page table is not used, and what is done (the
    # others: the member outside the subject folders, and the FLAIR
    # sidecar without its image, which follows the T1w key as its image
    # would: an anat image of no key of the collection)
    notes = out.split("Notes (3):\n", 1)[1].splitlines()
    [note] = [n for n in notes if "participants" in n]
    assert "ecnu-kwok.csv not found" in note
    assert PKG in note and "pip install" in note
    assert read_tsv(root / "participants.tsv") == [
        ["participant_id", "species", "sex", "age", "weight"],
        [f"sub-{S1}", "Macaca mulatta", "n/a", "n/a", "n/a"],
        [f"sub-{S2}", "Macaca mulatta", "n/a", "n/a", "n/a"],
    ]
    # ecnu-chen: every subject male (the page), with its source
    chen = COLLECTIONS["ecnu-chen"]
    rows = phenotype.apply_defaults(
        phenotype.complete([], ["032279"], chen), chen
    )
    assert rows == [
        {
            "participant_id": "sub-032279",
            "species": "Macaca mulatta",
            "sex": "M",
        }
    ]
    assert (
        "All male" in phenotype.participants_json(chen)["sex"]["Description"]
    )


@pytest.mark.requires_prime_data
@pytest.mark.parametrize(
    "version,older",
    [("0.6.0", False), ("0.7.0", False), ("0.5.0", True), ("0.1.0", True)],
)
def test_participants_data_package_without_the_table(
    tmp_path, monkeypatch, version, older
):
    """The data package installed, but without the collection's table
    (an older package): the note says to upgrade it, not to install it"""
    data_nc = pytest.importorskip("brainspresso_data_nc")
    monkeypatch.setattr(
        collection_module,
        "data_tables",
        lambda package="nc": tmp_path / "tables",
    )
    monkeypatch.setattr(data_nc, "__version__", version)
    tables = phenotype.page_tables(
        COLLECTIONS["ohsu"], tmp_path / "sourcedata"
    )
    assert tables.participants == []
    [note] = tables.notes
    assert (
        f"brainspresso-data-nc {version} has no participants table "
        "for ohsu: upgrade it" in note
    )
    assert ("needs 0.6.0 or later" in note) == older
    assert "install it" not in note


@pytest.mark.parametrize("key", sorted(bundled.PACKAGES))
def test_data_package_version(key):
    """The version of a data package is that of its pyproject.toml, the
    one that brainspresso's extra requires (`bundled.PACKAGES`)"""
    package = bundled.PACKAGES[key]
    repo = Path(__file__).parents[1]
    folder = repo / package.folder
    pyproject = (folder / "pyproject.toml").read_text(encoding="utf-8")
    init = (folder / "src" / package.module / "__init__.py").read_text(
        encoding="utf-8"
    )
    assert f'\nversion = "{package.version}"\n' in pyproject
    assert f'\n__version__ = "{package.version}"\n' in init
    assert (
        f"{package.extra} =\n    {package.distribution}>={package.version}\n"
    ) in (repo / "setup.cfg").read_text(encoding="utf-8")


def test_collections_data_package():
    """The curated tables of a collection are in the data package of its
    licence class: open (MADI@700, CC BY-SA 4.0) or non-commercial"""
    assert COLLECTIONS["madi700"].data_package == "open"
    assert {
        c.data_package for s, c in COLLECTIONS.items() if s != "madi700"
    } == {"nc"}
    repo = Path(__file__).parents[1] / "packages"
    for site, c in COLLECTIONS.items():
        package = bundled.PACKAGES[c.data_package]
        other = bundled.PACKAGES["nc" if c.data_package == "open" else "open"]
        mine = repo / package.distribution / "src" / package.module / "prime"
        theirs = repo / other.distribution / "src" / other.module / "prime"
        assert (mine / site / "participants.tsv").is_file(), site
        assert not (theirs / site).exists(), site


def test_participants_completed_from_disk(root):
    """Subjects on disk that the table does not list get a row (species
    of the collection, n/a elsewhere): princeton's case"""
    csv = root / "sourcedata" / "phenotype" / "ecnu-kwok.csv"
    csv.write_text(
        CSV.replace(f"{int(S3)},2.75,4.6,F\r\n", ""), encoding="utf-8"
    )
    report = roast(root, display=False)
    assert not report.errors
    rows = read_tsv(raw_file(root, "participants.tsv"))
    assert rows[-1] == [f"sub-{S3}", "Macaca mulatta", "n/a", "n/a", "n/a"]
    assert [r[0] for r in rows[1:]] == [f"sub-{S1}", f"sub-{S2}", f"sub-{S3}"]


def test_page_table_maps(tmp_path):
    """Value aliases, units, ages from dates of birth, several tables
    (merged), a table per session, a curated table (never parsed)"""
    people = Phenotype(
        "people.csv",
        "0",
        "ID",
        columns={"species": "Species", "sex": "Sex", "weight": "W"},
        values={
            "species": {
                "Macaca mulatta (Rhesus)": "Macaca mulatta",
                "Mmulatta": "Macaca mulatta",
                "Macaque fascicularis": "Macaca fascicularis",
            }
        },
        units={"weight": "g"},
        dob="DOB",
        scan_date="2020-01-01",
        date_formats=("%m/%d/%y",),
        extra={"origin": ("Origin", "Where the animal comes from")},
    )
    more = Phenotype(
        "more.csv",
        "0",
        "ID",
        columns={"sex": "Sex"},
        extra={"cage": ("Cage", "Cage")},
    )
    visits = Phenotype(
        "visits.csv",
        "0",
        "ID",
        level="sessions",
        session="Session",
        columns={"age": "Age (months)"},
        units={"age": "months"},
    )
    notes = Phenotype("notes.csv", "0", "ID", curated=True)
    c = dataclasses.replace(ECNU, phenotypes=(people, more, visits, notes))
    source = tmp_path / "sourcedata" / "phenotype"
    source.mkdir(parents=True)
    (source / "people.csv").write_text(
        "ID,Species,Sex,W,DOB,Origin\n"
        "1,Macaca mulatta (Rhesus),M,5500,1/1/14,China\n"
        "2,mmulatta,F,,,\n3,Macaque  fascicularis,,4000,7/1/15,\n",
        encoding="utf-8",
    )
    (source / "more.csv").write_text(
        "ID,Sex,Cage\n3,F,A\n4,M,B\n", encoding="utf-8"
    )
    (source / "visits.csv").write_text(
        "ID,Session,Age (months)\n1,1,72\n1,2,78\n3,1,54\n", encoding="utf-8"
    )
    (source / "notes.csv").write_text("transposed,table\n", encoding="utf-8")
    tables = phenotype.page_tables(c, tmp_path / "sourcedata")
    assert phenotype.header(c) == [
        "participant_id",
        "species",
        "sex",
        "age",
        "weight",
        "origin",
        "cage",
    ]
    assert phenotype.render(tables.participants, phenotype.header(c)) == [
        phenotype.header(c),
        ["sub-000001", "Macaca mulatta", "M", "6", "5.5", "China", "n/a"],
        ["sub-000002", "Macaca mulatta", "F", "n/a", "n/a", "n/a", "n/a"],
        ["sub-000003", "Macaca fascicularis", "F", "4.5", "4", "n/a", "A"],
        ["sub-000004", "Macaca mulatta", "M", "n/a", "n/a", "n/a", "B"],
    ]
    assert phenotype.session_header(c) == ["session_id", "age"]
    assert [
        (r["participant_id"], r["session_id"], r["age"])
        for r in tables.sessions
    ] == [
        ("sub-000001", "ses-001", "6"),
        ("sub-000001", "ses-002", "6.5"),
        ("sub-000003", "ses-001", "4.5"),
    ]
    # every table changed (digest "0"): one note each, no fallback
    assert len(tables.notes) == 3 and all("changed" in n for n in tables.notes)
    assert phenotype.participants_json(c)["origin"] == {
        "Description": "Where the animal comes from"
    }


def test_sessions_tables_written(tmp_path, monkeypatch):
    """A page table per session: `sub-<label>_sessions.tsv` (and its
    dictionary) for the subjects on disk"""
    visits = Phenotype(
        "ecnu-kwok.csv",
        "0",
        "Subject ID",
        level="sessions",
        session="Session",
        columns={"weight": "Weight (kg)"},
    )
    monkeypatch.setitem(
        COLLECTIONS,
        "ecnu",
        dataclasses.replace(ECNU, phenotypes=(*ECNU.phenotypes, visits)),
    )
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(
        root,
        csv=CSV.replace("Sex\r\n", "Sex,Session\r\n")
        .replace(",M\r\n", ",M,1\r\n")
        .replace(",F\r\n", ",F,1\r\n")
        .replace(",Male\r\n", ",Male,1\r\n"),
    )
    report = roaster.python_roast("ecnu")(root, display=False)
    assert not report.errors, report.errors
    assert read_tsv(root / f"sub-{S1}" / f"sub-{S1}_sessions.tsv") == [
        ["session_id", "weight"],
        ["ses-001", "3.7"],
    ]
    assert (
        json.loads(
            (root / f"sub-{S1}" / f"sub-{S1}_sessions.json").read_text(
                encoding="utf-8"
            )
        )["weight"]["Units"]
        == "kg"
    )
    assert not (root / "sub-032299").exists()


def test_participants_from_the_archive(tmp_path, monkeypatch):
    """`participants="archive"`: the archive's own table (quoted cells,
    no species column) and `phenotype/` tables win"""
    monkeypatch.setitem(
        COLLECTIONS, "ecnu", dataclasses.replace(ECNU, participants="archive")
    )
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(root)
    archive = root / "sourcedata" / "ecnu.tar.gz"
    make_tar(
        archive,
        {
            f"{W}/participants.tsv": b'"participant_id"\t"sex"\n'
            b'"sub-032209"\t"M"\n"032210"\t""\n',
            f"{W}/participants.json": js({"sex": {"Description": "Sex"}}),
            f"{W}/phenotype/scores.tsv": b'"participant_id"\t"score"\n'
            b'"sub-032209"\t"1"\n',
            **{k: v for k, v in members().items() if "/sub-" in k},
        },
    )
    ds = dataset("prime-ecnu")
    assert ds.index_needs(
        (W, "participants.tsv"), archive.name, lambda k: True
    )
    assert not ds.index_needs(
        (W, "dataset_description.json"), archive.name, lambda k: True
    )
    report = roaster.python_roast("ecnu")(root, display=False)
    assert not report.errors, report.errors
    assert read_tsv(root / "participants.tsv") == [
        ["participant_id", "species", "sex"],
        ["sub-032209", "Macaca mulatta", "M"],
        ["sub-032210", "Macaca mulatta", "n/a"],
        ["sub-032211", "Macaca mulatta", "n/a"],
    ]
    meta = json.loads((root / "participants.json").read_text(encoding="utf-8"))
    assert meta["sex"] == {"Description": "Sex"} and "species" in meta
    assert read_tsv(root / "phenotype" / "scores.tsv") == [
        ["participant_id", "score"],
        ["sub-032209", "1"],
    ]


def test_participants_values():
    assert phenotype.participant_label(" 32209 ", 6) == "032209"
    assert phenotype.participant_label("sub-m01", 6) == "m01"
    assert phenotype.session_label("2", 3) == "002"
    assert phenotype.species("Macaca  fascicularis") == "Macaca fascicularis"
    assert phenotype.species("rhesus") == "Macaca mulatta"
    assert phenotype.sex("Female") == "F" and phenotype.sex("") == "n/a"
    assert phenotype.number("4.0", "age") == "4"
    assert phenotype.number("18", "age", "months") == "1.5"
    assert phenotype.number("11", "weight", "lb") == "4.99"
    assert (
        phenotype.age_from_dates("2014-01-01", "2016-01-01", ("%Y-%m-%d",))
        == "2"
    )
    for bad in (
        lambda: phenotype.species("Homo sapiens"),
        lambda: phenotype.age_from_dates("2", "1", ("%Y",)),
    ):
        with pytest.raises(TableError):
            bad()


def test_make_prime_phenotypes(tmp_path, monkeypatch, capsys):
    """The script writes the bundled table (data package) from a page
    table (`--force` for a table of another digest), `--check` compares
    it; it offers only the collections whose page table a map reads"""
    monkeypatch.setattr(
        script, "tables", lambda site: tmp_path / "tables" / site
    )
    csv = tmp_path / "t.csv"
    csv.write_text(CSV, encoding="utf-8")
    assert script.main(["ecnu", str(csv)]) == 2
    assert "is not the one of the map" in capsys.readouterr().err
    assert script.main(["ecnu", str(csv), "--force"]) == 0
    out = tmp_path / "tables" / "ecnu" / "participants.tsv"
    assert (
        out.read_text(encoding="utf-8").splitlines()[1]
        == f"sub-{S1}\tMacaca mulatta\tM\t3.5\t3.7"
    )
    assert script.main(["ecnu", str(csv), "--force", "--check"]) == 0
    out.write_text("edited", encoding="utf-8")
    assert script.main(["ecnu", str(csv), "--force", "--check"]) == 1
    assert "ecnu-chen" not in script.mapped()
    with pytest.raises(SystemExit):
        script.main(["ecnu-chen", str(csv)])
    # a collection whose page has no table: the subjects of a listing,
    # with the species and the defaults of the declaration
    assert "ecnu-chen" in script.listed() and "caltech" in script.listed()
    listing = tmp_path / "listing.txt"
    # (one name per line: blank lines skipped, a name may hold a space)
    listing.write_text(
        "site-ohsu/sub-032217/ses-001/anat/sub-032217_ses-001_run-1_T1w"
        ".nii.gz\n\nsite-ohsu/dataset_description.json\n  \n"
        "site-ohsu/sub-032216/ses-001/anat/sub-032216_ses-001_run-1_T2w"
        ".nii.gz\nsite-ohsu/sub-032215/notes on it.txt\n",
        encoding="utf-8",
    )
    assert script.main(["ohsu", "--listing", str(listing)]) == 0
    out = tmp_path / "tables" / "ohsu" / "participants.tsv"
    assert out.read_text(encoding="utf-8").splitlines() == [
        "participant_id\tspecies\tsex\tage\tweight",
        "sub-032215\tMacaca mulatta\tM\t5\tn/a",
        "sub-032216\tMacaca mulatta\tM\t5\tn/a",
        "sub-032217\tMacaca mulatta\tM\t5\tn/a",
    ]
    assert script.main(["ohsu", "--listing", str(listing), "--check"]) == 0
    for args in (
        ["ohsu", str(csv)],
        ["ohsu"],
        ["ohsu", "--listing", str(listing), "--force"],
        ["ecnu", str(csv), "--listing", str(listing)],
    ):
        with pytest.raises(SystemExit):
            script.main(args)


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
        loop.stop
    )


class Host:
    """A fake `fcp-indi` bucket (listing, ranges, cut GETs) and INDI site."""

    def __init__(self):
        self.objects = {}  # key -> (bytes, Last-Modified)
        self.files = {}  # INDI files: name -> bytes
        self.cut = {}  # key -> number of GETs to cut
        self.gets = []  # (key, Range)
        self.listings = []  # prefixes listed

    def put(self, key, data, mtime="2020-01-01T00:00:00.000Z"):
        self.objects[f"data/Projects/INDI/PRIME/{key}"] = (data, mtime)

    def app(self):
        async def listing(request):
            prefix = request.query.get("prefix", "")
            self.listings.append(prefix)
            contents = "".join(
                f"<Contents><Key>{escape(k)}</Key><LastModified>{m}"
                f"</LastModified><ETag>&quot;{hashlib.md5(d).hexdigest()}-2"
                f"&quot;</ETag><Size>{len(d)}</Size></Contents>"
                for k, (d, m) in sorted(self.objects.items())
                if k.startswith(prefix)
            )
            return web.Response(
                text='<ListBucketResult xmlns="http://s3.amazonaws.com/doc/'
                '2006-03-01/"><IsTruncated>false</IsTruncated>'
                f"{contents}</ListBucketResult>",
                content_type="application/xml",
            )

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
            headers = {
                "Content-Length": str(len(body)),
                "Accept-Ranges": "bytes",
            }
            if status == 206:
                headers["Content-Range"] = (
                    f"bytes {start}-{len(data) - 1}/{len(data)}"
                )
            resp = web.StreamResponse(status=status, headers=headers)
            await resp.prepare(request)
            if self.cut.get(key):
                self.cut[key] -= 1
                await resp.write(body[: len(body) // 2])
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
    monkeypatch.setattr(
        fcp, "get_bucket", lambda: S3Bucket("fcp-indi", endpoint=url)
    )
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
    host.put(
        "ecnu.tar.gz", data + b"\0" * 1024, mtime="2021-01-01T00:00:00.000Z"
    )
    bx("prime-ecnu", "harvest", tmp_path, "--keys", "raw")
    assert archive.read_bytes() == data  # (skip: the default)
    bx(
        "prime-ecnu",
        "harvest",
        tmp_path,
        "--keys",
        "raw",
        "--if-exists",
        "refresh",
    )
    assert archive.read_bytes() == data + b"\0" * 1024


@pytest.mark.requires_prime_data
def test_harvest_page_table_missing(tmp_path, host, caplog):
    """A page table that cannot be fetched: a failed download, the
    archive is harvested; the roast uses the bundled table"""
    host.put("ecnu.tar.gz", archive_bytes(tmp_path))
    bx("prime-ecnu", "harvest", tmp_path, fails=True)
    root = tmp_path / "PRIME-DE" / "ecnu"
    assert (root / "sourcedata" / "ecnu.tar.gz").exists()
    assert not (root / "sourcedata" / "phenotype" / "ecnu-kwok.csv").exists()
    bx("prime-ecnu", "roast", tmp_path, "--keys", "meta")
    assert (
        read_tsv(layout_of(root).original(raw_file(root, "participants.tsv")))[
            1
        ][0]
        == "sub-032209"
    )
    assert f"{PKG} is used" in caplog.text


def test_harvest_archive_missing_from_bucket(tmp_path, host):
    with pytest.raises(AssertionError):
        bx("prime-ecnu", "harvest", tmp_path, "--keys", "raw")


def test_harvest_takes_no_sessions():
    """Whole archives: no `--ses`; `--sub` only with indexes, or when the
    collection says so (`harvest_subjects`)"""
    ds = dataset("prime-ecnu")
    assert "sessions" not in ds.groups("harvest")
    assert "sessions" in ds.groups("roast")
    assert "subjects" not in ds.groups("harvest")
    parts = PrimeDataset(dataclasses.replace(ECNU, harvest_subjects=True))
    assert "subjects" in parts.groups("harvest")


def test_info(capsys):
    bx("prime-ecnu", "info")
    out = capsys.readouterr().out
    for text in (
        "PRIME-DE East China Normal University (Kwok)",
        "roast keys: meta, T1w, T2w, bold, dwi",
        "species: Macaca mulatta",
        "license: CC-BY-NC-SA-4.0",
        "archives: ecnu.tar.gz",
        "files/ecnu-kwok.csv",
    ):
        assert text in out
    bx("prime-ecnu-chen", "info")
    assert f"curated table of the {PKG}" in capsys.readouterr().out


def index_of(name: str, data: bytes):
    """The archive index of a tarball served by `Host` (its ETag)."""
    with tarfile.open(fileobj=io.BytesIO(data)) as tar:
        members = [(m.name, m.size, m.offset) for m in tar if m.isfile()]
    return ArchiveIndex(
        name,
        len(data),
        members,
        etag=f'"{hashlib.md5(data).hexdigest()}-2"',
        built={"date": "2026-11-29", "by": "test"},
    )


def test_harvest_sub_with_indexes(tmp_path, host, monkeypatch, caplog):
    """With bundled indexes (#54): harvest takes `--sub`, skips the
    archives of a collection that hold no selected subject (recorded:
    the roast does not report them missing), and refuses a `--sub` that
    no archive holds before any download"""
    part2 = {
        func("032212", "task-rest_run-1_bold.nii.gz"): nii_bytes(
            (2, 2, 2, 3), tr=2.0
        )
    }
    make_tar(tmp_path / "p2.tar.gz", part2)
    data1, data2 = (
        archive_bytes(tmp_path),
        (tmp_path / "p2.tar.gz").read_bytes(),
    )
    host.put("ecnu.tar.gz", data1)
    host.put("part2.tar.gz", data2)
    monkeypatch.setitem(
        COLLECTIONS,
        "ecnu",
        dataclasses.replace(ECNU, archives=("ecnu.tar.gz", "part2.tar.gz")),
    )
    folder = tmp_path / "index"
    index_of("ecnu.tar.gz", data1).dump(folder)
    index_of("part2.tar.gz", data2).dump(folder)
    monkeypatch.setattr(PrimeDataset, "index_folder", lambda self: folder)
    assert dataset("prime-ecnu").harvest_takes_subjects()
    with pytest.raises(AssertionError):
        bx(
            "prime-ecnu",
            "harvest",
            tmp_path,
            "--sub",
            "99999",
            "--keys",
            "raw",
        )
    assert not any(k.endswith(".tar.gz") for k, _ in host.gets)
    bx("prime-ecnu", "harvest", tmp_path, "--sub", "32212", "--keys", "raw")
    src = tmp_path / "PRIME-DE" / "ecnu" / "sourcedata"
    assert (src / "part2.tar.gz").exists()
    assert not (src / "ecnu.tar.gz").exists()
    assert "ecnu.tar.gz" in json.loads(
        (
            tmp_path
            / "PRIME-DE"
            / "ecnu"
            / ".brainspresso"
            / "skipped_archives.json"
        ).read_text(encoding="utf-8")
    )
    root = tmp_path / "PRIME-DE" / "ecnu"
    report = roaster.python_roast("ecnu")(root, sub=[32212], display=False)
    assert not report.errors, report.errors
    assert raw_tree(root) >= {
        ses("032212", "func", "task-rest_run-1_bold.nii.gz")
    }
    # a roast of a subject of the skipped archive: it is missing (an
    # error), and no archive on disk holds it (a `UsageError`)
    with pytest.raises(UsageError, match="No selected subject"):
        roaster.python_roast("ecnu")(root, sub=[int(S1)], display=False)
    assert "ecnu.tar.gz not found" in caplog.text


def test_roast_sub_that_no_archive_holds(tmp_path, capsys):
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(root)
    with pytest.raises(AssertionError):
        bx("prime-ecnu", "roast", "--out", root, "--sub", "99999")
    assert (
        "No selected subject is in the archives of prime-ecnu: 099999"
        in capsys.readouterr().err
    )
    bx("prime-ecnu", "roast", "--out", root, "--sub", S1, "99999")


# ----------------------------------------------------------------------
#   Review follow-ups of #55
# ----------------------------------------------------------------------


def test_help_of_a_licence_not_in_the_table():
    """Any SPDX id (or `LicenseRef-`): the help names its licence_name"""
    c = dataclasses.replace(
        ECNU,
        licence="LicenseRef-custom",
        licence_name="Custom",
        licence_url="u",
        licence_terms="t",
    )
    assert "* **License**       Custom" in PrimeDataset(c).help


def two_archives(root):
    """`ecnu.tar.gz` and `part2.tar.gz`, each with notes of its own"""
    make_source(root)
    make_tar(
        root / "sourcedata" / "part2.tar.gz",
        {
            func("032212", "task-rest_run-1_bold.nii.gz"): nii_bytes(
                (2, 2, 2, 3), tr=2.0
            ),
            anat("032212", "run-1_T2w.json"): js({}),
            f"{W}/sub-032212/ses-001/anat/ .nii.gz": nii_bytes(),
        },
    )


@pytest.mark.parametrize("jobs", [1, 2])
def test_notes_of_workers_and_of_skipped_shards(
    tmp_path, monkeypatch, capsys, jobs
):
    """The notes of the archives: those of shards run in worker processes
    (`--jobs 2`), and again those of shards skipped as unchanged"""
    monkeypatch.setitem(
        COLLECTIONS,
        "ecnu",
        dataclasses.replace(ECNU, archives=("ecnu.tar.gz", "part2.tar.gz")),
    )
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    two_archives(root)
    opened = open_spy(monkeypatch, roaster)
    outputs = []
    for _ in range(2):
        bx("prime-ecnu", "roast", "--out", root, "--jobs", str(jobs))
        out = capsys.readouterr().out
        outputs.append(out.split("Notes (", 1)[1])
    if jobs == 1:  # (the second run skips both shards)
        assert sorted(opened) == ["ecnu.tar.gz", "part2.tar.gz"]
    # (kept in the records of the shards)
    states = read_task_states(layout_of(root).state)
    assert all(
        states[f"roast/raw/{name}"]["notes"]
        for name in ("ecnu.tar.gz", "part2.tar.gz")
    )
    assert outputs[0] == outputs[1]
    notes = outputs[0]
    for text in (
        "1 sidecar(s) of ecnu.tar.gz without an image",
        "1 member(s) of ecnu.tar.gz outside the subject folders",
        "1 sidecar(s) of part2.tar.gz without an image",
        "1 member(s) of part2.tar.gz outside the subject folders",
    ):
        assert text in notes, text
    # (the Python API: `Report.notes`)
    report = roast(root, display=False, jobs=jobs)
    assert {m for _, _, m in report.notes if "part2.tar.gz" in m}


def test_member_without_a_file_name_label(tmp_path):
    """`anat/ .nii.gz` is not a BIDS name: skipped (a note)"""
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_tar(
        root / "sourcedata" / "ecnu.tar.gz",
        {
            anat(S1, "run-1_T1w.nii.gz"): nii_bytes(),
            f"{W}/sub-{S1}/ses-001/anat/ .nii.gz": nii_bytes(),
            f"{W}/sub-{S1}/ses-001/anat/sub-_T1w.nii.gz": nii_bytes(),
        },
    )
    report = roast(root, keys=["T1w"], display=False)
    assert not report.errors, report.errors
    assert raw_tree(root) == {ses(S1, "anat", "run-1_T1w.nii.gz")}
    [note] = [m for _, _, m in report.notes if "member(s)" in m]
    assert "2 member(s) of ecnu.tar.gz" in note
    assert roaster.bids_labels(ses(S1, "anat", "run-1_T1w.nii.gz"))
    assert roaster.bids_labels(f"sub-{S1}/sub-{S1}_sessions.tsv")
    assert not roaster.bids_labels(f"sub-{S1}/anat/ .nii.gz")
    assert not roaster.bids_labels(f"sub-{S1}/anat/sub-{S1}_ses-a b_T1w.nii")


def test_sidecar_with_nan(tmp_path):
    """NaN or Infinity in a sidecar (not JSON): the key dropped, a note"""
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_tar(
        root / "sourcedata" / "ecnu.tar.gz",
        {
            anat(S1, "run-1_T1w.nii.gz"): nii_bytes(),
            anat(
                S1, "run-1_T1w.json"
            ): b'{"EchoTime": NaN, "A": 1, "B": [1, -Infinity]}',
        },
    )
    report = roast(root, keys=["T1w"], display=False)
    assert not report.errors, report.errors
    text = raw_file(root, ses(S1, "anat", "run-1_T1w.json")).read_text(
        encoding="utf-8"
    )

    def strict(value):
        raise ValueError(value)

    assert json.loads(text, parse_constant=strict) == {"A": 1}
    [note] = [m for _, _, m in report.notes if "finite" in m]
    assert "EchoTime, B not a finite number" in note


def test_python_roast_sub_that_no_archive_holds(tmp_path):
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(root)
    with pytest.raises(
        UsageError,
        match="No selected subject is in the archives of prime-ecnu: 000999",
    ):
        roast(root, sub=["999"], display=False)
    report = roast(root, sub=[int(S1), 999], display=False)
    assert not report.errors, report.errors


def archive_tables_collection(monkeypatch):
    """`participants="archive"`, the tables in an archive of their own"""
    monkeypatch.setitem(
        COLLECTIONS,
        "ecnu",
        dataclasses.replace(
            ECNU,
            participants="archive",
            archives=("ecnu.tar.gz", "tables.tar.gz"),
        ),
    )


def test_tables_archive_skipped_by_harvest(tmp_path, monkeypatch, capsys):
    """`harvest --keys raw --sub` skipped the archive of the tables: the
    note names it, and how to get it (not "roast its images once")"""
    archive_tables_collection(monkeypatch)
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(root)
    state = Path(layout_of(root).state)
    state.mkdir(parents=True, exist_ok=True)
    (state / "skipped_archives.json").write_text(
        json.dumps({"tables.tar.gz": {"source": "s3", "subjects": []}}),
        encoding="utf-8",
    )
    bx("prime-ecnu", "roast", "--out", root, "--sub", S1)
    out = capsys.readouterr().out
    assert (
        "not harvested, tables.tar.gz may hold the tables of the "
        "collection" in out
    )
    # (no index says which archive holds them: a harvest of raw and meta)
    assert (
        "harvest with `--keys raw meta` (or no `--keys`) and the same "
        "--sub" in out
    )
    assert "roast its images once" not in out


def test_phenotype_tables_of_the_archive_repaired(tmp_path, monkeypatch):
    """A `phenotype/` row whose participant_id has no `sub-`: repaired as
    in `participants.tsv`, kept in the visible table"""
    monkeypatch.setitem(
        COLLECTIONS, "ecnu", dataclasses.replace(ECNU, participants="archive")
    )
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(root)
    make_tar(
        root / "sourcedata" / "ecnu.tar.gz",
        {
            f"{W}/participants.tsv": b"participant_id\tsex\n032209\tM\n"
            b"032210\tF\n",
            f"{W}/phenotype/scores.tsv": b"participant_id\tscore\n"
            b"sub-032209\t1\n032210\t2\n",
            **{
                k: v
                for k, v in members().items()
                if f"/sub-{S3}/" not in k and "/sub-" in k
            },
        },
    )
    report = roaster.python_roast("ecnu")(root, display=False)
    assert not report.errors, report.errors
    assert read_tsv(root / "phenotype" / "scores.tsv") == [
        ["participant_id", "score"],
        ["sub-032209", "1"],
        ["sub-032210", "2"],
    ]


# ----------------------------------------------------------------------
#   Review of #56
# ----------------------------------------------------------------------


def test_sidecar_with_nan_as_text(tmp_path):
    """ "NaN"/"inf" stored as text: not turned into non-finite numbers by
    the repairs (`to_number`), dropped with a note"""
    assert to_number("NaN") is None and to_number(" -inf ") is None
    assert to_number("2.5") == 2.5
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_tar(
        root / "sourcedata" / "ecnu.tar.gz",
        {
            anat(S1, "run-1_T1w.nii.gz"): nii_bytes(),
            anat(S1, "run-1_T1w.json"): js(
                {
                    "EchoTime": "NaN",
                    "RepetitionTime": "2.2",
                    "FlipAngle": " inf ",
                    "Description": "Infinity scan",
                }
            ),
        },
    )
    report = roast(root, keys=["T1w"], display=False)
    assert not report.errors, report.errors
    text = raw_file(root, ses(S1, "anat", "run-1_T1w.json")).read_text(
        encoding="utf-8"
    )

    def strict(value):
        raise ValueError(value)

    assert json.loads(text, parse_constant=strict) == {
        "RepetitionTime": 2.2,
        "Description": "Infinity scan",
    }
    [note] = [m for _, _, m in report.notes if "finite" in m]
    # (text of numeric keys is kept as `<key>Text` by the repairs)
    assert "EchoTimeText, FlipAngleText not a finite number" in note


def test_meta_roast_of_a_fresh_dataset_with_sub(tmp_path, capsys):
    """`--keys meta --sub` reads no archive: no "No selected subject"
    error on a fresh dataset (bx and the Python API); once an archive
    shard has run, a `--sub` that none holds is one"""
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(root)
    report = roast(root, keys=["meta"], sub=[999], display=False)
    assert not report.errors, report.errors
    bx("prime-ecnu", "roast", "--out", root, "--keys", "meta", "--sub", "999")
    assert "No selected subject" not in capsys.readouterr().err
    roast(root, keys=["T1w"], display=False)
    with pytest.raises(UsageError, match="No selected subject"):
        roast(root, keys=["meta"], sub=[999], display=False)


def test_notes_of_skipped_shards_not_replayed_when_narrower(root, capsys):
    """A re-roast of fewer subjects skips the shard: the notes of the
    first run (about other subjects) are not printed again"""
    bx("prime-ecnu", "roast", "--out", root)
    assert f"sub-{S3}_ses-001_run-1_FLAIR.json" in capsys.readouterr().out
    bx("prime-ecnu", "roast", "--out", root, "--sub", S1)
    assert f"sub-{S3}" not in capsys.readouterr().out.split("Summary")[-1]


def test_participant_ids_of_phenotype_tables():
    rows = roaster.participant_ids(
        [
            ["x", "participant_id"],
            ["1", "  "],
            ["2", " 01 "],
            ["3", "n/a"],
            ["4", "sub-02"],
            ["5"],
        ]
    )
    assert [r[1:] for r in rows[1:]] == [
        ["n/a"],
        ["sub-01"],
        ["n/a"],
        ["sub-02"],
        [],
    ]


@pytest.mark.parametrize(
    "name,ok",
    [
        ("sub-01_ses-01_run-1_T1w.nii.gz", True),
        ("sub-01_task-rest_bold.json", True),
        ("sub-01_acq-1_dwi.bval", True),
        ("sub-01_sessions.tsv", True),
        ("sub-01_acq-a.5mm_T1w.nii.gz", False),  # (a value with a dot)
        ("sub-01_acq-a_T1w_defaced.nii.gz", False),  # (a part without `-`)
        ("sub-01_acq-_T1w.nii.gz", False),
        ("sub-01_a b-1_T1w.nii.gz", False),
        (" .nii.gz", False),
    ],
)
def test_bids_labels_of_file_names(name, ok):
    assert roaster.bids_labels(f"sub-01/anat/{name}") is ok


def test_tables_archive_missing(tmp_path, monkeypatch, capsys):
    """The archive of the tables missing (not skipped by harvest): the
    note says so, and to harvest it"""
    archive_tables_collection(monkeypatch)
    root = tmp_path / "PRIME-DE" / "ecnu"
    init_layout(root, "flat")
    make_source(root)
    bx("prime-ecnu", "roast", "--out", root, fails=True)
    out = capsys.readouterr().out
    assert "tables.tar.gz not found in sourcedata/" in out
    assert "`--keys raw meta`" in out
    assert "roast its images once" not in out


# ----------------------------------------------------------------------
#   Every collection: the page tables as fetched
# ----------------------------------------------------------------------

#: The tables of the INDI pages, verbatim (each under the licence of its
#: collection, `packages/brainspresso-data-nc/pages/`; not installed)
PAGES = (
    Path(__file__).parents[1] / "packages" / "brainspresso-data-nc" / "pages"
)


def page_ids(path: Path, table: Phenotype, width: int) -> list[tuple]:
    """(subject, session) of each row of a page table, read plainly"""
    with open(path, newline="", encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    return [
        (
            phenotype.participant_label(r[table.id], width),
            phenotype.session_label(r[table.session], 3)
            if table.level == "sessions"
            else None,
        )
        for r in rows
        if r[table.id].strip()
    ]


TABLES = [
    (site, table)
    for site, c in sorted(COLLECTIONS.items())
    for table in c.phenotypes
    if not table.curated
]


@pytest.mark.parametrize("site,table", TABLES, ids=[t.file for _, t in TABLES])
def test_page_tables_as_fetched(site, table):
    """The map of each page table reads the file it was written for (its
    digest): one row per subject (session) it lists, with the species,
    sex, age and weight in their forms"""
    c = COLLECTIONS[site]
    path = PAGES / table.file
    assert hashlib.sha256(path.read_bytes()).hexdigest() == table.sha256
    rows = phenotype.read_page(path, c, table)
    assert [
        (r["participant_id"][4:], r.get("session_id", "")[4:] or None)
        for r in rows
    ] == page_ids(path, table, c.width)
    species = set(phenotype.SPECIES.values())
    for row in rows:
        if table.level == "participants":
            assert row["species"] in species
        assert row.get("sex", "n/a") in ("M", "F", "n/a")
        for column in ("age", "weight"):
            value = row.get(column, "n/a")
            assert value == "n/a" or 0 < float(value) < 40, row
    header = (
        phenotype.header(c)
        if table.level == "participants"
        else phenotype.session_header(c)
    )
    assert set(rows[0]) - {"participant_id", "session_id"} <= set(header)


def test_aliases_and_archives_are_unique():
    """Sites, aliases, archives and page tables name one collection each"""
    names = [n for c in COLLECTIONS.values() for n in (c.site, *c.aliases)]
    assert len(names) == len(set(names))
    archives = [a for c in COLLECTIONS.values() for a in c.archives]
    assert len(archives) == len(set(archives))
    files = [p.file for c in COLLECTIONS.values() for p in c.phenotypes]
    assert len(files) == len(set(files))
    for c in COLLECTIONS.values():
        # (or none: the BIDS tree at the root of the archives; MADI@700:
        # a folder of its own name; any folder: an encrypted archive,
        # never seen; the AFNI folder of georgetown)
        assert c.wrapper in (
            None,
            f"site-{c.archives[0].removesuffix('.tar.gz')}",
            *WRAPPERS.get(c.site, ()),
            *((ANY,) if c.encrypted else ()),
            *(("Archakov2020",) if c.site == "georgetown" else ()),
        ), c.site


# ----------------------------------------------------------------------
#   Representative collections, on synthetic archives
# ----------------------------------------------------------------------


def collection_source(root: Path, site: str, members: dict) -> Path:
    """Write the harvested files of `prime-<site>`: a synthetic archive
    (its description stored last, in its wrapper folder; none without
    one: rochester) and the page tables as fetched"""
    c = COLLECTIONS[site]
    src = root / "sourcedata"
    wrapper = c.wrapper
    if wrapper is None:
        make_tar(src / c.archives[0], members)
    else:
        make_tar(
            src / c.archives[0],
            {
                **{f"{wrapper}/{k}": v for k, v in members.items()},
                f"{wrapper}/dataset_description.json": js(
                    {"Name": site, "BIDSVersion": "1.0.2"}
                ),
            },
        )
    (src / "phenotype").mkdir(parents=True, exist_ok=True)
    for table in c.phenotypes:
        (src / "phenotype" / table.file).write_bytes(
            (PAGES / table.file).read_bytes()
        )
    return root


def roasted(tmp_path, site, members, layout="flat"):
    """Roast a synthetic archive of a collection (no error)"""
    root = tmp_path / "PRIME-DE" / site
    init_layout(root, layout)
    collection_source(root, site, members)
    report = roaster.python_roast(site)(root, display=False)
    assert not report.errors, report.errors
    return root


def nki_members() -> dict:
    """NKI: `run_1_ce-mion` (underscore, order), sessions"""
    a, b = "032144", "032145"
    return {
        f"sub-{a}/ses-001/anat/sub-{a}_ses-001_run_1_ce-mion_T1w.nii.gz": nii_bytes(),  # noqa: E501
        f"sub-{a}/ses-001/anat/sub-{a}_ses-001_run_1_ce-mion_T1w.json": js(
            {"EchoTime": 0.00387, "RepetitionTime": 2.5}
        ),
        f"sub-{a}/ses-005/func/sub-{a}_ses-005_task-rest_run_1_bold.nii.gz": nii_bytes(  # noqa: E501
            (2, 2, 2, 3), tr=2.0
        ),
        f"sub-{a}/ses-005/func/sub-{a}_ses-005_task-rest_run_1_bold.json": js(
            {"EchoTime": 0.0166, "RepetitionTime": 2}
        ),
        f"sub-{b}/ses-010/anat/sub-{b}_ses-010_run_1_ce-mion_T1w.nii.gz": nii_bytes(),  # noqa: E501
        f"sub-{b}/ses-010/anat/sub-{b}_ses-010_run_1_ce-mion_T1w.json": js(
            {"EchoTime": 0.00387, "RepetitionTime": 2.5}
        ),
    }


def make_nki_source(root: Path) -> Path:
    """The harvested files of `prime-nki` (BIDS-validator fixture)"""
    return collection_source(root, "nki", nki_members())


def test_roast_nki(tmp_path):
    """NKI: entities repaired and ordered, the participants table and the
    sessions tables (MION) of the page"""
    root = roasted(tmp_path, "nki", nki_members())
    assert raw_tree(root) == META | {
        "sub-032144/ses-001/anat/sub-032144_ses-001_ce-mion_run-1_T1w.nii.gz",
        "sub-032144/ses-001/anat/sub-032144_ses-001_ce-mion_run-1_T1w.json",
        "sub-032144/ses-005/func/sub-032144_ses-005_task-rest_run-1_bold"
        ".nii.gz",
        "sub-032144/ses-005/func/sub-032144_ses-005_task-rest_run-1_bold.json",
        "sub-032145/ses-010/anat/sub-032145_ses-010_ce-mion_run-1_T1w.nii.gz",
        "sub-032145/ses-010/anat/sub-032145_ses-010_ce-mion_run-1_T1w.json",
        "sub-032144/sub-032144_sessions.tsv",
        "sub-032144/sub-032144_sessions.json",
        "sub-032145/sub-032145_sessions.tsv",
        "sub-032145/sub-032145_sessions.json",
    }
    assert read_tsv(root / "participants.tsv") == [
        ["participant_id", "species", "sex", "age", "weight"],
        ["sub-032144", "Macaca mulatta", "M", "6", "6.4"],
        ["sub-032145", "Macaca mulatta", "F", "7", "2.5"],
    ]
    # the sessions on disk only (the page table lists 9 and 27)
    assert read_tsv(root / "sub-032144" / "sub-032144_sessions.tsv") == [
        ["session_id", "mion"],
        ["ses-001", "Yes"],
        ["ses-005", "No"],
    ]
    assert read_tsv(root / "sub-032145" / "sub-032145_sessions.tsv") == [
        ["session_id", "mion"],
        ["ses-010", "Yes"],
    ]
    bold = json.loads(
        (
            root
            / "sub-032144"
            / "ses-005"
            / "func"
            / "sub-032144_ses-005_task-rest_run-1_bold.json"
        ).read_text(encoding="utf-8")
    )
    assert bold["TaskName"] == "rest"
    desc = json.loads(
        (root / "dataset_description.json").read_text(encoding="utf-8")
    )
    assert desc == COLLECTIONS["nki"].description()


def test_roast_mountsinai_s(tmp_path):
    """Mount Sinai (Siemens): two `acq` entities become one, the sidecar
    spelt `acq_mp2rage` pairs with its image"""
    s = "032155"
    root = roasted(
        tmp_path,
        "mountsinai-s",
        {
            f"sub-{s}/ses-001/anat/sub-{s}_ses-001_acq-mp2rage_acq-inv1_run-1"
            "_T1w.nii.gz": nii_bytes(),
            f"sub-{s}/ses-001/anat/sub-{s}_ses-001_acq_mp2rage_acq-inv1_run-1"
            "_T1w.json": js({"TE": 0.003, "TI": "0.650/1.82"}),
            f"sub-{s}/ses-001/anat/sub-{s}_ses-001_acq-mp2rage_acq-inv2_run-1"
            "_T1w.nii.gz": nii_bytes(),
        },
    )
    anat = f"sub-{s}/ses-001/anat/sub-{s}_ses-001_"
    assert raw_tree(root) == META | {
        f"{anat}acq-mp2rageinv1_run-1_T1w.nii.gz",
        f"{anat}acq-mp2rageinv1_run-1_T1w.json",
        f"{anat}acq-mp2rageinv2_run-1_T1w.nii.gz",
    }
    assert json.loads(
        (root / f"{anat}acq-mp2rageinv1_run-1_T1w.json").read_text(
            encoding="utf-8"
        )
    ) == {"EchoTime": 0.003, "TI": "0.650/1.82"}
    assert read_tsv(root / "participants.tsv")[:2] == [
        ["participant_id", "species", "sex", "age", "weight", "housing"],
        [f"sub-{s}", "Macaca mulatta", "M", "5.5", "7.7", "grouped"],
    ]


def test_roast_ion(tmp_path):
    """ION: the pseudo-entity `qcq-<scanner>` dropped; the species and
    scanner of each subject from the page table"""
    a, b = "032198", "032200"
    root = roasted(
        tmp_path,
        "ion",
        {
            f"sub-{a}/ses-001/anat/sub-{a}_ses-001_qcq-SiemensTimTrioAC88_run-1"
            "_T1w.nii.gz": nii_bytes(),
            f"sub-{a}/ses-001/anat/sub-{a}_ses-001_qcq-SiemensTimTrioAC88_run-1"
            "_T1w.json": js({"TE": 0.00312, "Slice": 44}),
            f"sub-{b}/ses-001/func/sub-{b}_ses-001_task-resting_qcq-"
            "SiemensTimTrioAC88_run-1_bold.nii.gz": nii_bytes(
                (2, 2, 2, 3), tr=2.0
            ),
        },
    )
    assert raw_tree(root) == META | {
        f"sub-{a}/ses-001/anat/sub-{a}_ses-001_run-1_T1w.nii.gz",
        f"sub-{a}/ses-001/anat/sub-{a}_ses-001_run-1_T1w.json",
        f"sub-{b}/ses-001/func/sub-{b}_ses-001_task-resting_run-1_bold.nii.gz",
        f"sub-{b}/ses-001/func/sub-{b}_ses-001_task-resting_run-1_bold.json",
    }
    assert json.loads(
        (
            root / f"sub-{a}/ses-001/anat/sub-{a}_ses-001_run-1_T1w.json"
        ).read_text(encoding="utf-8")
    ) == {"EchoTime": 0.00312, "Slice": 44}
    bold = json.loads(
        (
            root / f"sub-{b}/ses-001/func/sub-{b}_ses-001_task-"
            "resting_run-1_bold.json"
        ).read_text(encoding="utf-8")
    )
    assert bold == {"TaskName": "resting", "RepetitionTime": 2.0}
    assert read_tsv(root / "participants.tsv") == [
        ["participant_id", "species", "sex", "age", "weight", "scanner"],
        [f"sub-{a}", "Macaca mulatta", "M", "5.81", "9.8", "Trio"],
        [f"sub-{b}", "Macaca fascicularis", "F", "5.38", "5", "AC88"],
    ]
    assert (
        "Trio"
        in json.loads(
            (root / "participants.json").read_text(encoding="utf-8")
        )["scanner"]["Description"]
    )


@pytest.mark.requires_prime_data
def test_roast_caltech(tmp_path):
    """Caltech (no page table): bold without sidecars (TaskName from the
    entity, RepetitionTime from the header); the subject of the bundled
    table and one that it does not list, both with the species and the
    sex that the page gives for every subject (cited in the dictionary)"""
    a, b = "032183", "032184"
    root = roasted(
        tmp_path,
        "caltech",
        {
            f"sub-{s}/ses-001/func/sub-{s}_ses-001_task-movie_run-{r}_bold"
            ".nii.gz": nii_bytes((2, 2, 2, 3), tr=2.0)
            for s, r in ((a, 1), (a, 2), (b, 1))
        },
    )
    assert raw_tree(root) == META | {
        f"sub-{s}/ses-001/func/sub-{s}_ses-001_task-movie_run-{r}_bold{e}"
        for s, r in ((a, 1), (a, 2), (b, 1))
        for e in (".nii.gz", ".json")
    }
    bold = json.loads(
        (
            root / f"sub-{b}/ses-001/func/sub-{b}_ses-001_task-"
            "movie_run-1_bold.json"
        ).read_text(encoding="utf-8")
    )
    assert bold == {"TaskName": "movie", "RepetitionTime": 2.0}
    assert read_tsv(root / "participants.tsv") == [
        ["participant_id", "species", "sex", "age", "weight"],
        [f"sub-{a}", "Macaca mulatta", "M", "n/a", "n/a"],
        [f"sub-{b}", "Macaca mulatta", "M", "n/a", "n/a"],
    ]
    sex = json.loads((root / "participants.json").read_text(encoding="utf-8"))[
        "sex"
    ]
    assert "both male" in sex["Description"]
    assert "caltech.html" in sex["Description"]


@pytest.mark.requires_prime_data
def test_roast_neurospin(tmp_path):
    """NeuroSpin (no page table, no value for every subject): misspelt
    sidecar keys take their BIDS names; species only in the table"""
    s = "032219"
    name = f"sub-{s}/ses-001/func/sub-{s}_ses-001_task-resting_run-1_bold"
    root = roasted(
        tmp_path,
        "neurospin",
        {
            f"{name}.json": js(
                {
                    "RepetitionTime": 1.0,
                    "EchoTime": 0.02,
                    "MagneticFieldStrenth": 3.0,
                    "TaskName": "Resting",
                    "ManufacturesModelName": "Tim Trio",
                    "Manufacturer": "Siemens",
                }
            ),
            f"{name}.nii.gz": nii_bytes((2, 2, 2, 3), tr=1.0),
        },
    )
    assert json.loads((root / f"{name}.json").read_text(encoding="utf-8")) == {
        "RepetitionTime": 1.0,
        "EchoTime": 0.02,
        "MagneticFieldStrength": 3.0,
        "TaskName": "Resting",
        "ManufacturersModelName": "Tim Trio",
        "Manufacturer": "Siemens",
    }
    assert read_tsv(root / "participants.tsv") == [
        ["participant_id", "species", "sex", "age", "weight"],
        [f"sub-{s}", "Macaca mulatta", "n/a", "n/a", "n/a"],
    ]


def test_mixed_species_collection(capsys):
    """A collection of several species: all of them in its README, help
    and info; `n/a` for a subject that no table gives one"""
    c = COLLECTIONS["rockefeller"]
    assert c.mixed and c.default_species == "n/a"
    assert c.species_names == ("Macaca mulatta", "Macaca fascicularis")
    assert "* Species: Macaca mulatta, Macaca fascicularis" in c.readme()
    assert not ECNU.mixed and ECNU.default_species == "Macaca mulatta"
    assert phenotype.complete([], ["032116"], c) == [
        {"participant_id": "sub-032116", "species": "n/a"}
    ]
    ds = dataset("prime-rockefeller")
    assert "Macaca mulatta, Macaca fascicularis" in ds.help
    ds.info()
    assert (
        "species: Macaca mulatta, Macaca fascicularis"
        in capsys.readouterr().out
    )


@pytest.mark.requires_prime_data
def test_roast_rockefeller(tmp_path, capsys):
    """Rockefeller (two species, no per-subject source): every subject
    has species `n/a` (one note), the page's sex; `TE`/`TI` renamed"""
    a, b = "032116", "032117"
    name = f"sub-{a}/ses-001/anat/sub-{a}_ses-001_run-1_T1w"
    root = tmp_path / "PRIME-DE" / "rockefeller"
    init_layout(root, "flat")
    collection_source(
        root,
        "rockefeller",
        {
            f"{name}.nii.gz": nii_bytes(),
            f"{name}.json": js(
                {
                    "RepetitionTime": 2.53,
                    "TI": 1.1,
                    "TE": 0.00307,
                    "Slice": 240.0,
                }
            ),
            f"sub-{b}/ses-001/func/sub-{b}_ses-001_task-resting_run-1_bold"
            ".nii.gz": nii_bytes((2, 2, 2, 3), tr=2.0),
        },
    )
    bx("prime-rockefeller", "roast", "--out", root)
    out = capsys.readouterr().out
    assert (
        "species unknown for 2 subjects of a mixed-species collection "
        "(Macaca mulatta, Macaca fascicularis)" in out
    )
    assert read_tsv(root / "participants.tsv") == [
        ["participant_id", "species", "sex", "age", "weight"],
        [f"sub-{a}", "n/a", "M", "n/a", "n/a"],
        [f"sub-{b}", "n/a", "M", "n/a", "n/a"],
    ]
    assert json.loads((root / f"{name}.json").read_text(encoding="utf-8")) == {
        "RepetitionTime": 2.53,
        "InversionTime": 1.1,
        "EchoTime": 0.00307,
        "Slice": 240.0,
    }


def test_docs_pages_without_page_table():
    """A collection whose page has no table says where its participants
    table comes from (and which columns the page gives for every
    subject)"""
    ohsu = docs_script.page("ohsu")
    assert "The INDI page has no table" in ohsu
    assert "every subject (`sex`, `age`)" in ohsu
    neurospin = docs_script.page("neurospin")
    assert "The INDI page has no table" in neurospin
    assert "what the page says of every subject" not in neurospin
    assert "table of the INDI page (" not in neurospin
    assert (
        "the species `n/a` (the collection holds *Macaca mulatta* and "
        "*Macaca fascicularis*" in docs_script.page("iscmj")
    )
    assert "with the species of the page" in neurospin


def test_docs_pages(capsys):
    """Every collection has a documentation page, in the navigation; the
    generated ones are up to date (`scripts/make_prime_docs.py`)"""
    repo = Path(__file__).parents[1]
    nav = (repo / "zensical.toml").read_text(encoding="utf-8")
    for site in COLLECTIONS:
        assert (docs_script.DOCS / f"{site}.md").is_file(), site
        assert f'"origins/indi/prime/{site}.md"' in nav, site
    assert set(docs_script.PAGES) | docs_script.FULL == set(COLLECTIONS)
    assert docs_script.main(["--check"]) == 0, capsys.readouterr().out


def test_roast_nki_subset(tmp_path):
    """`--sub`: no folder (nor pristine sessions table) for a subject of
    the page tables that is not on disk; the pristine participants table
    keeps the subjects of the archive"""
    root = tmp_path / "PRIME-DE" / "nki"
    init_layout(root, "flat")
    collection_source(root, "nki", nki_members())
    report = roaster.python_roast("nki")(root, sub=[32144], display=False)
    assert not report.errors, report.errors
    assert not list(root.rglob("sub-032145*")), list(root.rglob("sub-0321*"))
    assert [r[0] for r in read_tsv(root / "participants.tsv")] == [
        "participant_id",
        "sub-032144",
    ]
    original = layout_of(root).original(root / "participants.tsv")
    assert [r[0] for r in read_tsv(original)[1:]] == [
        "sub-032144",
        "sub-032145",
    ]


def test_roast_princeton_rows_not_in_the_archive(tmp_path, capsys):
    """Princeton: the page table lists 032114 and 032115, the archive
    holds 032144: their rows are not written (one note naming them), the
    subject on disk gets a row (species, and the page's sex)"""
    root = tmp_path / "PRIME-DE" / "princeton"
    init_layout(root, "flat")
    collection_source(
        root,
        "princeton",
        {
            "sub-032144/ses-001/anat/sub-032144_ses-001_run-1_T1w.nii.gz": nii_bytes()  # noqa: E501
        },
    )
    bx("prime-princeton", "roast", "--out", root)
    out = capsys.readouterr().out
    assert (
        "phenotype rows for subjects not in the archive, not written: "
        "sub-032114, sub-032115" in out
    )
    expected = [
        ["participant_id", "species", "sex", "age", "weight", "date_of_birth"],
        ["sub-032144", "Macaca mulatta", "M", "n/a", "n/a", "n/a"],
    ]
    assert read_tsv(root / "participants.tsv") == expected
    assert (
        read_tsv(layout_of(root).original(root / "participants.tsv"))
        == expected
    )


@pytest.mark.requires_prime_data
@pytest.mark.parametrize("site", sorted(script.mapped()))
def test_bundled_tables_up_to_date(site, capsys):
    """The bundled tables are those that `make_prime_phenotypes.py` writes
    from the page tables as fetched (participants, and sessions)"""
    args = [site, str(PAGES / script.mapped()[site].file), "--check"]
    sessions = script.sessions_map(site)
    if sessions is not None:
        args += ["--sessions", str(PAGES / sessions.file)]
    assert script.main(args) == 0, capsys.readouterr()


@pytest.mark.requires_prime_data
@pytest.mark.parametrize("site", sorted(script.listed()))
def test_bundled_tables_of_listings_up_to_date(site, capsys):
    """The bundled table of a collection whose page has no table is the
    one that `make_prime_phenotypes.py --listing` writes from the listing
    of its archive (`tests/data/prime/<site>.txt`)"""
    args = [site, "--listing", str(DATA / f"{site}.txt"), "--check"]
    assert script.main(args) == 0, capsys.readouterr()


@pytest.mark.requires_prime_data
def test_sessions_fallback(tmp_path):
    """NKI without its table of sessions: the bundled one, with a note"""
    source = tmp_path / "sourcedata"
    (source / "phenotype").mkdir(parents=True)
    nki = COLLECTIONS["nki"]
    (source / "phenotype" / "nki.csv").write_bytes(
        (PAGES / "nki.csv").read_bytes()
    )
    tables = phenotype.page_tables(nki, source)
    assert len(tables.sessions) == 36
    assert ("sub-032145", "ses-027", "Yes") in {
        (r["participant_id"], r["session_id"], r["mion"])
        for r in tables.sessions
    }
    assert any("nki_mion.csv not found" in n for n in tables.notes)
    assert any("sessions table of" in n for n in tables.notes)


def test_roast_ion_qcq_collision(tmp_path):
    """ION: two images of one session that differ only by `qcq-` are one
    output: the second is a `Fail` that names both members (no name is
    guessed)"""
    a = "032198"
    anat = f"sub-{a}/ses-001/anat/sub-{a}_ses-001"
    root = tmp_path / "PRIME-DE" / "ion"
    init_layout(root, "flat")
    collection_source(
        root,
        "ion",
        {
            f"{anat}_qcq-SiemensTimTrioAC88_run-1_T1w.nii.gz": nii_bytes(),
            f"{anat}_qcq-SiemensTimTrio_run-1_T1w.nii.gz": nii_bytes(value=2),
        },
    )
    report = roaster.python_roast("ion")(root, display=False)
    [error] = [str(e) for e in report.errors]
    assert "qcq-SiemensTimTrioAC88_run-1_T1w.nii.gz" in error
    assert "qcq-SiemensTimTrio_run-1_T1w.nii.gz" in error
    assert (root / f"{anat}_run-1_T1w.nii.gz").is_file()
    assert "naming both members" in (docs_script.DOCS / "ion.md").read_text(
        encoding="utf-8"
    )
    # a shard that failed after reading its archive still checks `--sub`
    # (only an unreadable archive does not: `unreadable_archives`)
    assert not roaster.unreadable_archives(layout_of(root))
    with pytest.raises(UsageError, match="No selected subject"):
        roaster.python_roast("ion")(
            root, keys=["meta"], sub=["099999"], display=False
        )


@pytest.mark.requires_prime_data
@pytest.mark.parametrize(
    "site",
    sorted(s for s in docs_script.PAGES if COLLECTIONS[s].page_tables()),
)
def test_samples_of_the_tables(site):
    """The sample of a collection with a page table is that of its table
    (as roasted); facts that only the page's prose gives are said so"""
    c = COLLECTIONS[site]
    rows = phenotype.apply_defaults(
        phenotype.read_bundled(c.fallback, phenotype.header(c)), c
    )
    summary = phenotype.sample_summary(rows)
    assert c.sample == summary or c.sample.startswith(
        f"{summary}; from the INDI page: "
    ), c.sample


def test_sample_summary():
    rows = [
        {"species": "Macaca mulatta", "sex": "M", "age": "4", "weight": "n/a"},
        {
            "species": "Macaca fascicularis",
            "sex": "F",
            "age": "5.5",
            "weight": "n/a",
        },
        {"species": "Macaca mulatta", "sex": "n/a", "age": "n/a"},
    ]
    assert (
        phenotype.sample_summary(rows)
        == "3 monkeys (2 rhesus, 1 cynomolgus), 4-5.5 years, 1 male, 1 female"
    )
    assert phenotype.sample_summary(rows[:1]) == "1 monkey, 4 years, 1 male"


def test_docs_pages_columns_and_sidecars():
    """Sessions columns are named as such (nki `mion`), and the sidecar
    sentence only where the sampled listing has sidecars (oxford-pm has
    none)"""
    nki = docs_script.page("nki")
    assert "participants.tsv`: species, sex, age, weight;" in nki
    assert "the sessions tables have the column `mion`" in nki
    assert "with the columns `mion`" not in nki
    oxford = docs_script.page("oxford-pm")
    assert "Images come with their JSON sidecars" not in oxford
    assert "Images come with their JSON sidecars" in docs_script.page("amu")


# ----------------------------------------------------------------------
#   Batch C: BIDS at the root of the archives
# ----------------------------------------------------------------------

#: Subjects of rochester (7 digits)
R1, R2, R3 = "1234570", "1234571", "1234572"


def rochester_members() -> dict:
    """Rochester, at the root of its archive and in its order: bold
    without a task (both sidecars before both images), `{}` sidecars,
    field maps `epi`"""
    a = f"sub-{R1}/ses-001"
    out = {
        f"{a}/fmap/sub-{R1}_ses-001_acq-fMRI_dir-FH_epi.json": b"{}",
        f"{a}/fmap/sub-{R1}_ses-001_acq-fMRI_dir-HF_epi.json": b"{}",
        f"{a}/fmap/sub-{R1}_ses-001_acq-fMRI_dir-FH_epi.nii.gz": nii_bytes(),
        f"{a}/fmap/sub-{R1}_ses-001_acq-fMRI_dir-HF_epi.nii.gz": nii_bytes(),
        f"{a}/func/sub-{R1}_ses-001_dir-FH_bold.json": b"{}",
        f"{a}/func/sub-{R1}_ses-001_dir-HF_bold.json": b"{}",
        f"{a}/func/sub-{R1}_ses-001_dir-HF_bold.nii.gz": nii_bytes(
            (2, 2, 2, 3), tr=2.73
        ),
        f"{a}/func/sub-{R1}_ses-001_dir-FH_bold.nii.gz": nii_bytes(
            (2, 2, 2, 3), tr=2.73
        ),
    }
    for sub in (R1, R2, R3):
        anat = f"sub-{sub}/ses-001/anat/sub-{sub}_ses-001_T1w"
        out[f"{anat}.json"] = b"{}"
        out[f"{anat}.nii.gz"] = nii_bytes()
    return out


def test_roast_rochester(tmp_path):
    """Rochester (no wrapper, no description): bold without a task takes
    `task-rest` (before `dir`), its `{}` sidecars get TaskName and the
    header's TR; the page table's "Macaque fascicularis" is read as a
    binomial name, its isoflurane column kept"""
    root = roasted(tmp_path, "rochester", rochester_members())
    a = f"sub-{R1}/ses-001"
    assert raw_tree(root) == META | {
        f"sub-{s}/ses-001/anat/sub-{s}_ses-001_T1w{e}"
        for s in (R1, R2, R3)
        for e in (".nii.gz", ".json")
    } | {
        f"{a}/{d}/sub-{R1}_ses-001_{n}{e}"
        for d, n in (
            ("func", "task-rest_dir-FH_bold"),
            ("func", "task-rest_dir-HF_bold"),
            ("fmap", "acq-fMRI_dir-FH_epi"),
            ("fmap", "acq-fMRI_dir-HF_epi"),
        )
        for e in (".nii.gz", ".json")
    }
    for d in ("FH", "HF"):
        bold = json.loads(
            (
                root / f"{a}/func/sub-{R1}_ses-001_task-rest_dir-{d}_bold.json"
            ).read_text(encoding="utf-8")
        )
        assert bold == {"TaskName": "rest", "RepetitionTime": 2.73}
    assert (
        json.loads(
            (
                root / f"{a}/fmap/sub-{R1}_ses-001_acq-fMRI_dir-FH_epi.json"
            ).read_text(encoding="utf-8")
        )
        == {}
    )
    assert read_tsv(root / "participants.tsv") == [
        ["participant_id", "species", "sex", "age", "weight", "isoflurane"],
        [f"sub-{R1}", "Macaca fascicularis", "F", "3", "3.1", "1.5"],
        [f"sub-{R2}", "Macaca fascicularis", "M", "3", "4.2", "1.5"],
        [f"sub-{R3}", "Macaca fascicularis", "M", "3", "3.8", "1.5"],
    ]
    c = COLLECTIONS["rochester"]
    assert c.wrapper is None and not c.mixed and c.width == 7
    assert (
        c.remap(
            (
                f"sub-{R1}",
                "ses-001",
                "func",
                f"sub-{R1}_ses-001_dir-FH_bold.nii.gz",
            )
        )
        == f"{a}/func/sub-{R1}_ses-001_task-rest_dir-FH_bold.nii.gz"
    )


UWM = COLLECTIONS["uwmadison"]
#: Names of the three synthetic parts (those of the first three parts)
UWM_PARTS = UWM.archives[:3]
#: The archive's participants table (every cell quoted, as in part 1)
UWM_TSV = (
    b'"participant_id"\t"age"\t"sex"\n"sub-1001"\t1.756164384\t"M"\n'
    b'"sub-1002"\t1.783561644\t"F"\n"sub-2102"\t2.5\t"F"\n'
)


def uwm_parts() -> list[dict]:
    """Members of three synthetic parts of UW-Madison (BIDS at their
    root, no sessions): part 1 starts with the archive's description and
    tables; each part holds other subjects"""

    def t1w(sub):
        return {
            f"sub-{sub}/anat/sub-{sub}_T1w.nii.gz": nii_bytes(),
            f"sub-{sub}/anat/sub-{sub}_T1w.json": js(
                {"EchoTime": 0.005412, "InversionTime": 0.6}
            ),
        }

    return [
        {
            "dataset_description.json": js(
                {"Name": "UW-Madison Rhesus MRI", "BIDSVersion": "1.6.0"}
            ),
            "participants.json": js(
                {
                    "age": {
                        "Description": "age at the time of MRI",
                        "Units": "years",
                    }
                }
            ),
            "participants.tsv": UWM_TSV,
            **t1w("1001"),
        },
        {
            **t1w("1002"),
            "sub-1002/dwi/sub-1002_dwi.nii.gz": nii_bytes((2, 2, 2, 2)),
            "sub-1002/dwi/sub-1002_dwi.bval": b"0 1000\n",
            "sub-1002/dwi/sub-1002_dwi.bvec": b"0 1\n0 0\n0 0\n",
            "sub-1002/func/sub-1002_task-rest_bold.nii.gz": nii_bytes(
                (2, 2, 2, 3), tr=2.0
            ),
        },
        {
            **t1w("2102"),
            "sub-2102/fmap/sub-2102_fieldmap.nii.gz": nii_bytes(),
            "sub-2102/fmap/sub-2102_fieldmap.json": js({"Units": "Hz"}),
        },
    ]


@pytest.fixture
def uwmadison(tmp_path, host, monkeypatch):
    """UW-Madison in three parts on the fake bucket (and its page table);
    returns the bytes of each part"""
    monkeypatch.setitem(
        COLLECTIONS, "uwmadison", dataclasses.replace(UWM, archives=UWM_PARTS)
    )
    data = []
    for key, members in zip(UWM_PARTS, uwm_parts()):
        path = make_tar(tmp_path / "parts" / Path(key).name, members)
        data.append(path.read_bytes())
        host.put(key, data[-1])
    host.files["uwmadison.csv"] = (PAGES / "uwmadison.csv").read_bytes()
    return data


def uwm_indexes(tmp_path, monkeypatch, data):
    """Bundled indexes of the three parts (`index/prime-uwmadison/`)"""
    folder = tmp_path / "index"
    for key, part in zip(UWM_PARTS, data):
        index_of(Path(key).name, part).dump(folder)
    monkeypatch.setattr(PrimeDataset, "index_folder", lambda self: folder)


def test_uwmadison_declaration():
    """30 parts under `UWMadison/`, BIDS at their root; `--sub` taken by
    harvest even without indexes; the top-level tables of part 1 are
    needed by `meta` (index skipping), the other top-level files not"""
    assert UWM.archives == tuple(
        f"UWMadison/site-uwmadison_part{n}.tar.gz" for n in range(1, 31)
    )
    assert UWM.wrapper is None and UWM.participants == "archive"
    ds = dataset("prime-uwmadison")
    assert ds.harvest_takes_subjects()
    assert "subjects" in ds.groups("harvest")
    part1 = Path(UWM.archives[0]).name
    assert (
        ds.index_subject(("sub-1001", "anat", "sub-1001_T1w.nii.gz"), part1)
        == "1001"
    )
    assert ds.index_subject(("participants.tsv",), part1) is None
    for name in ("participants.tsv", "participants.json"):
        assert ds.index_needs((name,), part1, lambda k: k == "meta")
        assert not ds.index_needs((name,), part1, lambda k: k == "raw")
    assert not ds.index_needs(
        ("dataset_description.json",), part1, lambda k: True
    )
    # (harvest gives the s3 source the keys of its group, `raw`: the
    # tables are needed if the whole harvest wants `meta`)
    group = Wants().restrict(["raw"])
    assert not group("meta") and group.unrestricted()("meta")
    assert ds.index_needs(("participants.tsv",), part1, group)
    assert not ds.index_needs(
        ("participants.tsv",), part1, Wants(["raw"]).restrict(["raw"])
    )
    # (the page table: the same rows as the archive's table)
    rows = phenotype.read_page(PAGES / "uwmadison.csv", UWM, UWM.phenotypes[0])
    assert len(rows) == 592 and rows[0] == {
        "participant_id": "sub-1001",
        "species": "Macaca mulatta",
        "age": "1.756164384",
        "sex": "M",
    }
    assert "from the archive's own table" in UWM.readme()


def test_info_of_uwmadison(capsys):
    """`info` of a collection in parts: their number, the first and the
    last; the archive's own table, then the page table"""
    bx("prime-uwmadison", "info")
    out = capsys.readouterr().out
    assert (
        "archives: 30 parts, UWMadison/site-uwmadison_part1.tar.gz to "
        "UWMadison/site-uwmadison_part30.tar.gz" in out
    )
    assert (
        "participants: the archive's own table (else "
        "https://fcon_1000.projects.nitrc.org/indi/PRIME/files/"
        "uwmadison.csv)" in out
    )


def test_uwmadison_parts_skipped_by_indexes(
    tmp_path, host, uwmadison, monkeypatch
):
    """`harvest --sub` with indexes: one listing of `UWMadison/`; the
    parts that hold no selected subject are not downloaded, except part
    1 for its tables (`meta`); the roast reads the archive's own table
    (quoted cells repaired, species added), which wins over the page
    table, and does not report the skipped part missing"""
    uwm_indexes(tmp_path, monkeypatch, uwmadison)
    bx("prime-uwmadison", "harvest", tmp_path, "--sub", "2102")
    assert host.listings == ["data/Projects/INDI/PRIME/UWMadison/"]
    root = tmp_path / "PRIME-DE" / "uwmadison"
    src = root / "sourcedata"
    assert [(src / k).is_file() for k in UWM_PARTS] == [True, False, True]
    assert not any(UWM_PARTS[1] in k for k, _ in host.gets)
    assert (src / "phenotype" / "uwmadison.csv").is_file()
    assert Path(UWM_PARTS[1]).name in json.loads(
        (root / ".brainspresso" / "skipped_archives.json").read_text(
            encoding="utf-8"
        )
    )
    bx("prime-uwmadison", "roast", tmp_path, "--sub", "2102")
    assert raw_tree(root) == META | {
        "sub-2102/anat/sub-2102_T1w.nii.gz",
        "sub-2102/anat/sub-2102_T1w.json",
        "sub-2102/fmap/sub-2102_fieldmap.nii.gz",
        "sub-2102/fmap/sub-2102_fieldmap.json",
    }
    header = ["participant_id", "species", "age", "sex"]
    assert read_tsv(raw_file(root, "participants.tsv")) == [
        header,
        ["sub-2102", "Macaca mulatta", "2.5", "F"],
    ]
    # (the pristine copy: every row of the archive's table, not the 592
    # of the page table)
    assert read_tsv(
        layout_of(root).original(raw_file(root, "participants.tsv"))
    ) == [
        header,
        ["sub-1001", "Macaca mulatta", "1.756164384", "M"],
        ["sub-1002", "Macaca mulatta", "1.783561644", "F"],
        ["sub-2102", "Macaca mulatta", "2.5", "F"],
    ]
    meta = json.loads(
        raw_file(root, "participants.json").read_text(encoding="utf-8")
    )
    assert meta["age"]["Units"] == "years" and "species" in meta
    assert (
        json.loads(
            raw_file(root, "dataset_description.json").read_text(
                encoding="utf-8"
            )
        )
        == UWM.description()
    )


@pytest.mark.requires_prime_data
def test_uwmadison_raw_harvest_skips_the_tables(
    tmp_path, host, uwmadison, monkeypatch, capsys
):
    """`harvest --keys raw --sub`: part 1 is skipped too (its tables are
    only needed by `meta`); the roast names it (its index holds the
    tables, not part 2's), says how to get it, and uses the bundled table
    meanwhile. Following the advice (`harvest --keys meta`, the same
    `--sub`) fetches part 1 alone, and the roast reads its table"""
    uwm_indexes(tmp_path, monkeypatch, uwmadison)
    # (the index of part 1 holds the tables, not those of parts 2 and 3)
    assert dataset("prime-uwmadison").table_archives() == [
        Path(UWM_PARTS[0]).name
    ]
    bx(
        "prime-uwmadison",
        "harvest",
        tmp_path,
        "--keys",
        "raw",
        "--sub",
        "2102",
    )
    root = tmp_path / "PRIME-DE" / "uwmadison"
    src = root / "sourcedata"
    assert [(src / k).is_file() for k in UWM_PARTS] == [False, False, True]
    capsys.readouterr()
    bx("prime-uwmadison", "roast", tmp_path, "--sub", "2102")
    out = capsys.readouterr().out
    assert (
        "not harvested, site-uwmadison_part1.tar.gz holds the tables "
        "of the collection" in out
    )
    assert "site-uwmadison_part2.tar.gz" not in out.split("Notes (")[1]
    advice = "harvest with `--keys meta` (or no `--keys`) and the same --sub"
    assert advice in out and "not found in sourcedata/, " not in out
    # (of many parts: the first ones)
    assert (
        roaster.some([f"p{n}" for n in range(1, 30)])
        == "p1, p2, p3 and 26 others"
    )
    assert roaster.some(["p1", "p2", "p3", "p4"]) == "p1, p2, p3, p4"
    assert read_tsv(raw_file(root, "participants.tsv")) == [
        ["participant_id", "species", "sex", "age", "weight"],
        ["sub-2102", "Macaca mulatta", "M", "1.931506849", "n/a"],
    ]
    # the advice, followed
    gets = len(host.gets)
    bx(
        "prime-uwmadison",
        "harvest",
        tmp_path,
        "--keys",
        "meta",
        "--sub",
        "2102",
    )
    assert [(src / k).is_file() for k in UWM_PARTS] == [True, False, True]
    assert [k for k, _ in host.gets[gets:] if k.endswith(".tar.gz")] == [
        f"data/Projects/INDI/PRIME/{UWM_PARTS[0]}"
    ]
    assert Path(UWM_PARTS[0]).name not in json.loads(
        (root / ".brainspresso" / "skipped_archives.json").read_text(
            encoding="utf-8"
        )
    )
    capsys.readouterr()
    bx("prime-uwmadison", "roast", tmp_path, "--sub", "2102")
    assert "no participants.tsv staged" not in capsys.readouterr().out
    assert read_tsv(raw_file(root, "participants.tsv")) == [
        ["participant_id", "species", "age", "sex"],
        ["sub-2102", "Macaca mulatta", "2.5", "F"],
    ]


def test_uwmadison_meta_alone_without_indexes(
    tmp_path, host, uwmadison, caplog, capsys
):
    """Without indexes, which part holds the tables is not known: `--keys
    meta` alone fetches the page table and no part (a warning says to
    harvest raw too); the roast's note gives the same advice, which,
    followed, gets the tables"""
    bx("prime-uwmadison", "harvest", tmp_path, "--keys", "meta")
    root = tmp_path / "PRIME-DE" / "uwmadison"
    src = root / "sourcedata"
    assert not any((src / k).exists() for k in UWM_PARTS)
    assert (src / "phenotype" / "uwmadison.csv").is_file()
    assert "harvest with `--keys raw meta` (or no `--keys`)" in caplog.text
    capsys.readouterr()
    bx("prime-uwmadison", "roast", tmp_path, "--keys", "meta", fails=True)
    out = capsys.readouterr().out
    assert (
        "harvest with `--keys raw meta` (or no `--keys`) and the same "
        "--sub" in out
    )
    bx(
        "prime-uwmadison",
        "harvest",
        tmp_path,
        "--keys",
        "raw",
        "meta",
        "--sub",
        "1001",
    )
    assert all((src / k).is_file() for k in UWM_PARTS)
    capsys.readouterr()
    bx("prime-uwmadison", "roast", tmp_path, "--sub", "1001")
    assert "no participants.tsv staged" not in capsys.readouterr().out
    assert read_tsv(raw_file(root, "participants.tsv")) == [
        ["participant_id", "species", "age", "sex"],
        ["sub-1001", "Macaca mulatta", "1.756164384", "M"],
    ]


def test_parts_folder():
    """A collection is in parts when its archives share one folder (not
    by their number): `info` and the docs then give the first and last"""
    assert UWM.parts_folder == "UWMadison"
    assert UWM.archive_summary() == (
        "30 parts, UWMadison/site-uwmadison_part1.tar.gz to "
        "UWMadison/site-uwmadison_part30.tar.gz"
    )
    assert (
        dataclasses.replace(UWM, archives=UWM.archives[:2]).parts_folder
        == "UWMadison"
    )
    two = dataclasses.replace(
        ECNU, archives=("ecnu.tar.gz", "a.tar.gz", "b.tar.gz", "c.tar.gz")
    )
    assert two.parts_folder is None
    assert two.archive_summary() == "ecnu.tar.gz, a.tar.gz, b.tar.gz, c.tar.gz"
    assert (
        ECNU.parts_folder is None
        and docs_script.archives(ECNU) == "`ecnu.tar.gz`"
    )
    mixed = dataclasses.replace(ECNU, archives=("a/x.tar.gz", "b/y.tar.gz"))
    assert mixed.parts_folder is None


def test_docs_page_of_a_listing_without_subjects(tmp_path, monkeypatch):
    """A listing that names no member of a subject: an error that names
    the listing (not a StopIteration)"""
    (tmp_path / "rochester.txt").write_text(
        "dataset_description.json\n", encoding="utf-8"
    )
    monkeypatch.setattr(docs_script, "LISTINGS", tmp_path)
    with pytest.raises(
        SystemExit, match="rochester.txt: no member of a subject"
    ):
        docs_script.page("rochester")


def test_table_archives():
    """The archives whose index holds the tables: only with
    `participants="archive"` and indexes"""
    assert dataset("prime-uwmadison").table_archives() is None
    assert dataset("prime-ecnu").table_archives() is None


def test_uwmadison_without_indexes(tmp_path, host, uwmadison):
    """No index: harvest takes `--sub` (`harvest_subjects`), and
    downloads every part; the roast keeps the selected subject"""
    assert not dataset("prime-uwmadison").archive_indexes()
    bx("prime-uwmadison", "harvest", tmp_path, "--sub", "2102")
    root = tmp_path / "PRIME-DE" / "uwmadison"
    assert all((root / "sourcedata" / k).is_file() for k in UWM_PARTS)
    bx("prime-uwmadison", "roast", tmp_path, "--sub", "2102")
    assert {p.split("/")[0] for p in raw_tree(root) - META} == {"sub-2102"}
    bx("prime-uwmadison", "roast", tmp_path)
    assert {p.split("/")[0] for p in raw_tree(root) - META} == {
        "sub-1001",
        "sub-1002",
        "sub-2102",
    }
    assert raw_tree(root) >= {
        "sub-1002/dwi/sub-1002_dwi.bval",
        "sub-1002/func/sub-1002_task-rest_bold.json",
    }
    bold = json.loads(
        raw_file(root, "sub-1002/func/sub-1002_task-rest_bold.json").read_text(
            encoding="utf-8"
        )
    )
    assert bold == {"TaskName": "rest", "RepetitionTime": 2.0}
    assert [r[0] for r in read_tsv(raw_file(root, "participants.tsv"))] == [
        "participant_id",
        "sub-1001",
        "sub-1002",
        "sub-2102",
    ]


def test_docs_pages_of_batch_c():
    """The pages of rochester (listed in full) and uwmadison (parts, the
    archive's own table)"""
    rochester = docs_script.page("rochester")
    assert "These names are those of the first members" not in rochester
    assert "`task-rest`" in rochester and "session labels 3" in rochester
    uwm = docs_script.page("uwmadison")
    assert (
        "30 parts, `UWMadison/site-uwmadison_part1.tar.gz` to "
        "`UWMadison/site-uwmadison_part30.tar.gz` (167.4 GB)" in uwm
    )
    assert "there are no session folders" in uwm
    assert "The participants table is the archive's own" in uwm
    assert "first members of parts 1, 2 and 30" in uwm
