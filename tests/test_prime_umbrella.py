"""
The PRIME-DE umbrella, `bx prime` (`datasets/indi/prime/umbrella/`), on
the generic `datasets.composite.CompositeDataset`: delegation to the
collections, site selection, run locks with a collection run alone, the
parent files of the sites layout and the merged layouts (site codes
where labels collide, merged tables, combined licence).

Synthetic archives only: `ecnu` is the fixture of `test_prime`, and
`ecnu-chen` a small archive of T1w images whose labels are chosen to
collide with those of `ecnu`, or not.
"""

import dataclasses
import datetime
import gzip
import hashlib
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest
from cli_utils import bx
from roast_utils import init_layout, make_tar, nii_bytes, raw_tree, read_tsv
from test_prime import (
    CSV,
    RAW,
    S1,
    S2,
    S3,
    Host,
    archive_bytes,
    collection_source,
    index_of,
    js,
    nki_members,
    serve,
)
from test_prime import META as ECNU_META
from test_prime import make_source as make_ecnu

from brainspresso.actions import writers
from brainspresso.actions.runlock import held_states
from brainspresso.bids.layout import Layout
from brainspresso.cli import main
from brainspresso.datasets import catalog
from brainspresso.datasets.base import Args
from brainspresso.datasets.composite import (
    CODES,
    CompositeDataset,
    CompositeError,
    licence_expression,
    relabel_path,
)
from brainspresso.datasets.indi.prime import collection as collection_module
from brainspresso.datasets.indi.prime import roaster as roaster_module
from brainspresso.datasets.indi.prime.collections import COLLECTIONS
from brainspresso.datasets.indi.prime.dataset import PrimeDataset
from brainspresso.datasets.indi.prime.umbrella.dataset import PrimeUmbrella
from brainspresso.datasets.options import SiteOptions
from brainspresso.errors import SubjectsNotFound, UsageError
from brainspresso.sources import fcp
from brainspresso.sources.base import prefix_labels
from brainspresso.sources.s3 import S3Bucket

CHEN = COLLECTIONS["ecnu-chen"]
W = "site-ecnu-chen"
#: The collections that the synthetic sources and the fake host hold
PILOTS = ("ecnu", "ecnu-chen")


@pytest.fixture
def every_collection():
    """Every declared collection (the other tests: the two pilots)"""
    return dict(COLLECTIONS)


@pytest.fixture(autouse=True)
def pilots(request, monkeypatch):
    """The umbrella of the pilots only (the synthetic sources and the
    fake bucket have no other collection), unless a test asks for
    `every_collection`"""
    if "every_collection" in request.fixturenames:
        return
    for site in list(COLLECTIONS):
        if site not in PILOTS:
            monkeypatch.delitem(COLLECTIONS, site)


#: Labels of `ecnu-chen` that `ecnu` does not have, and one it has
C1, C2 = "032279", "032280"


def chen_members(labels=(C1, C2)) -> dict:
    """
    Members of a synthetic `ecnu-chen.tar.gz`: T1w images, a field map
    whose `IntendedFor` names them, and a scans table (both relabelled
    with a site code in a merged layout)
    """
    out = {}
    for label in labels:
        ses = f"{W}/sub-{label}/ses-001"
        stem = f"{ses}/anat/sub-{label}_ses-001_run-1_T1w"
        fmap = f"{ses}/fmap/sub-{label}_ses-001_"
        out[f"{stem}.nii.gz"] = nii_bytes()
        out[f"{stem}.json"] = js({"EchoTime": 0.003, "RepetitionTime": 2})
        out[f"{fmap}magnitude1.nii.gz"] = nii_bytes()
        out[f"{fmap}magnitude1.json"] = js({"EchoTime": 0.004})
        out[f"{fmap}phasediff.nii.gz"] = nii_bytes()
        out[f"{fmap}phasediff.json"] = js(
            {
                "EchoTime1": 0.004,
                "EchoTime2": 0.006,
                "IntendedFor": [
                    f"ses-001/anat/sub-{label}_ses-001_run-1_T1w.nii.gz"
                ],
            }
        )
        out[f"{ses}/sub-{label}_ses-001_scans.tsv"] = (
            f"filename\tacq_time\nanat/sub-{label}_ses-001_run-1_T1w"
            f".nii.gz\tn/a\n"
        ).encode()
    out[f"{W}/dataset_description.json"] = js({"Name": "ecnu-chen"})
    return out


def make_chen(root, labels=(C1, C2)):
    """Write the harvested archive of `prime-ecnu-chen` in `<root>/`."""
    make_tar(
        Path(root) / "sourcedata" / "ecnu-chen.tar.gz", chen_members(labels)
    )
    return root


def chen_tree(labels=(C1, C2)) -> set:
    out = set()
    for x in labels:
        ses = f"sub-{x}/ses-001"
        out |= {
            f"{ses}/anat/sub-{x}_ses-001_run-1_T1w.{e}"
            for e in ("nii.gz", "json")
        }
        out |= {
            f"{ses}/fmap/sub-{x}_ses-001_{s}.{e}"
            for s in ("magnitude1", "phasediff")
            for e in ("nii.gz", "json")
        }
        out.add(f"{ses}/sub-{x}_ses-001_scans.tsv")
    return out


def sites_source(
    top: Path, kind: str = "flat", chen=(C1, C2), ecnu: bool = True
) -> Path:
    """`PRIME-DE/` of a sites layout: each collection harvested."""
    if ecnu:
        init_layout(top / "ecnu", kind)
        make_ecnu(top / "ecnu")
    if chen:
        init_layout(top / "ecnu-chen", kind)
        make_chen(top / "ecnu-chen", chen)
    return top


def merged_source(
    top: Path, kind: str = "flat", chen=(C1, C2), ecnu: bool = True
) -> Path:
    """`PRIME-DE/` of a merged layout: each collection in `sourcedata/`."""
    init_layout(top, kind)
    if ecnu:
        init_layout(top / "sourcedata" / "ecnu", "flat")
        make_ecnu(top / "sourcedata" / "ecnu")
    if chen:
        init_layout(top / "sourcedata" / "ecnu-chen", "flat")
        make_chen(top / "sourcedata" / "ecnu-chen", chen)
    return top


def digest(path: Path) -> str:
    """SHA-256 of a file (of its content if it is gzipped: the header of
    a stream that the tests write holds the time it was written)"""
    data = path.read_bytes()
    if data[:2] == b"\x1f\x8b":
        data = gzip.decompress(data)
    return hashlib.sha256(data).hexdigest()


def digests(root: Path) -> dict:
    """Files of a dataset (no state folder) -> SHA-256."""
    return {
        p.relative_to(root).as_posix(): digest(p)
        for p in sorted(root.rglob("*"))
        if p.is_file() and ".brainspresso" not in p.relative_to(root).parts
    }


def participants(path: Path) -> list[dict]:
    header, *rows = read_tsv(path)
    return [dict(zip(header, r)) for r in rows]


# ----------------------------------------------------------------------
#   Declaration
# ----------------------------------------------------------------------


def test_declaration():
    ds = catalog.load("prime")
    assert isinstance(ds, PrimeUmbrella) and isinstance(ds, CompositeDataset)
    assert ds.folder == "PRIME-DE" and ds.help_group == "Origins"
    assert "prime" not in catalog.GROUPS
    assert ds.site_names == tuple(COLLECTIONS)
    assert ds.default_layout == "sites"
    assert ds.layouts == (
        "study",
        "flat",
        "sites",
        "sites:study",
        "sites:flat",
    )
    assert ds.select_sites(["ECNU", "ecnu2", "prime-ecnu-chen", "ecnu"]) == (
        "ecnu",
        "ecnu-chen",
    )
    with pytest.raises(UsageError, match="Unknown sites"):
        ds.select_sites(["nowhere"])
    # keys: those of every collection
    assert ds.keys_for("harvest").all_choices() == ("raw", "meta")
    assert ds.keys_for("roast").all_choices() == (
        "meta",
        "T1w",
        "T2w",
        "bold",
        "dwi",
    )
    assert ds.keys_for("roast").tree.leaves == {
        "meta",
        "T1w",
        "T2w",
        "bold",
        "dwi",
    }
    # the groups of the collections, and `--site`
    assert ds.groups("roast") == (
        "keys",
        "subjects",
        "sessions",
        "sites",
        "roast_filters",
        "roast",
        "layout",
        "log",
    )
    assert "subjects" not in ds.groups("harvest")
    assert "sessions" not in ds.groups("harvest")
    assert ds.groups("info") == ("sites", "log")
    assert "ecnu, ecnu-chen" in SiteOptions.helps(ds, "roast")["site"]


def test_licence_expression_and_relabel():
    assert (
        licence_expression(
            ["CC-BY-NC-SA-4.0", "CC-BY-4.0", "CC-BY-NC-SA-4.0", ""]
        )
        == "CC-BY-NC-SA-4.0 AND CC-BY-4.0"
    )
    assert (
        licence_expression(["MIT OR Apache-2.0", "CC0-1.0"])
        == "(MIT OR Apache-2.0) AND CC0-1.0"
    )
    assert licence_expression(["MIT OR Apache-2.0"]) == "MIT OR Apache-2.0"
    assert licence_expression([]) == ""
    labels = prefix_labels("ecnu")
    assert (
        relabel_path("sub-01/ses-1/anat/sub-01_ses-1_T1w.nii.gz", labels)
        == "sub-ecnu01/ses-1/anat/sub-ecnu01_ses-1_T1w.nii.gz"
    )


def test_encrypted_collections_left_out_of_all_sites(tmp_path, monkeypatch):
    monkeypatch.setitem(
        COLLECTIONS,
        "ecnu-chen",
        dataclasses.replace(
            CHEN,
            access="encrypted",
            password="Ask INDI",
            archives=("ecnu-chen_encrypted.tar.gz",),
        ),
    )
    ds = PrimeUmbrella()
    layout = ds.layout(tmp_path / "PRIME-DE")
    args = Args.of(ds, "harvest")
    assert ds.command_sites(layout, args, "harvest") == ["ecnu"]
    args = Args.of(ds, "harvest", sites=SiteOptions(site=("ecnu2",)))
    assert ds.command_sites(layout, args, "harvest") == ["ecnu-chen"]


def test_info(capsys):
    bx("prime", "info")
    out = capsys.readouterr().out
    assert "PRIME-DE (every collection)" in out
    assert "(default: sites)" in out
    for row in (
        (
            "ecnu",
            "prime-ecnu",
            "Macaca mulatta",
            "CC-BY-NC-SA-4.0",
            "public",
            "East China Normal University (Kwok)",
        ),
        ("ecnu-chen", "prime-ecnu-chen"),
    ):
        assert any(
            line.split()[:2] == list(row[:2]) and all(x in line for x in row)
            for line in out.splitlines()
        ), (row, out)
    assert "aliases: ecnu2 (ecnu-chen)" in out
    # `--site`: the info of each collection
    bx("prime", "info", "--site", "ecnu2")
    out = capsys.readouterr().out
    assert "--- ecnu-chen" in out
    assert "participants: curated table of" in out
    assert "--- ecnu\n" not in out


# ----------------------------------------------------------------------
#   Sites layout: delegation
# ----------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["study", "flat"])
def test_roast_sites(tmp_path, kind):
    """`bx prime roast` roasts each collection in its folder; the parent
    has a README and the merged participants of every collection"""
    top = sites_source(tmp_path / "PRIME-DE", kind)
    bx("prime", "roast", "--out", top)
    assert raw_tree(top / "ecnu") == RAW | ECNU_META
    assert raw_tree(top / "ecnu-chen") == chen_tree() | ECNU_META
    layout = Layout.detect(top)
    assert layout.kind == "sites" and set(layout.children) == {
        "ecnu",
        "ecnu-chen",
    }
    children = json.loads(
        (top / ".brainspresso" / "manifest.json").read_text(encoding="utf-8")
    )["children"]
    assert children == {"ecnu": kind, "ecnu-chen": kind}
    assert not (top / "dataset_description.json").exists()
    rows = participants(top / "participants.tsv")
    assert [(r["participant_id"], r["site"]) for r in rows] == [
        (f"sub-{S1}", "ecnu"),
        (f"sub-{S2}", "ecnu"),
        (f"sub-{S3}", "ecnu"),
        (f"sub-{C1}", "ecnu-chen"),
        (f"sub-{C2}", "ecnu-chen"),
    ]
    assert list(rows[0])[:4] == [
        "participant_id",
        "site",
        "species",
        "license",
    ]
    assert {r["species"] for r in rows} == {"Macaca mulatta"}
    assert {r["license"] for r in rows} == {"CC-BY-NC-SA-4.0"}
    assert rows[0]["age"] == "3.5"
    sidecar = json.loads(
        (top / "participants.json").read_text(encoding="utf-8")
    )
    assert {"site", "species", "license", "sex", "age"} <= set(sidecar)
    readme = (top / "README").read_text(encoding="utf-8")
    for text in (
        "# PRIME-DE",
        "| ecnu | East China Normal University "
        "(Kwok) | *Macaca mulatta* | 3 |",
        "| ecnu-chen |",
        "License: CC-BY-NC-SA-4.0.",
        "not a BIDS dataset",
    ):
        assert text in readme, readme


def test_delegation_equals_the_collection(tmp_path):
    """`bx prime roast --site ecnu` writes what `bx prime-ecnu roast`
    writes, in the same folder"""
    one = make_ecnu(tmp_path / "a" / "PRIME-DE" / "ecnu")
    init_layout(one, "study")
    # the same harvested folder for both (an archive built twice holds
    # the times it was built at, in its members' headers)
    two = tmp_path / "b" / "PRIME-DE"
    shutil.copytree(one, two / "ecnu")
    bx("prime-ecnu", "roast", "--out", one)
    bx("prime", "roast", "--out", two, "--site", "ecnu")
    assert digests(one) == digests(two / "ecnu")


def test_site_selection(tmp_path, capsys):
    top = sites_source(tmp_path / "PRIME-DE")
    bx("prime", "roast", "--out", top, "--site", "ecnu2")
    assert raw_tree(top / "ecnu-chen") == chen_tree() | ECNU_META
    assert raw_tree(top / "ecnu") == set()
    bx(
        "prime",
        "roast",
        "--out",
        top,
        "--exclude-site",
        "ecnu-chen",
        "--keys",
        "T1w",
    )
    assert raw_tree(top / "ecnu") == {r for r in RAW if "_T1w" in r}
    with pytest.raises(AssertionError):
        bx("prime", "roast", "--out", top, "--site", "nowhere")
    assert "Unknown sites ['nowhere']" in capsys.readouterr().err


def test_keys_and_subjects_of_each_collection(tmp_path, capsys):
    """`--keys` that a collection lacks skip it; `--sub` goes to the
    collections that hold the subjects"""
    top = sites_source(tmp_path / "PRIME-DE")
    bx("prime", "roast", "--out", top, "--keys", "bold")
    out = capsys.readouterr().out
    assert "--- ecnu-chen: none of the selected keys" in out
    assert raw_tree(top / "ecnu-chen") == set()
    assert {r for r in raw_tree(top / "ecnu") if r.startswith("sub-")} == {
        r for r in RAW if "_bold" in r
    }
    # a subject of ecnu-chen: ecnu, whose subjects no complete listing
    # gives (no participants table roasted), checks it itself
    bx("prime", "roast", "--out", top, "--sub", int(C1))
    out = capsys.readouterr().out
    assert (
        "--- ecnu\n" in out
        and "none of the selected subjects (No "
        "selected subject is in the archives of prime-ecnu"
        in out
    )
    assert raw_tree(top / "ecnu-chen") == chen_tree([C1]) | ECNU_META
    # with its participants table: still tried (a table is no complete
    # listing, only trusted archive indexes are)
    bx("prime", "roast", "--out", top, "--site", "ecnu", "--keys", "meta")
    capsys.readouterr()
    bx("prime", "roast", "--out", top, "--sub", int(C2))
    out = capsys.readouterr().out
    assert (
        "--- ecnu\n" in out
        and "none of the selected subjects (No "
        "selected subject is in the archives of prime-ecnu"
        in out
    )
    assert raw_tree(top / "ecnu-chen") == chen_tree() | ECNU_META
    # a subject that no collection holds
    with pytest.raises(AssertionError):
        bx("prime", "roast", "--out", top, "--sub", "99999")
    assert (
        "No selected subject is in the sites of prime"
        in capsys.readouterr().err
    )


def test_subjects_of_collections_not_roasted_yet(tmp_path, capsys):
    """Before any roast, every collection is tried: one that holds none
    of the subjects is not a failure"""
    top = sites_source(tmp_path / "PRIME-DE")
    bx("prime", "roast", "--out", top, "--sub", S1)
    assert "none of the selected subjects" in capsys.readouterr().out
    assert {r for r in raw_tree(top / "ecnu") if r.startswith("sub-")} == {
        r for r in RAW if r.startswith(f"sub-{S1}")
    }
    assert raw_tree(top / "ecnu-chen") <= ECNU_META


def test_failures_are_reported_after_the_others(tmp_path, capsys):
    """A collection that fails (not harvested): the others run, then
    the command fails naming it"""
    top = sites_source(tmp_path / "PRIME-DE", chen=())
    with pytest.raises(AssertionError):
        bx("prime", "roast", "--out", top, "--site", "ecnu-chen", "ecnu")
    err = capsys.readouterr().err
    assert "roast failed for 1 site of prime" in err
    assert "ecnu-chen: Dataset folder not found" in err
    assert raw_tree(top / "ecnu") == RAW | ECNU_META
    # with `--sub`: only the members' check of `--sub` means "none of
    # the selected subjects", not another error
    with pytest.raises(AssertionError):
        bx(
            "prime",
            "roast",
            "--out",
            top,
            "--site",
            "ecnu-chen",
            "ecnu",
            "--sub",
            S1,
        )
    assert "ecnu-chen: Dataset folder not found" in capsys.readouterr().err


def test_every_failure_is_reported():
    ds = PrimeUmbrella()
    boom = RuntimeError("boom")
    with pytest.raises(CompositeError) as e:
        ds.raise_failures(
            "roast", [("ecnu", UsageError("bad")), ("ecnu-chen", boom)]
        )
    assert "roast failed for 2 sites of prime" in str(e.value)
    assert "  ecnu: bad" in str(e.value)
    assert "  ecnu-chen: RuntimeError: boom" in str(e.value)
    assert e.value.__cause__ is boom


def test_compost_sites(tmp_path):
    top = sites_source(tmp_path / "PRIME-DE")
    bx("prime", "roast", "--out", top)
    bx(
        "prime",
        "compost",
        "--out",
        top,
        "--site",
        "ecnu",
        "--sub",
        S1,
        "--yes",
    )
    assert {
        r.split("/")[0] for r in raw_tree(top / "ecnu") if r.startswith("sub-")
    } == {f"sub-{S1}"}
    assert raw_tree(top / "ecnu-chen") == chen_tree() | ECNU_META
    rows = participants(top / "participants.tsv")
    assert [r["participant_id"] for r in rows] == [
        f"sub-{S1}",
        f"sub-{C1}",
        f"sub-{C2}",
    ]
    # without `--site`: what is kept, in every collection
    bx("prime", "compost", "--out", top, "--sub", C1, "--yes")
    assert not [r for r in raw_tree(top / "ecnu") if r.startswith("sub-")]
    assert raw_tree(top / "ecnu-chen") == chen_tree([C1]) | ECNU_META
    assert [
        r["participant_id"] for r in participants(top / "participants.tsv")
    ] == [f"sub-{C1}"]
    bx(
        "prime",
        "compost",
        "--out",
        top,
        "--sourcedata",
        "--yes",
        "--site",
        "ecnu-chen",
    )
    assert (top / "ecnu" / "sourcedata" / "ecnu.tar.gz").exists()
    assert not (top / "ecnu-chen" / "sourcedata" / "ecnu-chen.tar.gz").exists()


def test_collection_run_alone_seen_by_the_umbrella(tmp_path):
    """A collection harvested alone is a site of the umbrella (one tree),
    before and after the umbrella's own state exists"""
    ecnu = make_ecnu(tmp_path / "PRIME-DE" / "ecnu")
    init_layout(ecnu, "flat")
    bx("prime-ecnu", "roast", tmp_path)
    top = tmp_path / "PRIME-DE"
    assert not (top / ".brainspresso").exists()
    bx("prime", "roast", tmp_path)
    assert set(Layout.detect(top).children) == {"ecnu"}
    assert raw_tree(ecnu) == RAW | ECNU_META
    # a collection run alone once the umbrella exists
    chen = make_chen(top / "ecnu-chen")
    init_layout(chen, "study")
    bx("prime-ecnu-chen", "roast", tmp_path)
    assert (
        "ecnu-chen"
        not in json.loads(
            (top / ".brainspresso" / "manifest.json").read_text(
                encoding="utf-8"
            )
        )["children"]
    )
    bx("prime", "roast", tmp_path)
    children = json.loads(
        (top / ".brainspresso" / "manifest.json").read_text(encoding="utf-8")
    )["children"]
    assert children == {"ecnu": "flat", "ecnu-chen": "study"}
    assert {r["site"] for r in participants(top / "participants.tsv")} == {
        "ecnu",
        "ecnu-chen",
    }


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


def test_harvest_roast_compost(tmp_path, host):
    """Without `--site`: every collection, each in `PRIME-DE/<site>/`"""
    data = archive_bytes(tmp_path)
    host.put("ecnu.tar.gz", data)
    make_tar(tmp_path / "chen.tar.gz", chen_members())
    host.put("ecnu-chen.tar.gz", (tmp_path / "chen.tar.gz").read_bytes())
    host.files["ecnu-kwok.csv"] = CSV.encode()
    bx("prime", "harvest", tmp_path)
    top = tmp_path / "PRIME-DE"
    assert (top / "ecnu" / "sourcedata" / "ecnu.tar.gz").read_bytes() == data
    assert (
        top / "ecnu" / "sourcedata" / "phenotype" / "ecnu-kwok.csv"
    ).exists()
    assert (top / "ecnu-chen" / "sourcedata" / "ecnu-chen.tar.gz").exists()
    assert Layout.detect(top).kind == "sites"
    assert Layout.detect(top / "ecnu").kind == "study"
    assert not (top / "sourcedata").exists()
    # a second harvest of one collection downloads nothing
    gets = len(host.gets)
    bx("prime", "harvest", tmp_path, "--site", "ecnu", "--keys", "raw")
    assert len(host.gets) == gets
    bx("prime", "roast", tmp_path)
    assert raw_tree(top / "ecnu") == RAW | ECNU_META
    assert raw_tree(top / "ecnu-chen") == chen_tree() | ECNU_META
    bx("prime", "compost", tmp_path, "--sourcedata", "--yes")
    assert not (top / "ecnu" / "sourcedata" / "ecnu.tar.gz").exists()
    assert raw_tree(top / "ecnu-chen") == chen_tree() | ECNU_META


def test_harvest_merged(tmp_path, host):
    """Merged layout: each collection is harvested in sourcedata/<site>/"""
    host.put("ecnu.tar.gz", archive_bytes(tmp_path))
    make_tar(tmp_path / "chen.tar.gz", chen_members())
    host.put("ecnu-chen.tar.gz", (tmp_path / "chen.tar.gz").read_bytes())
    bx("prime", "harvest", tmp_path, "--layout", "study", "--keys", "raw")
    top = tmp_path / "PRIME-DE"
    assert (
        top / "sourcedata" / "ecnu" / "sourcedata" / "ecnu.tar.gz"
    ).exists()
    assert Layout.detect(top / "sourcedata" / "ecnu").kind == "flat"
    bx("prime", "roast", tmp_path)
    assert raw_tree(top) == RAW | chen_tree() | ECNU_META


# ----------------------------------------------------------------------
#   Run locks: the umbrella and a collection run alone
# ----------------------------------------------------------------------

HOLD = """
import sys, time
from brainspresso.actions.runlock import run_lock
states = sys.argv[3:]
with run_lock(states, sys.argv[1], exclusive=sys.argv[2] == "1"):
    print("ready", flush=True)
    time.sleep(60)
"""


@pytest.fixture
def holder():
    """Another process that holds run locks (as a running command)."""
    procs = []

    def start(states, exclusive=False, command="harvest"):
        proc = subprocess.Popen(
            [
                sys.executable,
                "-c",
                HOLD,
                command,
                "1" if exclusive else "0",
                *map(str, states),
            ],
            stdout=subprocess.PIPE,
            text=True,
            cwd=Path(__file__).parents[1],
        )
        procs.append(proc)
        assert proc.stdout.readline().strip() == "ready"
        return proc

    yield start
    for proc in procs:
        proc.kill()
        proc.wait()


def test_collection_waits_for_an_umbrella_compost(tmp_path, holder, capsys):
    """`bx prime compost` (exclusive on PRIME-DE/) excludes a collection
    run alone, which takes the parent shared"""
    top = sites_source(tmp_path / "PRIME-DE")
    bx("prime", "roast", "--out", top, "--keys", "meta")
    holder([top / ".brainspresso"], exclusive=True, command="compost")
    with pytest.raises(AssertionError):
        bx("prime-ecnu", "roast", "--out", top / "ecnu")
    assert "the dataset is in use" in capsys.readouterr().err


def test_umbrella_compost_waits_for_a_collection(tmp_path, holder, capsys):
    """A collection that runs alone (shared on the parent and itself):
    the umbrella's roast runs beside it, its compost fails"""
    top = sites_source(tmp_path / "PRIME-DE")
    bx("prime", "roast", "--out", top, "--keys", "meta")
    alone = holder(
        [top / ".brainspresso", top / "ecnu" / ".brainspresso"],
        command="roast",
    )
    bx("prime", "roast", "--out", top)
    assert raw_tree(top / "ecnu") == RAW | ECNU_META
    with pytest.raises(AssertionError):
        bx("prime", "compost", "--out", top, "--sourcedata", "--yes")
    assert "the dataset is in use" in capsys.readouterr().err
    assert (top / "ecnu" / "sourcedata" / "ecnu.tar.gz").exists()
    assert (top / "ecnu-chen" / "sourcedata" / "ecnu-chen.tar.gz").exists()
    # a collection composted alone beside a command of another one (the
    # parent shared, each its own lock)
    alone.kill()
    alone.wait()
    holder([top / ".brainspresso", top / "ecnu-chen" / ".brainspresso"])
    bx("prime-ecnu", "compost", "--out", top / "ecnu", "--sourcedata", "--yes")
    assert not (top / "ecnu" / "sourcedata" / "ecnu.tar.gz").exists()
    with pytest.raises(AssertionError):
        bx(
            "prime-ecnu-chen",
            "compost",
            "--out",
            top / "ecnu-chen",
            "--sourcedata",
            "--yes",
        )


def test_collections_run_under_the_umbrella_lock(tmp_path, monkeypatch):
    """A collection's command, run by the umbrella, holds the parent's
    run lock and its own (taken by the umbrella for a compost)"""
    top = sites_source(tmp_path / "PRIME-DE")
    seen = {}
    real_roast, real_compost = PrimeDataset.roast, PrimeDataset.compost

    def roast(self, layout, args):
        seen[("roast", self.name)] = held_states()
        return real_roast(self, layout, args)

    def compost(self, layout, args):
        seen[("compost", self.name)] = held_states()
        return real_compost(self, layout, args)

    monkeypatch.setattr(PrimeDataset, "roast", roast)
    monkeypatch.setattr(PrimeDataset, "compost", compost)
    bx("prime", "roast", "--out", top)
    bx("prime", "compost", "--out", top, "--sourcedata", "--yes")
    parent = str(top / ".brainspresso")
    for site in ("ecnu", "ecnu-chen"):
        for command in ("roast", "compost"):
            held = seen[(command, f"prime-{site}")]
            assert (
                parent in held and str(top / site / ".brainspresso") in held
            ), (command, site, held)


# ----------------------------------------------------------------------
#   Merged layouts
# ----------------------------------------------------------------------


@pytest.mark.parametrize("kind", ["study", "flat"])
def test_merged_without_collisions(tmp_path, kind):
    top = merged_source(tmp_path / "PRIME-DE", kind)
    bx("prime", "roast", "--out", top)
    layout = Layout.detect(top)
    assert layout.kind == kind
    assert raw_tree(top) == RAW | chen_tree() | ECNU_META
    assert json.loads(
        (top / ".brainspresso" / CODES).read_text(encoding="utf-8")
    ) == {
        "codes": {"ecnu": "", "ecnu-chen": ""},
        "merged": ["ecnu", "ecnu-chen"],
    }
    rows = participants(layout.raw / "participants.tsv")
    assert [
        (r["participant_id"], r["site"], r["species"], r["license"])
        for r in rows
    ] == [
        (f"sub-{x}", site, "Macaca mulatta", "CC-BY-NC-SA-4.0")
        for site, x in (
            ("ecnu", S1),
            ("ecnu", S2),
            ("ecnu", S3),
            ("ecnu-chen", C1),
            ("ecnu-chen", C2),
        )
    ]
    # the pristine copy: every subject of the archives of the
    # collections (rows of the tables of subjects they do not hold, as
    # 032299 and 032281 here, are not written)
    orig = participants(layout.original(layout.raw / "participants.tsv"))
    assert {r["participant_id"] for r in orig} == {
        f"sub-{x}" for x in (S1, S2, S3, C1, C2)
    }
    desc = json.loads(
        (layout.raw / "dataset_description.json").read_text(encoding="utf-8")
    )
    assert desc["License"] == "CC-BY-NC-SA-4.0"
    assert desc["DatasetType"] == "raw"
    assert desc["Name"] == "PRIME-DE: 2 collections"
    assert set(desc["Authors"]) == {
        "Sze Chai Kwok",
        "Yong-di Zhou",
        "Aihua Chen",
    }
    assert "Milham MP" in desc["HowToAcknowledge"]
    assert CHEN.url in desc["HowToAcknowledge"]
    readme = (layout.raw / "README").read_text(encoding="utf-8")
    assert "sourcedata/<site>/" in readme and "site code" not in readme
    if kind == "study":
        study = json.loads(
            (top / "dataset_description.json").read_text(encoding="utf-8")
        )
        assert study["DatasetType"] == "study"
        assert study["License"] == "CC-BY-NC-SA-4.0"
    # a second roast: nothing to do
    files = digests(top)
    bx("prime", "roast", "--out", top)
    assert digests(top) == files


def test_merged_with_collisions(tmp_path):
    """Labels shared by two collections: both get a site code"""
    top = merged_source(tmp_path / "PRIME-DE", "flat", chen=(S1, C1))
    bx("prime", "roast", "--out", top)
    ecnu = {relabel_path(r, prefix_labels("ecnu")) for r in RAW}
    chen = {
        relabel_path(r, prefix_labels("ecnuchen")) for r in chen_tree((S1, C1))
    }
    assert raw_tree(top) == ecnu | chen | ECNU_META
    assert json.loads(
        (top / ".brainspresso" / CODES).read_text(encoding="utf-8")
    )["codes"] == {"ecnu": "ecnu", "ecnu-chen": "ecnuchen"}
    rows = participants(top / "participants.tsv")
    assert [(r["participant_id"], r["site"]) for r in rows] == [
        (f"sub-ecnu{S1}", "ecnu"),
        (f"sub-ecnu{S2}", "ecnu"),
        (f"sub-ecnu{S3}", "ecnu"),
        (f"sub-ecnuchen{S1}", "ecnu-chen"),
        (f"sub-ecnuchen{C1}", "ecnu-chen"),
    ]
    assert rows[0]["age"] == "3.5" and rows[3]["sex"] == "M"
    readme = (top / "README").read_text(encoding="utf-8")
    assert "site code" in readme and "ecnu-chen (`ecnuchen`)" in readme
    # the merged labels select subjects (compost)
    bx(
        "prime",
        "compost",
        "--out",
        top,
        "--sub",
        f"ecnu{int(S2)}",
        f"ecnuchen{S1}",
        "--yes",
    )
    assert {
        r.split("/")[0] for r in raw_tree(top) if r.startswith("sub-")
    } == {f"sub-ecnu{S2}", f"sub-ecnuchen{S1}"}
    assert [
        r["participant_id"] for r in participants(top / "participants.tsv")
    ] == [f"sub-ecnu{S2}", f"sub-ecnuchen{S1}"]


def test_site_codes_are_kept(tmp_path):
    """A collection merged first keeps its labels: the one added later
    gets the code of the collision"""
    top = merged_source(tmp_path / "PRIME-DE", "flat", chen=(S1, C1))
    bx("prime", "roast", "--out", top, "--site", "ecnu")
    assert raw_tree(top) == RAW | ECNU_META
    bx("prime", "roast", "--out", top)
    chen = {
        relabel_path(r, prefix_labels("ecnuchen")) for r in chen_tree((S1, C1))
    }
    assert raw_tree(top) == RAW | chen | ECNU_META
    assert json.loads(
        (top / ".brainspresso" / CODES).read_text(encoding="utf-8")
    )["codes"] == {"ecnu": "", "ecnu-chen": "ecnuchen"}
    # roast `--sub` takes the merged labels
    bx(
        "prime",
        "roast",
        "--out",
        top,
        "--sub",
        f"ecnuchen{S1}",
        "--if-exists",
        "overwrite",
    )


def test_site_codes_that_still_collide(tmp_path):
    ds = PrimeUmbrella()
    layout = ds.layout(tmp_path / "PRIME-DE", "flat")
    assert ds.site_codes(layout, {"ecnu": {"01"}, "ecnu-chen": {"02"}}) == {
        "ecnu": "",
        "ecnu-chen": "",
    }
    with pytest.raises(UsageError, match="sub-01 .ecnu, ecnu-chen."):
        ds.site_codes(layout, {"ecnu": {"01"}, "ecnu-chen": {"01"}})


def test_combined_licence(tmp_path, monkeypatch):
    """`License` of the merged description: the expression of the
    collections merged (only those)"""
    monkeypatch.setitem(
        COLLECTIONS,
        "ecnu-chen",
        dataclasses.replace(CHEN, licence="CC-BY-4.0"),
    )
    top = merged_source(tmp_path / "PRIME-DE", "study")
    bx("prime", "roast", "--out", top, "--site", "ecnu")
    raw = Layout.detect(top).raw
    assert (
        json.loads(
            (raw / "dataset_description.json").read_text(encoding="utf-8")
        )["License"]
        == "CC-BY-NC-SA-4.0"
    )
    bx("prime", "roast", "--out", top, "--if-exists", "update")
    assert (
        json.loads(
            (raw / "dataset_description.json").read_text(encoding="utf-8")
        )["License"]
        == "CC-BY-NC-SA-4.0 AND CC-BY-4.0"
    )
    assert (
        json.loads(
            (top / "dataset_description.json").read_text(encoding="utf-8")
        )["License"]
        == "CC-BY-NC-SA-4.0 AND CC-BY-4.0"
    )
    rows = participants(raw / "participants.tsv")
    assert {(r["site"], r["license"]) for r in rows} == {
        ("ecnu", "CC-BY-NC-SA-4.0"),
        ("ecnu-chen", "CC-BY-4.0"),
    }
    # the parent of a sites layout: its README
    sites = sites_source(tmp_path / "sites" / "PRIME-DE")
    bx("prime", "roast", "--out", sites)
    assert "License: CC-BY-NC-SA-4.0 AND CC-BY-4.0." in (
        sites / "README"
    ).read_text(encoding="utf-8")


def test_merged_top_level_sidecars_go_to_the_subjects(tmp_path):
    """A collection's top-level sidecar would apply to every collection:
    it is written at the subject level of each of its subjects"""
    top = merged_source(tmp_path / "PRIME-DE", "flat")
    bx("prime", "roast", "--out", top, "--site", "ecnu")
    member = top / "sourcedata" / "ecnu"
    (member / "task-resting_bold.json").write_text(
        json.dumps({"TaskName": "resting"}), encoding="utf-8"
    )
    bx("prime", "roast", "--out", top)
    assert not (top / "task-resting_bold.json").exists()
    for label in (S1, S2, S3):
        path = top / f"sub-{label}" / f"sub-{label}_task-resting_bold.json"
        assert json.loads(path.read_text(encoding="utf-8")) == {
            "TaskName": "resting"
        }
    assert not (
        top / f"sub-{C1}" / f"sub-{C1}_task-resting_bold.json"
    ).exists()


def test_merged_layout_refuses_sites_options(tmp_path):
    top = merged_source(tmp_path / "PRIME-DE", "flat")
    bx("prime", "roast", "--out", top)
    with pytest.raises(SystemExit):
        main(
            ["prime", "compost", "--out", str(top), "--site", "ecnu", "--yes"]
        )
    with pytest.raises(SystemExit):  # (a sites layout exists here)
        main(["prime", "roast", "--out", str(top), "--layout", "sites"])


def test_python_api(tmp_path):
    top = merged_source(tmp_path / "PRIME-DE", "flat", chen=())
    results = PrimeUmbrella().execute("roast", out=top)
    assert set(results) == {"ecnu", "*"}
    assert results["*"].status == "complete"
    assert raw_tree(top) == RAW | ECNU_META


# ----------------------------------------------------------------------
#   Review of #57
# ----------------------------------------------------------------------


def test_route_needs_a_complete_listing(tmp_path):
    """Subjects on disk, seen by roasted parts or listed in a table are
    not all of them: a member is skipped only when trusted archive
    indexes say it lacks the subject"""
    ds = PrimeUmbrella()
    top = sites_source(tmp_path / "PRIME-DE", chen=())
    bx("prime-ecnu", "roast", "--out", top / "ecnu", "--keys", "T1w")
    layout = ds.layout(top)
    child, member = layout.child("ecnu"), ds.member("ecnu")
    labels = prefix_labels("")
    assert ds.member_subjects(child) >= {S1, S2, S3}
    assert ds.complete_subjects(member, child) is None
    # (a subject of another part of the collection, say)
    assert ds.route(member, child, ["032299"], labels) == ("032299",)
    bx("prime-ecnu", "roast", "--out", top / "ecnu", "--keys", "meta")
    # (the pristine table: positive evidence, not a complete listing;
    # the row of 032299, which the archive does not hold, is not written)
    assert ds.complete_subjects(member, child) is None
    assert ds.listed_subjects(child) == {S1, S2, S3}
    assert ds.known_subjects(member, child) >= {S1, S2, S3}
    assert ds.route(member, child, ["32299"], labels) == ("32299",)
    assert ds.route(member, child, ["032400"], labels) == ("032400",)


def test_merged_first_roast_with_sub_and_collisions(tmp_path):
    """A first merged roast with `--sub` and colliding labels: the codes
    decided by this roast select the subjects (with or without them)"""
    top = merged_source(tmp_path / "PRIME-DE", "flat", chen=(S1, C1))
    bx("prime", "roast", "--out", top, "--sub", S2, C1)
    assert {
        r.split("/")[0] for r in raw_tree(top) if r.startswith("sub-")
    } == {f"sub-ecnu{S2}", f"sub-ecnuchen{C1}"}
    # the merged labels, the labels of the sites
    bx("prime", "roast", "--out", top, "--sub", f"ecnuchen{S1}")
    assert f"sub-ecnuchen{S1}" in {r.split("/")[0] for r in raw_tree(top)}
    assert f"sub-ecnu{S1}" not in {r.split("/")[0] for r in raw_tree(top)}
    bx("prime", "roast", "--out", top, "--sub", S1)
    assert f"sub-ecnu{S1}" in {r.split("/")[0] for r in raw_tree(top)}


def test_merged_relabels_intended_for_and_scans(tmp_path):
    top = merged_source(tmp_path / "PRIME-DE", "flat", chen=(S1, C1))
    bx("prime", "roast", "--out", top)
    sub = f"sub-ecnuchen{S1}"
    fmap = json.loads(
        (
            top / sub / "ses-001" / "fmap" / f"{sub}_ses-001_phasediff.json"
        ).read_text(encoding="utf-8")
    )
    assert fmap["IntendedFor"] == [
        f"ses-001/anat/{sub}_ses-001_run-1_T1w.nii.gz"
    ]
    assert (
        top / fmap["IntendedFor"][0].replace("ses-001", f"{sub}/ses-001", 1)
    ).is_file()
    scans = (top / sub / "ses-001" / f"{sub}_ses-001_scans.tsv").read_text(
        encoding="utf-8"
    )
    assert f"anat/{sub}_ses-001_run-1_T1w.nii.gz" in scans


def test_merged_layout_locks_its_members(
    tmp_path, holder, monkeypatch, capsys
):
    """The members' datasets of a merged layout are under the umbrella's
    locks: shared for the merge, exclusive for its compost"""
    top = merged_source(tmp_path / "PRIME-DE", "flat")
    seen = []
    real = CompositeDataset.roast_merged

    def spy(self, layout, args, sites):
        seen.append(held_states())
        return real(self, layout, args, sites)

    monkeypatch.setattr(CompositeDataset, "roast_merged", spy)
    bx("prime", "roast", "--out", top)
    members = [
        str(top / "sourcedata" / s / ".brainspresso")
        for s in ("ecnu", "ecnu-chen")
    ]
    assert set(members) <= set(seen[0])
    ds = PrimeUmbrella()
    assert ds.lock_states(ds.layout(top))[1] == [
        top / ".brainspresso",
        *map(Path, members),
    ]
    # a member that runs alone: the umbrella's compost fails
    alone = holder(
        [top / "sourcedata" / "ecnu" / ".brainspresso"], command="roast"
    )
    with pytest.raises(AssertionError):
        bx("prime", "compost", "--out", top, "--sourcedata", "--yes")
    assert "the dataset is in use" in capsys.readouterr().err
    assert (
        top / "sourcedata" / "ecnu" / "sourcedata" / "ecnu.tar.gz"
    ).exists()
    alone.kill()
    alone.wait()
    # (the lock files that the compost holds stay)
    bx("prime", "compost", "--out", top, "--sourcedata", "--yes")
    assert not list((top / "sourcedata").rglob("*.tar.gz"))
    assert raw_tree(top) == RAW | chen_tree() | ECNU_META


def test_late_collision_is_refused_before_any_work(tmp_path, capsys):
    """Sites merged without a code that come to share a label: an error
    before anything is roasted or merged, that says what to do"""
    top = merged_source(tmp_path / "PRIME-DE", "flat")
    bx("prime", "roast", "--out", top)
    # a subject of ecnu that ecnu-chen's complete table now lists
    chen = top / "sourcedata" / "ecnu-chen"
    table = chen / ".brainspresso" / "orig" / "participants.tsv"
    table.write_text(
        table.read_text(encoding="utf-8") + f"sub-{S1}\tMacaca mulatta"
        "\tM\tn/a\tn/a\n"
    )
    files = digests(top)
    with pytest.raises(AssertionError):
        bx("prime", "roast", "--out", top, "--if-exists", "overwrite")
    err = capsys.readouterr().err
    assert f"sub-{S1} (ecnu, ecnu-chen)" in err
    assert "ecnu-chen needs its code 'ecnuchen'" in err
    assert f"sub-{C1} -> sub-ecnuchen{C1}" in err
    assert '"ecnu-chen": "ecnuchen"' in err
    assert "Nothing was roasted or merged" in err
    assert digests(top) == files
    # once recoded as it says: the umbrella merges it again
    for label in (C1, C2):
        for path in sorted((top / f"sub-{label}").rglob("*"), reverse=True):
            path.unlink() if path.is_file() else path.rmdir()
        (top / f"sub-{label}").rmdir()
    record = json.loads(
        (top / ".brainspresso" / CODES).read_text(encoding="utf-8")
    )
    record["codes"]["ecnu-chen"] = "ecnuchen"
    (top / ".brainspresso" / CODES).write_text(
        json.dumps(record), encoding="utf-8"
    )
    bx("prime", "roast", "--out", top)
    assert {
        r.split("/")[0] for r in raw_tree(top) if r.startswith("sub-")
    } == {f"sub-{x}" for x in (S1, S2, S3)} | {
        f"sub-ecnuchen{x}" for x in (C1, C2)
    }


def test_late_collision_found_by_the_roast(tmp_path, capsys):
    """A subject that only the archive tells: the members are roasted,
    the merge is refused"""
    top = merged_source(tmp_path / "PRIME-DE", "flat")
    bx("prime", "roast", "--out", top)
    make_chen(top / "sourcedata" / "ecnu-chen", (S1, C1, C2))
    with pytest.raises(AssertionError):
        bx("prime", "roast", "--out", top)
    err = capsys.readouterr().err
    assert "ecnu-chen needs its code" in err
    assert "The sites were roasted, nothing was merged." in err
    assert (top / "sourcedata" / "ecnu-chen" / f"sub-{S1}").is_dir()
    assert not (top / f"sub-ecnuchen{S1}").exists()
    assert json.loads(
        (top / ".brainspresso" / CODES).read_text(encoding="utf-8")
    )["codes"] == {"ecnu": "", "ecnu-chen": ""}


def test_site_codes_are_unique(monkeypatch):
    class Toy(CompositeDataset):
        name = "toy"

        def member_names(self):
            return {"a-b": "x", "ab": "y", "AB": "z", "c": "w"}

    toy = Toy()
    assert [toy.site_code(s) for s in toy.site_names] == [
        "ab",
        "ab2",
        "AB3",
        "c",
    ]


def test_top_level_metadata_and_unmerged_folders(tmp_path, capsys):
    """bval/bvec and tsv metadata at the top of a member go to its
    subjects as its JSON sidecars do; folders that are not merged are
    named"""
    top = merged_source(tmp_path / "PRIME-DE", "flat")
    bx("prime", "roast", "--out", top, "--site", "ecnu")
    member = top / "sourcedata" / "ecnu"
    (member / "dwi.bval").write_text("0 1000\n", encoding="utf-8")
    (member / "task-resting_events.tsv").write_text(
        "onset\tduration\n", encoding="utf-8"
    )
    (member / "derivatives" / "x").mkdir(parents=True)
    capsys.readouterr()
    bx("prime", "roast", "--out", top)
    assert "ecnu: not merged: derivatives/" in capsys.readouterr().out
    for name in ("dwi.bval", "task-resting_events.tsv"):
        assert not (top / name).exists()
        assert (top / f"sub-{S1}" / f"sub-{S1}_{name}").is_file()
        assert not (top / f"sub-{C1}" / f"sub-{C1}_{name}").exists()


def test_subjects_not_found_is_a_usage_error():
    assert issubclass(SubjectsNotFound, UsageError)


# ----------------------------------------------------------------------
#   Every collection
# ----------------------------------------------------------------------


def test_every_collection_is_a_site(every_collection, capsys):
    """The sites are every declared collection (batch A included), with
    the INDI page names as aliases; `info` lists each"""
    ds = PrimeUmbrella()
    assert ds.site_names == tuple(COLLECTIONS) and len(COLLECTIONS) >= 24
    assert {
        "amu",
        "ion",
        "mcgill",
        "mountsinai-p",
        "mountsinai-s",
        "newcastle",
        "nin",
        "nki",
        "oxford-pm",
        "princeton",
        "sbri",
        "ucdavis",
        "uminn",
        "uwo",
        # batch B
        "caltech",
        "iscmj",
        "lyon",
        "neurospin",
        "ohsu",
        "rockefeller",
        # batch C
        "rochester",
        "uwmadison",
        # batches D and E
        "madi700",
        "utrecht",
    } <= set(ds.site_names)
    assert sorted(
        ds.select_sites(["mssm1", "MSSM2", "oxford2", "prime-nki", "crnl"])
    ) == ["lyon", "mountsinai-p", "mountsinai-s", "nki", "oxford-pm"]
    assert ds.select_sites(["madi@700", "NINPBBUtrecht", "prime-utrecht"]) == (
        "madi700",
        "utrecht",
    )
    assert "derivatives" in ds.keys_for("roast").all_choices()
    assert "fmap" in ds.keys_for("roast").all_choices()
    assert ds.member("nki").collection is COLLECTIONS["nki"]
    bx("prime", "info")
    out = capsys.readouterr().out
    for site, c in COLLECTIONS.items():
        assert any(
            line.split()[:2] == [site, c.name] for line in out.splitlines()
        ), (site, out)
    assert "aliases:" in out and "mssm1 (mountsinai-p)" in out


def test_sites_of_batch_a(every_collection, tmp_path):
    """`bx prime roast --site ion nki` in a sites layout: each collection
    in its folder, the README rows with the species of their tables, the
    merged participants with the species of each subject"""
    top = tmp_path / "PRIME-DE"
    a, b = "032198", "032200"
    init_layout(top / "ion", "flat")
    collection_source(
        top / "ion",
        "ion",
        {
            f"sub-{x}/ses-001/anat/sub-{x}_ses-001_qcq-SiemensTimTrioAC88_run-1"
            "_T1w.nii.gz": nii_bytes()
            for x in (a, b)
        },
    )
    init_layout(top / "nki", "flat")
    collection_source(top / "nki", "nki", nki_members())
    bx("prime", "roast", "--out", top, "--site", "ion", "nki")
    assert (
        top
        / "ion"
        / f"sub-{a}"
        / "ses-001"
        / "anat"
        / f"sub-{a}_ses-001_run-1_T1w.nii.gz"
    ).is_file()
    rows = participants(top / "participants.tsv")
    assert sorted(
        (r["participant_id"], r["site"], r["species"], r["license"])
        for r in rows
    ) == [
        ("sub-032144", "nki", "Macaca mulatta", "CC-BY-NC-SA-4.0"),
        ("sub-032145", "nki", "Macaca mulatta", "CC-BY-NC-SA-4.0"),
        (f"sub-{a}", "ion", "Macaca mulatta", "CC-BY-NC-SA-4.0"),
        (f"sub-{b}", "ion", "Macaca fascicularis", "CC-BY-NC-SA-4.0"),
    ]
    # (the sites in the order of the declarations)
    assert [r["site"] for r in rows] == sorted(
        (r["site"] for r in rows), key=list(COLLECTIONS).index
    )
    readme = (top / "README").read_text(encoding="utf-8")
    assert (
        "| ion | Institute of Neuroscience | *Macaca fascicularis*, "
        "*Macaca mulatta* | 2 |" in readme
    ), readme
    assert "| nki | Nathan Kline Institute | *Macaca mulatta* | 2 |" in readme


#   Follow-ups of #57
# ----------------------------------------------------------------------

#: Labels of an `ecnu-chen` archive that is replaced by a larger one
N1, N2 = "039901", "039902"


def test_route_a_subject_added_to_a_replaced_archive(tmp_path, capsys):
    """The pristine participants table of a collection is no complete
    listing: a subject of a newer archive that it does not list is
    roasted"""
    top = sites_source(tmp_path / "PRIME-DE", chen=(N1,), ecnu=False)
    bx("prime", "roast", "--out", top)
    assert raw_tree(top / "ecnu-chen") >= chen_tree([N1])
    make_chen(top / "ecnu-chen", (N1, N2))
    capsys.readouterr()
    bx("prime", "roast", "--out", top, "--sub", N2)
    assert (
        "--- ecnu-chen: none of the selected subjects"
        not in capsys.readouterr().out
    )
    assert raw_tree(top / "ecnu-chen") >= chen_tree([N1, N2])


def test_route_trusts_only_matching_indexes(tmp_path, monkeypatch, capsys):
    """An archive index excludes a subject only if it matches the local
    copy of its archive by size and modification time (that of the host
    copy, which a harvest gives the file): a size alone or a stale index
    does not"""
    top = sites_source(tmp_path / "PRIME-DE", chen=(N1,), ecnu=False)
    archive = top / "ecnu-chen" / "sourcedata" / "ecnu-chen.tar.gz"
    host_time = 1_500_000_000
    os.utime(archive, (host_time, host_time))
    folder = tmp_path / "index"
    index = index_of("ecnu-chen.tar.gz", archive.read_bytes())
    index.last_modified = datetime.datetime.fromtimestamp(
        host_time, datetime.timezone.utc
    )
    index.dump(folder)
    monkeypatch.setattr(PrimeDataset, "index_folder", lambda self: folder)
    ds = PrimeUmbrella()
    layout = ds.layout(top)
    child, member = layout.child("ecnu-chen"), ds.member("ecnu-chen")
    labels = prefix_labels("")
    assert ds.complete_subjects(member, child) == {N1}
    assert ds.route(member, child, [N2], labels) is None
    assert ds.route(member, child, [N1, N2], labels) == (N1,)
    # same size, another time (e.g. re-packed with a subject more): the
    # size alone ("assumed") excludes nothing
    os.utime(archive, (host_time + 60, host_time + 60))
    assert index.match_file(archive) == "assumed"
    assert ds.complete_subjects(member, child) is None
    assert ds.route(member, child, [N2], labels) == (N2,)
    os.utime(archive, (host_time, host_time))
    assert ds.complete_subjects(member, child) == {N1}
    # the archive replaced: the index no longer matches it
    make_chen(top / "ecnu-chen", (N1, N2))
    assert ds.complete_subjects(member, child) is None
    assert ds.route(member, child, [N2], labels) == (N2,)
    # without a local copy: only an index that matches the host copy
    # as listed (a size and a validator) would do
    archive.unlink()
    assert ds.complete_subjects(member, child) is None


def test_corrupt_archive_is_reported_not_a_missing_subject(tmp_path, capsys):
    """An archive that cannot be read: its error is reported, and `--sub`
    is not checked against what its failed shard saw (nothing)"""
    top = sites_source(tmp_path / "PRIME-DE", ecnu=False)
    archive = top / "ecnu-chen" / "sourcedata" / "ecnu-chen.tar.gz"
    archive.write_bytes(b"not an archive" * 64)
    bx("prime", "roast", "--out", top, "--sub", C1, fails=True)
    out = capsys.readouterr().out
    assert "ecnu-chen.tar.gz: cannot be read" in out
    # (in the notes of the summary)
    assert (
        "ecnu-chen.tar.gz cannot be read: --sub is not checked"
        in out.split("Notes (")[-1]
    )
    assert "none of the selected subjects" not in out
    assert roaster_module.unreadable_archives(
        Layout.detect(top / "ecnu-chen")
    ) == ["ecnu-chen.tar.gz"]
    # the collection alone, and from its Python API: the same (no
    # `SubjectsNotFound`), the note in the report
    bx(
        "prime-ecnu-chen",
        "roast",
        "--out",
        top / "ecnu-chen",
        "--sub",
        C1,
        fails=True,
    )
    assert "--sub is not checked" in capsys.readouterr().out
    report = roaster_module.python_roast("ecnu-chen")(
        top / "ecnu-chen", sub=[C1], display=False
    )
    assert any("--sub is not checked" in m for _, _, m in report.notes)
    # repaired: checked again
    make_chen(top / "ecnu-chen")
    with pytest.raises(AssertionError):
        bx(
            "prime-ecnu-chen",
            "roast",
            "--out",
            top / "ecnu-chen",
            "--sub",
            "099999",
        )
    assert (
        "No selected subject is in the archives of prime-ecnu-chen"
        in capsys.readouterr().err
    )
    bx("prime", "roast", "--out", top, "--sub", C1)
    assert raw_tree(top / "ecnu-chen") >= chen_tree([C1])


def merged_files(top: Path, site: str) -> list[tuple[Path, Path]]:
    """(file of a collection, its file in the merged raw dataset), for a
    collection merged without a site code"""
    member, raw = top / "sourcedata" / site, Path(Layout.detect(top).raw)
    return [
        (p, raw / p.relative_to(member))
        for p in sorted(member.glob("sub-*/**/*"))
        if p.is_file()
    ]


@pytest.mark.parametrize("kind", ["study", "flat"])
def test_merged_images_are_hard_links(tmp_path, kind):
    """Merged layouts store each image once: a hard link of the file of
    its collection; text files are copies"""
    top = merged_source(tmp_path / "PRIME-DE", kind)
    bx("prime", "roast", "--out", top)
    files = merged_files(top, "ecnu-chen")
    assert files
    for member, merged in files:
        linked = merged.samefile(member)
        assert linked == merged.name.endswith(".nii.gz"), merged
        assert merged.read_bytes() == member.read_bytes()
    # nothing to do again, the links are kept
    inodes = {m: m.stat().st_ino for _, m in files}
    for mode in ("skip", "update", "different"):
        bx("prime", "roast", "--out", top, "--if-exists", mode)
        assert {m: m.stat().st_ino for _, m in files} == inodes


def test_merged_copies_where_links_fail(tmp_path, monkeypatch):
    def fail(src, dst, *args, **kwargs):
        raise OSError(18, "Invalid cross-device link")

    monkeypatch.setattr("os.link", fail)
    monkeypatch.setattr(writers, "_LINKS", {})
    top = merged_source(tmp_path / "PRIME-DE", "flat")
    bx("prime", "roast", "--out", top)
    files = merged_files(top, "ecnu-chen")
    for member, merged in files:
        assert not merged.samefile(member)
        assert merged.read_bytes() == member.read_bytes()
    before = digests(top)
    bx("prime", "roast", "--out", top, "--if-exists", "update")
    assert digests(top) == before


def test_merged_overwrite_never_writes_into_a_collection(tmp_path):
    """`--if-exists overwrite`, sidecars edited under `update`: the files
    of the collections are never changed by the merge"""
    top = merged_source(tmp_path / "PRIME-DE", "flat", chen=(S1, C1))
    bx("prime", "roast", "--out", top)
    member_tree = top / "sourcedata" / "ecnu-chen"
    before = digests(member_tree)
    image = next(p for p in (top / f"sub-ecnuchen{C1}").rglob("*.nii.gz"))
    assert image.samefile(
        member_tree
        / image.relative_to(top)
        .as_posix()
        .replace(f"sub-ecnuchen{C1}", f"sub-{C1}")
    )
    sidecar = image.with_name(image.name.replace(".nii.gz", ".json"))
    sidecar.write_text('{"edited": true}\n', encoding="utf-8")
    bx("prime", "roast", "--out", top, "--if-exists", "update")
    assert json.loads(sidecar.read_text(encoding="utf-8")) == {"edited": True}
    bx("prime", "roast", "--out", top, "--if-exists", "overwrite")
    assert "edited" not in json.loads(sidecar.read_text(encoding="utf-8"))
    assert digests(member_tree) == before


def test_merged_links_follow_a_roast_of_the_collection(tmp_path, monkeypatch):
    """A collection roasted again rewrites its images (new files renamed
    over their names): the next merge links them again, under the
    default `--if-exists`, so that they are stored once"""
    monkeypatch.setattr(writers, "_LINKS", {})
    top = merged_source(tmp_path / "PRIME-DE", "flat")
    bx("prime", "roast", "--out", top)
    bx(
        "prime-ecnu-chen",
        "roast",
        "--out",
        top / "sourcedata" / "ecnu-chen",
        "--if-exists",
        "overwrite",
    )
    files = [
        (m, d)
        for m, d in merged_files(top, "ecnu-chen")
        if d.name.endswith(".nii.gz")
    ]
    assert files and not any(d.samefile(m) for m, d in files)
    bx("prime", "roast", "--out", top)
    assert all(d.samefile(m) for m, d in files)


@pytest.mark.requires_prime_data
def test_sites_of_batch_b(every_collection, tmp_path):
    """`bx prime roast --site crnl ohsu` (collections without a page
    table): the bundled tables complete the subjects of the archives
    with the species and what the page says of every subject"""
    top = tmp_path / "PRIME-DE"
    a, b = "032275", "032217"
    # (and a subject that the bundled tables do not list, of each)
    for site, subs in (("lyon", (a, "032998")), ("ohsu", (b, "032999"))):
        init_layout(top / site, "flat")
        collection_source(
            top / site,
            site,
            {
                f"sub-{x}/ses-001/anat/sub-{x}_ses-001_run-1_T1w.nii.gz": nii_bytes()  # noqa: E501
                for x in subs
            },
        )
    bx("prime", "roast", "--out", top, "--site", "crnl", "ohsu")
    rows = participants(top / "participants.tsv")
    assert sorted(
        (r["participant_id"], r["site"], r["species"], r["sex"], r["age"])
        for r in rows
    ) == [
        ("sub-032217", "ohsu", "Macaca mulatta", "M", "5"),
        (f"sub-{a}", "lyon", "Macaca mulatta", "F", "n/a"),
        ("sub-032998", "lyon", "Macaca mulatta", "F", "n/a"),
        ("sub-032999", "ohsu", "Macaca mulatta", "M", "5"),
    ]
    readme = (top / "README").read_text(encoding="utf-8")
    assert (
        "| lyon | Lyon Neuroscience Research Center | *Macaca mulatta* "
        "| 2 |" in readme
    ), readme


@pytest.mark.requires_prime_data
def test_sites_of_mixed_species(every_collection, tmp_path, capsys):
    """`bx prime roast --site rockefeller`: the README row lists both
    species, the merged participants keep `n/a`; `info` lists both"""
    top = tmp_path / "PRIME-DE"
    init_layout(top / "rockefeller", "flat")
    collection_source(
        top / "rockefeller",
        "rockefeller",
        {
            "sub-032116/ses-001/anat/sub-032116_ses-001_run-1_T1w.nii.gz": nii_bytes()  # noqa: E501
        },
    )
    bx("prime", "roast", "--out", top, "--site", "rockefeller")
    [row] = participants(top / "participants.tsv")
    assert (row["participant_id"], row["species"], row["sex"]) == (
        "sub-032116",
        "n/a",
        "M",
    )
    assert (
        "| rockefeller | Rockefeller University | *Macaca "
        "fascicularis*, *Macaca mulatta* | 1 |"
        in (top / "README").read_text(encoding="utf-8")
    )
    assert (
        PrimeUmbrella().member_columns("rockefeller", {})["species"] == "n/a"
    )
    capsys.readouterr()
    bx("prime", "info")
    assert any(
        line.split()[:4]
        == ["rockefeller", "prime-rockefeller", "Macaca", "mulatta,"]
        for line in capsys.readouterr().out.splitlines()
    )


def test_sites_of_batch_c(every_collection, tmp_path, monkeypatch):
    """`bx prime roast --site rochester uwmadison` (BIDS at the root of
    their archives; uwmadison in parts, here one, with its own table):
    the merged participants with the species and tables of each, the
    README rows"""
    uwm = COLLECTIONS["uwmadison"]
    monkeypatch.setitem(
        COLLECTIONS,
        "uwmadison",
        dataclasses.replace(uwm, archives=uwm.archives[:1]),
    )
    top = tmp_path / "PRIME-DE"
    init_layout(top / "rochester", "flat")
    collection_source(
        top / "rochester",
        "rochester",
        {
            "sub-1234570/ses-001/func/sub-1234570_ses-001_dir-FH_bold.nii.gz": nii_bytes(  # noqa: E501
                (2, 2, 2, 3), tr=2.73
            )
        },
    )
    init_layout(top / "uwmadison", "flat")
    collection_source(
        top / "uwmadison",
        "uwmadison",
        {
            "participants.tsv": b'"participant_id"\t"age"\t"sex"\n'
            b'"sub-1001"\t1.75\t"M"\n',
            "sub-1001/anat/sub-1001_T1w.nii.gz": nii_bytes(),
        },
    )
    bx("prime", "roast", "--out", top, "--site", "rochester", "uwmadison")
    assert (
        top
        / "rochester"
        / "sub-1234570"
        / "ses-001"
        / "func"
        / "sub-1234570_ses-001_task-rest_dir-FH_bold.json"
    ).is_file()
    rows = participants(top / "participants.tsv")
    assert sorted(
        (r["participant_id"], r["site"], r["species"], r["sex"], r["age"])
        for r in rows
    ) == [
        ("sub-1001", "uwmadison", "Macaca mulatta", "M", "1.75"),
        ("sub-1234570", "rochester", "Macaca fascicularis", "F", "3"),
    ]
    readme = (top / "README").read_text(encoding="utf-8")
    assert (
        "| rochester | University of Rochester Medical Center | "
        "*Macaca fascicularis* | 1 |" in readme
    ), readme
    assert (
        "| uwmadison | University of Wisconsin\u2013Madison | "
        "*Macaca mulatta* | 1 |" in readme
    ), readme
