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
import hashlib
import json
import subprocess
import sys
from pathlib import Path

import pytest
from cli_utils import bx
from roast_utils import init_layout, make_tar, nii_bytes, raw_tree, read_tsv
from test_prime import CSV, RAW, S1, S2, S3, Host, archive_bytes, js, serve
from test_prime import META as ECNU_META
from test_prime import make_source as make_ecnu

from brainspresso.actions.runlock import held_states
from brainspresso.bids.layout import Layout
from brainspresso.cli import main
from brainspresso.datasets import catalog
from brainspresso.datasets.base import Args
from brainspresso.datasets.composite import (
    CODES,
    CompositeDataset,
    licence_expression,
    relabel_path,
)
from brainspresso.datasets.indi.prime import collection as collection_module
from brainspresso.datasets.indi.prime.collections import COLLECTIONS
from brainspresso.datasets.indi.prime.dataset import PrimeDataset
from brainspresso.datasets.indi.prime.umbrella.dataset import PrimeUmbrella
from brainspresso.datasets.options import SiteOptions
from brainspresso.errors import UsageError
from brainspresso.sources import fcp
from brainspresso.sources.base import prefix_labels
from brainspresso.sources.s3 import S3Bucket

CHEN = COLLECTIONS["ecnu-chen"]
W = "site-ecnu-chen"
#: Labels of `ecnu-chen` that `ecnu` does not have, and one it has
C1, C2 = "032279", "032280"


def chen_members(labels=(C1, C2)) -> dict:
    """Members of a synthetic `ecnu-chen.tar.gz` (T1w images)."""
    out = {}
    for label in labels:
        stem = f"{W}/sub-{label}/ses-001/anat/sub-{label}_ses-001_run-1_T1w"
        out[f"{stem}.nii.gz"] = nii_bytes()
        out[f"{stem}.json"] = js({"EchoTime": 0.003, "RepetitionTime": 2})
    out[f"{W}/dataset_description.json"] = js({"Name": "ecnu-chen"})
    return out


def make_chen(root, labels=(C1, C2)):
    """Write the harvested archive of `prime-ecnu-chen` in `<root>/`."""
    make_tar(Path(root) / "sourcedata" / "ecnu-chen.tar.gz",
             chen_members(labels))
    return root


def chen_tree(labels=(C1, C2)) -> set:
    return {f"sub-{x}/ses-001/anat/sub-{x}_ses-001_run-1_T1w.{e}"
            for x in labels for e in ("nii.gz", "json")}


def sites_source(top: Path, kind: str = "flat", chen=(C1, C2),
                 ecnu: bool = True) -> Path:
    """`PRIME-DE/` of a sites layout: each collection harvested."""
    if ecnu:
        init_layout(top / "ecnu", kind)
        make_ecnu(top / "ecnu")
    if chen:
        init_layout(top / "ecnu-chen", kind)
        make_chen(top / "ecnu-chen", chen)
    return top


def merged_source(top: Path, kind: str = "flat", chen=(C1, C2),
                  ecnu: bool = True) -> Path:
    """`PRIME-DE/` of a merged layout: each collection in `sourcedata/`."""
    init_layout(top, kind)
    if ecnu:
        init_layout(top / "sourcedata" / "ecnu", "flat")
        make_ecnu(top / "sourcedata" / "ecnu")
    if chen:
        init_layout(top / "sourcedata" / "ecnu-chen", "flat")
        make_chen(top / "sourcedata" / "ecnu-chen", chen)
    return top


def digests(root: Path) -> dict:
    """Files of a dataset (no state folder) -> SHA-256."""
    return {p.relative_to(root).as_posix():
            hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(root.rglob("*")) if p.is_file()
            and ".brainspresso" not in p.relative_to(root).parts}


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
    assert ds.layouts == ("study", "flat", "sites", "sites:study",
                          "sites:flat")
    assert ds.select_sites(["ECNU", "ecnu2", "prime-ecnu-chen", "ecnu"]) \
        == ("ecnu", "ecnu-chen")
    with pytest.raises(UsageError, match="Unknown sites"):
        ds.select_sites(["nowhere"])
    # keys: those of every collection
    assert ds.keys_for("harvest").all_choices() == ("raw", "meta")
    assert ds.keys_for("roast").all_choices() == (
        "meta", "T1w", "T2w", "bold", "dwi")
    assert ds.keys_for("roast").tree.leaves == {"meta", "T1w", "T2w",
                                                "bold", "dwi"}
    # the groups of the collections, and `--site`
    assert ds.groups("roast") == ("keys", "subjects", "sessions", "sites",
                                  "roast", "layout", "log")
    assert "subjects" not in ds.groups("harvest")
    assert "sessions" not in ds.groups("harvest")
    assert ds.groups("info") == ("sites", "log")
    assert "ecnu, ecnu-chen" in SiteOptions.helps(ds, "roast")["site"]


def test_licence_expression_and_relabel():
    assert licence_expression(["CC-BY-NC-SA-4.0", "CC-BY-4.0",
                               "CC-BY-NC-SA-4.0", ""]) \
        == "CC-BY-NC-SA-4.0 AND CC-BY-4.0"
    assert licence_expression(["MIT OR Apache-2.0", "CC0-1.0"]) \
        == "(MIT OR Apache-2.0) AND CC0-1.0"
    assert licence_expression(["MIT OR Apache-2.0"]) == "MIT OR Apache-2.0"
    assert licence_expression([]) == ""
    labels = prefix_labels("ecnu")
    assert relabel_path("sub-01/ses-1/anat/sub-01_ses-1_T1w.nii.gz",
                        labels) == \
        "sub-ecnu01/ses-1/anat/sub-ecnu01_ses-1_T1w.nii.gz"


def test_encrypted_collections_left_out_of_all_sites(tmp_path, monkeypatch):
    monkeypatch.setitem(COLLECTIONS, "ecnu-chen",
                        dataclasses.replace(CHEN, access="encrypted"))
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
    for row in (("ecnu", "prime-ecnu", "Macaca mulatta", "CC-BY-NC-SA-4.0",
                 "public", "East China Normal University (Kwok)"),
                ("ecnu-chen", "prime-ecnu-chen")):
        assert any(line.split()[:2] == list(row[:2]) and
                   all(x in line for x in row)
                   for line in out.splitlines()), (row, out)
    assert "aliases: ecnu2 (ecnu-chen)" in out
    # `--site`: the info of each collection
    bx("prime", "info", "--site", "ecnu2")
    out = capsys.readouterr().out
    assert "--- ecnu-chen" in out
    assert "table shipped with brainspresso" in out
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
        "ecnu", "ecnu-chen"}
    assert json.loads((top / ".brainspresso" / "manifest.json").read_text(
        ))["children"] == {"ecnu": kind, "ecnu-chen": kind}
    assert not (top / "dataset_description.json").exists()
    rows = participants(top / "participants.tsv")
    assert [(r["participant_id"], r["site"]) for r in rows] == [
        (f"sub-{S1}", "ecnu"), (f"sub-{S2}", "ecnu"), (f"sub-{S3}", "ecnu"),
        (f"sub-{C1}", "ecnu-chen"), (f"sub-{C2}", "ecnu-chen")]
    assert list(rows[0])[:4] == ["participant_id", "site", "species",
                                 "license"]
    assert {r["species"] for r in rows} == {"Macaca mulatta"}
    assert {r["license"] for r in rows} == {"CC-BY-NC-SA-4.0"}
    assert rows[0]["age"] == "3.5"
    sidecar = json.loads((top / "participants.json").read_text())
    assert {"site", "species", "license", "sex", "age"} <= set(sidecar)
    readme = (top / "README").read_text()
    for text in ("# PRIME-DE", "| ecnu | East China Normal University "
                 "(Kwok) | *Macaca mulatta* | 3 |", "| ecnu-chen |",
                 "License: CC-BY-NC-SA-4.0.", "not a BIDS dataset"):
        assert text in readme, readme


def test_delegation_equals_the_collection(tmp_path):
    """`bx prime roast --site ecnu` writes what `bx prime-ecnu roast`
    writes, in the same folder"""
    one = make_ecnu(tmp_path / "a" / "PRIME-DE" / "ecnu")
    init_layout(one, "study")
    bx("prime-ecnu", "roast", "--out", one)
    two = sites_source(tmp_path / "b" / "PRIME-DE", "study", chen=())
    bx("prime", "roast", "--out", two, "--site", "ecnu")
    assert digests(one) == digests(two / "ecnu")


def test_site_selection(tmp_path, capsys):
    top = sites_source(tmp_path / "PRIME-DE")
    bx("prime", "roast", "--out", top, "--site", "ecnu2")
    assert raw_tree(top / "ecnu-chen") == chen_tree() | ECNU_META
    assert raw_tree(top / "ecnu") == set()
    bx("prime", "roast", "--out", top, "--exclude-site", "ecnu-chen",
       "--keys", "T1w")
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
    assert {r for r in raw_tree(top / "ecnu") if r.startswith("sub-")} \
        == {r for r in RAW if "_bold" in r}
    # a subject of ecnu-chen: ecnu (whose subjects are known) is skipped
    bx("prime", "roast", "--out", top, "--sub", int(C1))
    out = capsys.readouterr().out
    assert "--- ecnu: none of the selected subjects" in out
    assert raw_tree(top / "ecnu-chen") == chen_tree([C1]) | ECNU_META
    # a subject that no collection holds
    with pytest.raises(AssertionError):
        bx("prime", "roast", "--out", top, "--sub", "99999")
    assert "No selected subject is in the sites of prime" \
        in capsys.readouterr().err


def test_subjects_of_collections_not_roasted_yet(tmp_path, capsys):
    """Before any roast, every collection is tried: one that holds none
    of the subjects is not a failure"""
    top = sites_source(tmp_path / "PRIME-DE")
    bx("prime", "roast", "--out", top, "--sub", S1)
    assert "none of the selected subjects" in capsys.readouterr().out
    assert {r for r in raw_tree(top / "ecnu") if r.startswith("sub-")} == {
        r for r in RAW if r.startswith(f"sub-{S1}")}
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


def test_compost_sites(tmp_path):
    top = sites_source(tmp_path / "PRIME-DE")
    bx("prime", "roast", "--out", top)
    bx("prime", "compost", "--out", top, "--site", "ecnu", "--sub", S1,
       "--yes")
    assert {r.split("/")[0] for r in raw_tree(top / "ecnu")
            if r.startswith("sub-")} == {f"sub-{S1}"}
    assert raw_tree(top / "ecnu-chen") == chen_tree() | ECNU_META
    rows = participants(top / "participants.tsv")
    assert [r["participant_id"] for r in rows] == [
        f"sub-{S1}", f"sub-{C1}", f"sub-{C2}"]
    # without `--site`: what is kept, in every collection
    bx("prime", "compost", "--out", top, "--sub", C1, "--yes")
    assert not [r for r in raw_tree(top / "ecnu") if r.startswith("sub-")]
    assert raw_tree(top / "ecnu-chen") == chen_tree([C1]) | ECNU_META
    assert [r["participant_id"] for r in participants(
        top / "participants.tsv")] == [f"sub-{C1}"]
    bx("prime", "compost", "--out", top, "--sourcedata", "--yes",
       "--site", "ecnu-chen")
    assert (top / "ecnu" / "sourcedata" / "ecnu.tar.gz").exists()
    assert not (top / "ecnu-chen" / "sourcedata" / "ecnu-chen.tar.gz"
                ).exists()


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
    assert "ecnu-chen" not in json.loads(
        (top / ".brainspresso" / "manifest.json").read_text())["children"]
    bx("prime", "roast", tmp_path)
    assert json.loads((top / ".brainspresso" / "manifest.json").read_text(
        ))["children"] == {"ecnu": "flat", "ecnu-chen": "study"}
    assert {r["site"] for r in participants(top / "participants.tsv")} == {
        "ecnu", "ecnu-chen"}


@pytest.fixture
def host(monkeypatch):
    fake = Host()
    url, stop = serve(fake.app())
    monkeypatch.setattr(fcp, "get_bucket",
                        lambda: S3Bucket("fcp-indi", endpoint=url))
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
    assert (top / "ecnu" / "sourcedata" / "phenotype" / "ecnu-kwok.csv"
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
    assert (top / "sourcedata" / "ecnu" / "sourcedata" / "ecnu.tar.gz"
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
            [sys.executable, "-c", HOLD, command, "1" if exclusive else "0",
             *map(str, states)],
            stdout=subprocess.PIPE, text=True,
            cwd=Path(__file__).parents[1])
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
    alone = holder([top / ".brainspresso", top / "ecnu" / ".brainspresso"],
                   command="roast")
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
    bx("prime-ecnu", "compost", "--out", top / "ecnu", "--sourcedata",
       "--yes")
    assert not (top / "ecnu" / "sourcedata" / "ecnu.tar.gz").exists()
    with pytest.raises(AssertionError):
        bx("prime-ecnu-chen", "compost", "--out", top / "ecnu-chen",
           "--sourcedata", "--yes")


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
            assert parent in held and str(top / site / ".brainspresso") \
                in held, (command, site, held)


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
    assert json.loads((top / ".brainspresso" / CODES).read_text()) == {
        "codes": {"ecnu": "", "ecnu-chen": ""},
        "merged": ["ecnu", "ecnu-chen"]}
    rows = participants(layout.raw / "participants.tsv")
    assert [(r["participant_id"], r["site"], r["species"], r["license"])
            for r in rows] == [
        (f"sub-{x}", site, "Macaca mulatta", "CC-BY-NC-SA-4.0")
        for site, x in (("ecnu", S1), ("ecnu", S2), ("ecnu", S3),
                        ("ecnu-chen", C1), ("ecnu-chen", C2))]
    # the pristine copy: every subject of the tables of the collections
    orig = participants(layout.original(layout.raw / "participants.tsv"))
    assert {"sub-032299", "sub-032281"} <= {r["participant_id"]
                                            for r in orig}
    desc = json.loads((layout.raw / "dataset_description.json").read_text())
    assert desc["License"] == "CC-BY-NC-SA-4.0"
    assert desc["DatasetType"] == "raw"
    assert desc["Name"] == "PRIME-DE: 2 collections"
    assert set(desc["Authors"]) == {"Sze Chai Kwok", "Yong-di Zhou",
                                    "Aihua Chen"}
    assert "Milham MP" in desc["HowToAcknowledge"]
    assert CHEN.url in desc["HowToAcknowledge"]
    readme = (layout.raw / "README").read_text()
    assert "sourcedata/<site>/" in readme and "site code" not in readme
    if kind == "study":
        study = json.loads((top / "dataset_description.json").read_text())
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
    chen = {relabel_path(r, prefix_labels("ecnuchen"))
            for r in chen_tree((S1, C1))}
    assert raw_tree(top) == ecnu | chen | ECNU_META
    assert json.loads((top / ".brainspresso" / CODES).read_text())[
        "codes"] == {"ecnu": "ecnu", "ecnu-chen": "ecnuchen"}
    rows = participants(top / "participants.tsv")
    assert [(r["participant_id"], r["site"]) for r in rows] == [
        (f"sub-ecnu{S1}", "ecnu"), (f"sub-ecnu{S2}", "ecnu"),
        (f"sub-ecnu{S3}", "ecnu"), (f"sub-ecnuchen{S1}", "ecnu-chen"),
        (f"sub-ecnuchen{C1}", "ecnu-chen")]
    assert rows[0]["age"] == "3.5" and rows[3]["sex"] == "M"
    readme = (top / "README").read_text()
    assert "site code" in readme and "ecnu-chen (`ecnuchen`)" in readme
    # the merged labels select subjects (compost)
    bx("prime", "compost", "--out", top, "--sub", f"ecnu{int(S2)}",
       f"ecnuchen{S1}", "--yes")
    assert {r.split("/")[0] for r in raw_tree(top) if r.startswith("sub-")
            } == {f"sub-ecnu{S2}", f"sub-ecnuchen{S1}"}
    assert [r["participant_id"] for r in participants(
        top / "participants.tsv")] == [f"sub-ecnu{S2}", f"sub-ecnuchen{S1}"]


def test_site_codes_are_kept(tmp_path):
    """A collection merged first keeps its labels: the one added later
    gets the code of the collision"""
    top = merged_source(tmp_path / "PRIME-DE", "flat", chen=(S1, C1))
    bx("prime", "roast", "--out", top, "--site", "ecnu")
    assert raw_tree(top) == RAW | ECNU_META
    bx("prime", "roast", "--out", top)
    chen = {relabel_path(r, prefix_labels("ecnuchen"))
            for r in chen_tree((S1, C1))}
    assert raw_tree(top) == RAW | chen | ECNU_META
    assert json.loads((top / ".brainspresso" / CODES).read_text())[
        "codes"] == {"ecnu": "", "ecnu-chen": "ecnuchen"}
    # roast `--sub` takes the merged labels
    bx("prime", "roast", "--out", top, "--sub", f"ecnuchen{S1}",
       "--if-exists", "overwrite")


def test_site_codes_that_still_collide(tmp_path):
    ds = PrimeUmbrella()
    layout = ds.layout(tmp_path / "PRIME-DE", "flat")
    assert ds.site_codes(layout, {"ecnu": {"01"}, "ecnu-chen": {"02"}}) \
        == {"ecnu": "", "ecnu-chen": ""}
    with pytest.raises(UsageError, match="sub-01 .ecnu, ecnu-chen."):
        ds.site_codes(layout, {"ecnu": {"01"}, "ecnu-chen": {"01"}})


def test_combined_licence(tmp_path, monkeypatch):
    """`License` of the merged description: the expression of the
    collections merged (only those)"""
    monkeypatch.setitem(COLLECTIONS, "ecnu-chen",
                        dataclasses.replace(CHEN, licence="CC-BY-4.0"))
    top = merged_source(tmp_path / "PRIME-DE", "study")
    bx("prime", "roast", "--out", top, "--site", "ecnu")
    raw = Layout.detect(top).raw
    assert json.loads((raw / "dataset_description.json").read_text())[
        "License"] == "CC-BY-NC-SA-4.0"
    bx("prime", "roast", "--out", top, "--if-exists", "update")
    assert json.loads((raw / "dataset_description.json").read_text())[
        "License"] == "CC-BY-NC-SA-4.0 AND CC-BY-4.0"
    assert json.loads((top / "dataset_description.json").read_text())[
        "License"] == "CC-BY-NC-SA-4.0 AND CC-BY-4.0"
    rows = participants(raw / "participants.tsv")
    assert {(r["site"], r["license"]) for r in rows} == {
        ("ecnu", "CC-BY-NC-SA-4.0"), ("ecnu-chen", "CC-BY-4.0")}
    # the parent of a sites layout: its README
    sites = sites_source(tmp_path / "sites" / "PRIME-DE")
    bx("prime", "roast", "--out", sites)
    assert "License: CC-BY-NC-SA-4.0 AND CC-BY-4.0." in (
        sites / "README").read_text()


def test_merged_top_level_sidecars_go_to_the_subjects(tmp_path):
    """A collection's top-level sidecar would apply to every collection:
    it is written at the subject level of each of its subjects"""
    top = merged_source(tmp_path / "PRIME-DE", "flat")
    bx("prime", "roast", "--out", top, "--site", "ecnu")
    member = top / "sourcedata" / "ecnu"
    (member / "task-resting_bold.json").write_text(
        json.dumps({"TaskName": "resting"}))
    bx("prime", "roast", "--out", top)
    assert not (top / "task-resting_bold.json").exists()
    for label in (S1, S2, S3):
        path = top / f"sub-{label}" / f"sub-{label}_task-resting_bold.json"
        assert json.loads(path.read_text()) == {"TaskName": "resting"}
    assert not (top / f"sub-{C1}" / f"sub-{C1}_task-resting_bold.json"
                ).exists()


def test_merged_layout_refuses_sites_options(tmp_path):
    top = merged_source(tmp_path / "PRIME-DE", "flat")
    bx("prime", "roast", "--out", top)
    with pytest.raises(SystemExit):
        main(["prime", "compost", "--out", str(top), "--site", "ecnu",
              "--yes"])
    with pytest.raises(SystemExit):     # (a sites layout exists here)
        main(["prime", "roast", "--out", str(top), "--layout", "sites"])


def test_python_api(tmp_path):
    top = merged_source(tmp_path / "PRIME-DE", "flat", chen=())
    results = PrimeUmbrella().execute("roast", out=top)
    assert set(results) == {"ecnu", "*"}
    assert results["*"].status == "complete"
    assert raw_tree(top) == RAW | ECNU_META
