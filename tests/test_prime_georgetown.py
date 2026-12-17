"""
PRIME-DE georgetown (`bx prime-georgetown`): a collection of derivatives
only, AFNI datasets converted to the derivative dataset
`derivatives/archakov2020/` (`datasets/indi/prime/afni.py`), on a
synthetic archive with the members of the real one (its listing,
`tests/data/prime/georgetown.txt`: BRIKs before their HEADs, a gzipped
atlas, a readme), never real data.
"""

import json
from pathlib import Path

import nibabel as nib
import numpy as np
import pytest
from afni_utils import afni_dataset
from cli_utils import bx
from roast_utils import LAYOUTS, init_layout, layout_of, make_tar, open_spy
from test_prime import listing

from brainspresso.bids.layout import Layout
from brainspresso.datasets.indi.prime import afni, roaster
from brainspresso.datasets.indi.prime.collections import COLLECTIONS
from brainspresso.datasets.indi.prime.umbrella.dataset import PrimeUmbrella

GEO = COLLECTIONS["georgetown"]
W = "Archakov2020"
DERIV = "derivatives/archakov2020"
LABELS = [
    "Full_R^2",
    "Full_Fstat",
    "self-other#0_Coef",
    "self-other#0_Tstat",
    "all_stim#0_Tstat",
]
STATAUX = [
    0,
    7,
    2,
    2.0,
    513.5,
    1,
    4,
    2,
    4.0,
    1027.0,
    3,
    3,
    1,
    1027.0,
    4,
    3,
    1,
    1027.0,
]
TABLE = {2: "8Bm", 11: "24a'", 224: "Ri"}
roast = roaster.python_roast("georgetown")


def datasets(monkey: str) -> dict[str, dict[str, bytes]]:
    """The AFNI datasets of a monkey (as the real archive: Ra has an
    early-training map too)"""
    rng = np.random.default_rng(len(monkey))
    atlas = np.zeros((4, 4, 4), np.uint8)
    atlas[1, 1, 1], atlas[2, 2, 2] = 2, 224
    out = {
        "Anatom": afni_dataset(
            f"{monkey}_Anatom",
            rng.integers(0, 255, (5, 6, 4)).astype(np.uint8),
            delta=(0.5, -0.5, 0.5),
            orient=(0, 2, 4),
        ),
        "AtlasSegm": afni_dataset(
            f"{monkey}_AtlasSegm", atlas, table=TABLE, gz=True
        ),
        "Stats": afni_dataset(
            f"{monkey}_Stats",
            rng.normal(size=(3, 3, 2, 5)).astype(np.float32),
            labels=LABELS,
            stataux=STATAUX,
            delta=(1.5, 1.5, 1.5),
        ),
    }
    if monkey == "Ra":
        out["StatsEarly"] = afni_dataset(
            f"{monkey}_StatsEarly",
            rng.normal(size=(3, 3, 2, 5)).astype(np.float32),
            labels=LABELS,
            stataux=STATAUX,
        )
    return out


def members(skip=()) -> dict:
    """The members of the archive, in the order of the real one"""
    out = {f"{W}/Archakov 2020 readme.txt": b"AFNI stats files\n"}
    for name in listing("georgetown"):
        parts = name.split("/")
        if len(parts) != 3:
            continue
        monkey, file = parts[1], parts[2]
        dataset = file.split("+")[0].split("_", 1)[1]
        if file in skip:
            continue
        out[name] = datasets(monkey)[dataset][file]
    return out


def make_source(root: Path, skip=()) -> Path:
    """The harvested files of `prime-georgetown` (no page table)"""
    make_tar(root / "sourcedata" / "georgetown.tar.gz", members(skip))
    return root


@pytest.fixture(params=LAYOUTS)
def root(tmp_path, request):
    root = tmp_path / "PRIME-DE" / "georgetown"
    init_layout(root, request.param)
    return make_source(root)


def tree(folder: Path) -> set[str]:
    return {
        p.relative_to(folder).as_posix()
        for p in folder.rglob("*")
        if p.is_file() and ".brainspresso" not in p.parts
    }


def deriv(root: Path) -> Path:
    return Path(layout_of(root).derivative("archakov2020").root)


#: The files of the derivative dataset
FILES = {
    "README",
    "dataset_description.json",
    ".bidsignore",
    "participants.tsv",
    "participants.json",
    *(
        f"sub-{m}/anat/sub-{m}_space-orig_desc-underlay_T1w.{x}"
        for m in ("Do", "Ra")
        for x in ("nii.gz", "json")
    ),
    *(
        f"sub-{m}/anat/sub-{m}_space-orig_atlas-D99_dseg.{x}"
        for m in ("Do", "Ra")
        for x in ("nii.gz", "json", "tsv")
    ),
    *(
        f"sub-{m}/func/sub-{m}_task-piano_space-orig_desc-trained_stats.{x}"
        for m in ("Do", "Ra")
        for x in ("nii.gz", "json")
    ),
    *(
        f"sub-Ra/func/sub-Ra_task-piano_space-orig_desc-early_stats.{x}"
        for x in ("nii.gz", "json")
    ),
}


# ----------------------------------------------------------------------
#   Declaration
# ----------------------------------------------------------------------


def test_declaration():
    """A derivatives collection: keys of its AFNI datasets (categories,
    flat: the umbrella merges flat keys), its derivative dataset, its
    archive's wrapper"""
    assert GEO.kind == "derivative" and GEO.afni_name == "archakov2020"
    assert GEO.access == "public" and GEO.wrapper == W
    assert GEO.keys == ("underlay", "atlas", "stats")
    aliases = GEO.key_aliases()
    assert aliases.leaves == {"meta", "underlay", "atlas", "stats"}
    assert not aliases.bids and not aliases.groups and not aliases.folders
    tree = PrimeUmbrella().keys_for("roast").tree
    assert tree is not None and {"underlay", "T1w"} <= tree.leaves
    assert {o.dataset for o in GEO.afni} == {
        "Anatom",
        "AtlasSegm",
        "Stats",
        "StatsEarly",
    }
    desc = GEO.afni_description()
    assert desc["DatasetType"] == "derivative"
    assert [g["Name"] for g in desc["GeneratedBy"]] == ["AFNI", "brainspresso"]
    assert desc["SourceDatasets"] == [{"URL": GEO.url}]
    assert GEO.description()["DatasetType"] == "raw"
    assert "derivatives/archakov2020/" in GEO.readme()
    assert "Fig. 2" in GEO.afni_readme()
    assert "in the data type they are stored in" in GEO.afni_readme()


def test_listing_maps_every_dataset():
    """Every member of the real archive (its full listing) but the readme
    is a HEAD or BRIK of a declared dataset of Do or Ra; each dataset has
    both"""
    found = {}
    for name in listing("georgetown"):
        hit = GEO.afni_member(tuple(name.split("/")))
        if name.endswith("readme.txt"):
            assert hit is None and afni.readme(tuple(name.split("/")))
            continue
        assert hit is not None, name
        label, output, ext = hit
        assert GEO.subject_of(tuple(name.split("/"))) == label
        found.setdefault((label, output.dataset), set()).add(
            "HEAD" if ext == ".HEAD" else "BRIK"
        )
    assert set(found) == {
        ("Do", "Anatom"),
        ("Do", "AtlasSegm"),
        ("Do", "Stats"),
        ("Ra", "Anatom"),
        ("Ra", "AtlasSegm"),
        ("Ra", "Stats"),
        ("Ra", "StatsEarly"),
    }
    assert all(v == {"HEAD", "BRIK"} for v in found.values())
    assert GEO.afni_member(("other", "Do", "Do_Stats+orig.HEAD")) is None
    assert GEO.afni_member((W, "Ra", "Do_Stats+orig.HEAD")) is None


# ----------------------------------------------------------------------
#   Roast
# ----------------------------------------------------------------------


@pytest.mark.requires_prime_data
def test_roast(root, tmp_path):
    """The raw dataset: README and description, no subject; the
    derivative dataset: every AFNI dataset as NIfTI with its sidecar, the
    atlas labels, participants (species, sex from the page's prose),
    `.bidsignore` for `_stats`"""
    report = roast(root, display=False)
    assert not report.errors, report.errors
    raw = Path(layout_of(root).raw)
    assert {
        f
        for f in tree(raw)
        if not f.startswith(("derivatives/", "sourcedata/"))
    } == {"README", "dataset_description.json"}
    folder = deriv(root)
    assert tree(folder) == FILES
    for name, content in datasets("Ra")["Stats"].items():
        (tmp_path / name).write_bytes(content)
    img = nib.load(
        folder / "sub-Ra/func/"
        "sub-Ra_task-piano_space-orig_desc-trained_stats.nii.gz"
    )
    assert img.shape == (3, 3, 2, 5)
    reference = nib.load(tmp_path / "Ra_Stats+orig.HEAD")
    assert np.array_equal(
        np.asarray(img.dataobj), np.asarray(reference.dataobj)
    )
    assert np.allclose(img.affine, reference.affine)
    sidecar = json.loads(
        (
            folder / "sub-Ra/func/sub-Ra_task-piano_space-"
            "orig_desc-trained_stats.json"
        ).read_text(encoding="utf-8")
    )
    assert (
        sidecar["SpatialReference"]
        == "sub-Ra/anat/sub-Ra_space-orig_desc-underlay_T1w.nii.gz"
    )
    assert sidecar["VolumeLabels"] == LABELS
    assert sidecar["Statistics"][0] == {
        "Type": "beta",
        "Parameters": [2.0, 513.5],
        "ParameterNames": ["a", "b"],
    }
    assert sidecar["Statistics"][2] is None
    assert sidecar["Statistics"][3]["Type"] == "t"
    # (only the figures of the volumes it has)
    assert sidecar["Figures"] == {
        "all_stim#0_Tstat": "Fig. 2",
        "self-other#0_Tstat": "Fig. S3a,b and S5a,b (SP vs NSP); "
        "Fig. S7a (Ra, fully trained)",
    }
    underlay = json.loads(
        (
            folder / "sub-Do/anat/sub-Do_space-orig_desc-underlay_T1w.json"
        ).read_text(encoding="utf-8")
    )
    assert underlay["SkullStripped"] is True
    assert "VolumeLabels" not in underlay
    dseg = folder / "sub-Do/anat/sub-Do_space-orig_atlas-D99_dseg"
    assert (dseg.with_suffix(".tsv")).read_text(
        encoding="utf-8"
    ) == "index\tname\n2\t8Bm\n11\t24a'\n224\tRi\n"
    assert (
        json.loads(dseg.with_suffix(".json").read_text(encoding="utf-8"))[
            "Atlas"
        ]
        == "D99"
    )
    atlas = nib.load(dseg.with_name(dseg.name + ".nii.gz"))
    assert atlas.get_data_dtype() == np.uint8 and atlas.shape == (4, 4, 4)
    assert set(np.unique(np.asarray(atlas.dataobj))) == {0, 2, 224}
    assert (folder / "participants.tsv").read_text(encoding="utf-8") == (
        "participant_id\tspecies\tsex\tage\tweight\n"
        "sub-Do\tMacaca mulatta\tF\tn/a\tn/a\n"
        "sub-Ra\tMacaca mulatta\tM\tn/a\tn/a\n"
    )
    assert "_stats.nii.gz" in (folder / ".bidsignore").read_text(
        encoding="utf-8"
    )
    desc = json.loads(
        (folder / "dataset_description.json").read_text(encoding="utf-8")
    )
    assert desc["DatasetType"] == "derivative"
    # (the readme is skipped without a note)
    assert not [m for _, _, m in report.notes]


@pytest.mark.requires_prime_data
def test_roast_selection(tmp_path):
    """`--keys stats --sub Ra`, `--sidecars only`, `--keys meta`"""
    root = tmp_path / "PRIME-DE" / "georgetown"
    init_layout(root, "flat")
    make_source(root)
    roast(root, keys=["stats"], sub=["Ra"], display=False)
    folder = deriv(root)
    assert {f for f in tree(folder) if f.startswith("sub-")} == {
        f for f in FILES if f.startswith("sub-Ra/func/")
    }
    roast(root, keys=["atlas"], json="only", display=False)
    assert (
        folder / "sub-Do/anat/sub-Do_space-orig_atlas-D99_dseg.json"
    ).is_file()
    assert not (
        folder / "sub-Do/anat/sub-Do_space-orig_atlas-D99_dseg.nii.gz"
    ).exists()
    other = tmp_path / "meta" / "PRIME-DE" / "georgetown"
    init_layout(other, "study")
    make_source(other)
    roast(other, keys=["meta"], display=False)
    # (participants.tsv trimmed to the subjects on disk: none yet)
    assert tree(deriv(other)) == {
        "README",
        "dataset_description.json",
        ".bidsignore",
        "participants.json",
        "participants.tsv",
    }
    assert (deriv(other) / "participants.tsv").read_text(
        encoding="utf-8"
    ).count("\n") == 1
    assert tree(Path(layout_of(other).raw)) == {
        "README",
        "dataset_description.json",
    }


def test_incomplete_and_unknown_datasets(tmp_path, monkeypatch):
    """A HEAD without its BRIK: an error of its output, the others are
    converted; an undeclared dataset: one note; the archive is read
    once"""
    root = tmp_path / "PRIME-DE" / "georgetown"
    init_layout(root, "flat")
    extra = afni_dataset("Do_Other", np.zeros((2, 2, 2), np.uint8))
    make_tar(
        root / "sourcedata" / "georgetown.tar.gz",
        {
            **members(skip=("Ra_Anatom+orig.BRIK",)),
            **{f"{W}/Do/{k}": v for k, v in extra.items()},
        },
    )
    opened = open_spy(monkeypatch, afni)
    report = roast(root, keys=["underlay", "stats"], display=False)
    assert opened == ["georgetown.tar.gz"]
    [error] = [str(e) for e in report.errors]
    assert "Ra_Anatom has no BRIK" in error
    folder = deriv(root)
    assert (
        folder / "sub-Do/anat/sub-Do_space-orig_desc-underlay_T1w.nii.gz"
    ).is_file()
    assert not (folder / "sub-Ra/anat").exists()
    notes = [m for _, _, m in report.notes]
    assert any(
        "2 member(s) of georgetown.tar.gz that are not AFNI "
        "datasets of the collection" in n
        for n in notes
    ), notes


def test_corrupt_dataset(tmp_path):
    """A BRIK shorter than its HEAD says: an error of that image only"""
    root = tmp_path / "PRIME-DE" / "georgetown"
    init_layout(root, "flat")
    files = members()
    name = f"{W}/Do/Do_Anatom+orig.BRIK"
    files[name] = files[name][:-10]
    make_tar(root / "sourcedata" / "georgetown.tar.gz", files)
    report = roast(root, keys=["underlay"], display=False)
    [error] = [str(e) for e in report.errors]
    assert "truncated data" in error and "Do_Anatom" in error
    assert (
        deriv(root) / "sub-Ra/anat/sub-Ra_space-orig_desc-underlay_T1w.nii.gz"
    ).is_file()


def test_sub_that_no_archive_holds(tmp_path):
    root = tmp_path / "PRIME-DE" / "georgetown"
    init_layout(root, "flat")
    make_source(root)
    from brainspresso.errors import UsageError  # noqa: PLC0415

    with pytest.raises(UsageError, match="No selected subject"):
        roast(root, keys=["stats"], sub=["Zz"], display=False)


# ----------------------------------------------------------------------
#   Command line, umbrella
# ----------------------------------------------------------------------


def test_info_and_help(capsys):
    bx("prime-georgetown", "info")
    out = capsys.readouterr().out
    assert "kind: derivative (derivatives/archakov2020/" in out
    assert "roast keys: meta, underlay, atlas, stats" in out
    bx("prime-georgetown", "--help")
    assert "derivatives only" in capsys.readouterr().out


@pytest.mark.requires_prime_data
def test_umbrella_sites_and_merged(tmp_path, capsys):
    """`bx prime --site georgetown`: in a sites layout, the collection's
    own dataset (its subjects counted in the parent's README; the merged
    participants table lists raw subjects only); in a merged layout, its
    derivatives are named as not merged"""
    top = tmp_path / "sites" / "PRIME-DE"
    init_layout(top / "georgetown", "study")
    make_source(top / "georgetown")
    bx("prime", "roast", "--out", top, "--site", "georgetown")
    assert (
        tree(
            Path(
                Layout.detect(top / "georgetown")
                .derivative("archakov2020")
                .root
            )
        )
        == FILES
    )
    readme = (top / "README").read_text(encoding="utf-8")
    assert (
        "| georgetown | Georgetown University | *Macaca mulatta* | 2 |"
        in readme
    ), readme
    assert not (top / "participants.tsv").exists()
    merged = tmp_path / "merged" / "PRIME-DE"
    member = merged / "sourcedata" / "georgetown"
    init_layout(member, "flat")
    make_source(member)
    capsys.readouterr()
    bx(
        "prime",
        "roast",
        "--out",
        merged,
        "--layout",
        "study",
        "--site",
        "georgetown",
    )
    out = capsys.readouterr().out
    assert "georgetown: not merged: derivatives/" in out
    assert (member / DERIV / "participants.tsv").is_file()
    assert "georgetown" in PrimeUmbrella().site_names


def test_malformed_header_is_an_error_of_its_outputs(tmp_path):
    """A `BRICK_STATAUX` that names a sub-brick the dataset does not
    have: an error of that dataset's outputs (naming the archive and the
    HEAD), the shard goes on"""
    root = tmp_path / "PRIME-DE" / "georgetown"
    init_layout(root, "flat")
    files = members()
    rng = np.random.default_rng(0)
    bad = afni_dataset(
        "Do_Stats",
        rng.normal(size=(3, 3, 2, 5)).astype(np.float32),
        labels=LABELS,
        stataux=[9, 3, 1, 1027.0],
    )
    files[f"{W}/Do/Do_Stats+orig.HEAD"] = bad["Do_Stats+orig.HEAD"]
    make_tar(root / "sourcedata" / "georgetown.tar.gz", files)
    report = roast(root, keys=["stats"], display=False)
    [error] = [str(e) for e in report.errors]
    assert "georgetown.tar.gz: Do_Stats+orig.HEAD: BRICK_STATAUX" in error
    folder = deriv(root)
    assert not (folder / "sub-Do" / "func").exists()
    assert (
        folder / "sub-Ra/func/sub-Ra_task-piano_space-orig_desc-"
        "trained_stats.nii.gz"
    ).is_file()


def test_afni_members_in_any_folder():
    """`wrapper=ANY`: an AFNI member at `<label>/...` or below one
    leading folder"""
    import dataclasses  # noqa: PLC0415

    from brainspresso.datasets.indi.prime.collection import (  # noqa: PLC0415
        ANY,
    )

    anywhere = dataclasses.replace(GEO, wrapper=ANY)
    for parts in (
        ("Do", "Do_Stats+orig.HEAD"),
        ("x", "Do", "Do_Stats+orig.HEAD"),
    ):
        found = anywhere.afni_member(parts)
        assert found is not None and found[0] == "Do", parts
    assert anywhere.afni_member(("x", "y", "Do", "Do_Stats+orig.HEAD")) is None
    assert GEO.afni_member(("Do", "Do_Stats+orig.HEAD")) is None
