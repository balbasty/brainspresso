"""
PRIME-DE batches D and E (plan P7, P8): `prime-madi700` (MADI@700:
BIDS under a `MADI@700/` wrapper, macOS junk, the archive's own
participants table, derivatives with template spaces) and
`prime-utrecht` (40 primate species, read from the subject labels).

Synthetic archives only, in the patterns that the first 32 MB of the real
archives show (`tests/data/prime/madi700.txt`, `utrecht.txt`), and, for
MADI@700's derivatives, the names of the `BORDEAUX24/` pre-release folder
(`madi700-derivatives.txt`).
"""

import dataclasses
import fnmatch
import io
import json
import tarfile
from pathlib import Path

import pytest
from cli_utils import bx
from roast_utils import (
    init_layout,
    layout_of,
    make_tar,
    nii_bytes,
    raw_tree,
    read_tsv,
)

# (the scripts, imported by `test_prime` once their folder is on the path)
from test_prime import DATA, PAGES, docs_script, js, script

from brainspresso.bids.select import Selection
from brainspresso.datasets import catalog
from brainspresso.datasets.indi.prime import phenotype, roaster
from brainspresso.datasets.indi.prime.collection import (
    DERIVATIVES,
    Collection,
    Derivative,
)
from brainspresso.datasets.indi.prime.collections import COLLECTIONS
from brainspresso.datasets.indi.prime.dataset import PrimeDataset
from brainspresso.datasets.indi.prime.umbrella.dataset import PrimeUmbrella
from brainspresso.errors import UsageError
from brainspresso.sources.base import Wants
from brainspresso.sources.index import ArchiveIndex

MADI = COLLECTIONS["madi700"]
UTRECHT = COLLECTIONS["utrecht"]
W = "MADI@700"
#: Top-level files of a flat raw dataset
META = {
    "README",
    "dataset_description.json",
    "participants.json",
    "participants.tsv",
}
#: The archive's participants table (species in lower case, its columns)
MADI_TSV = (
    b"participant_id\tspecies\tsex\tage-anat\tage-dwi\tweight\n"
    b"sub-m01\tmacaca fascicularis\tM\t23\t22.5\t11.5\n"
    b"sub-m02\tmacaca fascicularis\tM\t22.2\t21.7\t10.3\n"
)
MADI_JSON = {
    "age-anat": {
        "Description": "Age at the time of the anatomical scan",
        "Units": "years",
    }
}


def madi_members() -> dict:
    """The members of a synthetic `bordeaux24.tar.gz` (in archive order:
    AppleDouble files and `.DS_Store` everywhere, the top-level files,
    the subjects, then the derivatives)"""
    d = f"{W}/derivatives"
    be = (
        f"{d}/brain_extraction/sub-m01/anat/sub-m01_T1w_space-orig_desc-"
        "brain_mask"
    )
    v = f"{d}/versaflow/sub-m01"
    t = f"{d}/madi@700-template"
    out = {
        "._MADI@700": b"\0\5\x16\7",
        f"{W}/._sub-m01": b"\0\5\x16\7",
        f"{W}/.DS_Store": b"\0\0\0\1Bud1",
        f"{W}/._.DS_Store": b"\0\5\x16\7",
        f"{W}/CHANGES": b"1.0.0 - 2025-11-01\n    - Initial release\n",
        f"{W}/README": b"# madi@700 BIDS dataset\n",
        f"{W}/dataset_description.json": js(
            {
                "Name": "madi@700",
                "BIDSVersion": "1.10.0",
                "License": "CC BY-SA 4.0",
            }
        ),
        f"{W}/participants.json": js(MADI_JSON),
        f"{W}/participants.tsv": MADI_TSV,
    }
    for sub in ("m01", "m02"):
        a = f"{W}/sub-{sub}"
        out.update(
            {
                f"{a}/.DS_Store": b"\0\0\0\1Bud1",
                f"{a}/anat/._sub-{sub}_T1w.json": b"\0\5\x16\7",
                f"{a}/anat/sub-{sub}_T1w.json": js(
                    {
                        "Manufacturer": "Siemens",
                        "RepetitionTime": 2.0,
                        "EchoTime": 0.00232,
                        "InversionTime": 1.0,
                    }
                ),
                f"{a}/anat/sub-{sub}_T1w.nii.gz": nii_bytes(),
                f"{a}/anat/sub-{sub}_T2w.json": js(
                    {"RepetitionTime": 3.2, "EchoTime": 0.384}
                ),
                f"{a}/anat/sub-{sub}_T2w.nii.gz": nii_bytes(),
                f"{a}/dwi/sub-{sub}_dir-AP_dwi.json": js(
                    {
                        "RepetitionTime": 0.7,
                        "EchoTime": 0.064,
                        "PhaseEncodingDirection": "j-",
                        "TotalReadoutTime": 0.05,
                    }
                ),
                f"{a}/dwi/sub-{sub}_dir-AP_dwi.nii.gz": nii_bytes(
                    (2, 2, 2, 3)
                ),
                f"{a}/dwi/sub-{sub}_dir-AP_dwi.bval": b"0 1000 1000\n",
                f"{a}/dwi/sub-{sub}_dir-AP_dwi.bvec": b"0 1 0\n0 0 1\n0 0 0\n",
                f"{a}/fmap/sub-{sub}_dir-PA_epi.json": js(
                    {"PhaseEncodingDirection": "j", "TotalReadoutTime": 0.05}
                ),
                f"{a}/fmap/sub-{sub}_dir-PA_epi.nii.gz": nii_bytes(),
            }
        )
    out.update(
        {
            f"{d}/._versaflow": b"\0\5\x16\7",
            f"{d}/brain_extraction/dataset_description.json": js(
                {
                    "Name": "madi@700 brain extraction",
                    "BIDSVersion": "1.10.0",
                    "DatasetType": "derivative",
                }
            ),
            f"{be}.json": js(
                {
                    "Type": "Brain",
                    "Sources": ["bids:raw:sub-m01/anat/sub-m01_T1w.nii.gz"],
                }
            ),
            f"{be}.nii.gz": nii_bytes(),
            f"{d}/versaflow/dataset_description.json": js({"Name": "x"}),
            f"{v}/anat/sub-m01_T1w.json": js(
                {"Sources": ["bids:raw:sub-m01/anat/sub-m01_T1w.nii.gz"]}
            ),
            f"{v}/anat/sub-m01_T1w.nii.gz": nii_bytes(),
            f"{v}/anat/sub-m01_desc-brain_mask.json": js(
                {
                    "Type": "Brain",
                    "Sources": [
                        "bids:brainextraction:sub-m01/anat/sub-m01_T1w_space-orig_"
                        "desc-brain_mask.nii.gz"
                    ],
                }
            ),
            f"{v}/anat/sub-m01_desc-brain_mask.nii.gz": nii_bytes(),
            # (a file of a macaque template space, without a sidecar)
            f"{v}/anat/sub-m01_space-NMTv2_desc-brain_mask.nii.gz": nii_bytes(),  # noqa: E501
            f"{v}/dwi/sub-m01_dwi.nii.gz": nii_bytes((2, 2, 2, 3)),
            f"{v}/dwi/sub-m01_dwi.bval": b"0 1000 1000\n",
            f"{v}/dwi/sub-m01_dwi.bvec": b"0 1 0\n0 0 1\n0 0 0\n",
            f"{v}/dwi/sub-m01_b0.nii.gz": nii_bytes(),
            f"{v}/dti/sub-m01_fa.nii.gz": nii_bytes(),
            f"{v}/tracking/sub-m01_local.trk": b"TRACK\0",
            f"{v}/transformations/nmt/sub-m01_linear.mat": b"\0\1",
            f"{t}/dataset_description.json": js({"Name": "madi@700-template"}),
            f"{t}/anat/madi@700_T1w.json": js(
                {"Sources": ["bids:versaflow:sub-m01/anat/sub-m01_T1w.nii.gz"]}
            ),
            f"{t}/anat/madi@700_T1w.nii.gz": nii_bytes(),
            f"{t}/atlases/madi@700_D99.nii.gz": nii_bytes(),
            f"{t}/atlases/madi@700_desc-variance_D99.nii.gz": nii_bytes(),
            f"{t}/segmentation/madi@700_label-csf_mask.json": js(
                {
                    "Sources": [
                        "bids:versaflow:sub-m01/segmentation/sub-m01_seg-NMTv2asym_"
                        "label-csf_mask.nii.gz"
                    ]
                }
            ),
            f"{t}/segmentation/madi@700_label-csf_mask.nii.gz": nii_bytes(),
            f"{t}/dti/madi@700_fa.nii.gz": nii_bytes(),
        }
    )
    return out


def make_madi_source(root: Path, members: dict | None = None) -> Path:
    """`PRIME-DE/madi700/sourcedata/`: the archive, the page table"""
    src = Path(root) / "sourcedata"
    make_tar(src / MADI.archives[0], members or madi_members())
    (src / "phenotype").mkdir(parents=True, exist_ok=True)
    for table in MADI.phenotypes:
        (src / "phenotype" / table.file).write_bytes(
            (PAGES / table.file).read_bytes()
        )
    return Path(root)


def roast(tmp_path, site, make, layout="flat", **kwargs):
    """Roast a synthetic archive of a collection (no error)"""
    root = tmp_path / "PRIME-DE" / site
    init_layout(root, layout)
    make(root)
    report = roaster.python_roast(site)(root, display=False, **kwargs)
    assert not report.errors, report.errors
    return root, report


def files(folder: Path) -> set[str]:
    """Files below a folder, relative to it"""
    return {
        p.relative_to(folder).as_posix()
        for p in folder.rglob("*")
        if p.is_file()
    }


def load(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


# ----------------------------------------------------------------------
#   MADI@700: declaration
# ----------------------------------------------------------------------


def test_madi700_declaration():
    """bordeaux24.tar.gz under `MADI@700/`, the archive's licence (CC
    BY-SA 4.0, the page's CC BY 4.0 named), its own table, three
    derivatives, `derivatives` a key off by default"""
    assert MADI.archives == ("bordeaux24.tar.gz",)
    assert MADI.wrapper == "MADI@700" and MADI.participants == "archive"
    assert MADI.licence == "CC-BY-SA-4.0" and not MADI.mixed
    short, url, terms = MADI.licence_info()
    assert short == "CC BY-SA 4.0" and "by-sa/4.0" in url
    assert "CC BY 4.0" in terms and "CC BY 4.0" in MADI.readme()
    assert MADI.description()["License"] == "CC-BY-SA-4.0"
    assert [d.output for d in MADI.derivatives] == [
        "brain_extraction",
        "versaflow",
        "madi700-template",
    ]
    assert "## Derivatives" in MADI.readme()
    ds = catalog.load("prime-madi700")
    spec = ds.keys_for("roast")
    assert DERIVATIVES in spec.all_choices()
    assert DERIVATIVES not in spec.default and spec.off == (DERIVATIVES,)
    assert spec.effective() == ((), (DERIVATIVES,))
    assert spec.effective(["derivatives"]) == (("derivatives",), ())
    assert "--keys derivatives" in ds.describe("roast")
    # (no other collection has the key)
    assert (
        DERIVATIVES
        not in catalog.load("prime-ecnu").keys_for("roast").all_choices()
    )


def test_madi700_info(capsys):
    bx("prime-madi700", "info")
    out = capsys.readouterr().out
    assert "license: CC-BY-SA-4.0" in out
    assert (
        "derivatives (--keys derivatives): brain_extraction, "
        "versaflow, madi700-template" in out
    )


def test_madi700_listing_and_junk():
    """The sampled members: junk dropped, top-level files kept for the
    tables, every image a BIDS name of its subject"""
    names = (DATA / "madi700.txt").read_text(encoding="utf-8").split()
    junk = [n for n in names if MADI.remap(tuple(n.split("/"))) is None]
    assert junk and all(
        any(p.startswith("._") or p == ".DS_Store" for p in n.split("/"))
        for n in junk
    )
    assert "._MADI@700" in junk and "MADI@700/.DS_Store" in junk
    assert MADI.remap(("MADI@700", "participants.tsv")) == "participants.tsv"
    assert (
        MADI.subject_of(("MADI@700", "sub-m07", "anat", "sub-m07_T1w.nii.gz"))
        == "m07"
    )


def test_madi700_derivative_names():
    """Every derivative member of the pre-release listing maps to its
    dataset; a renamed name is a BIDS name, the others are as they are
    and their folders (or files) are in the `.bidsignore`"""
    names = (
        (DATA / "madi700-derivatives.txt").read_text(encoding="utf-8").split()
    )
    seen = {d.output: set() for d in MADI.derivatives}
    for name in names:
        found = MADI.remap_derivative(tuple(name.split("/")))
        assert found is not None, name
        derivative, rel = found
        seen[derivative.output].add(rel)
        if "/" not in rel:
            assert rel == "dataset_description.json"
            continue
        ignored = any(
            fnmatch.fnmatch(rel, p) or fnmatch.fnmatch(rel, f"{p}/*")
            for p in derivative.bidsignore
        )
        if not ignored:
            assert roaster.bids_labels(rel) or rel.startswith("tpl-"), rel
            assert "@" not in rel and "_T1w_space" not in rel, rel
    be = seen["brain_extraction"]
    assert "sub-m01/anat/sub-m01_space-orig_desc-brain_mask.nii.gz" in be
    tpl = seen["madi700-template"]
    assert {
        "tpl-MADI700/anat/tpl-MADI700_T1w.nii.gz",
        "tpl-MADI700/anat/tpl-MADI700_atlas-D99_dseg.nii.gz",
        "tpl-MADI700/anat/tpl-MADI700_atlas-INIA19_dseg.nii.gz",
        "tpl-MADI700/anat/tpl-MADI700_label-csf_mask.nii.gz",
        "tpl-MADI700/anat/tpl-MADI700_desc-brain_mask.nii.gz",
        "tpl-MADI700/atlases/madi700_desc-variance_D99.nii.gz",
        "tpl-MADI700/segmentation/madi700_desc-variance_label-csf_mask.nii.gz",
        "tpl-MADI700/dti/madi700_fa.nii.gz",
    } <= tpl
    assert not any("@" in rel for rel in tpl)


def test_spatial_references_and_uris():
    """`SpatialReference` of the non-standard spaces (`{sub}` filled; a
    standard or unknown space: none); `bids:` URIs of the archive's
    links follow the renames, others as they are"""
    ref = MADI.spatial_reference
    assert (
        ref("sub-m01/anat/sub-m01_space-orig_desc-brain_mask.nii.gz")
        == "bids:raw:sub-m01/anat/sub-m01_T1w.nii.gz"
    )
    assert ref(
        "sub-m01/anat/sub-m01_space-NMTv2_desc-brain_mask.nii.gz"
    ).startswith("https://")
    assert (
        ref("sub-m01/anat/sub-m01_space-MNI152NLin2009cAsym_mask.nii.gz")
        is None
    )
    assert ref("sub-m01/anat/sub-m01_desc-brain_mask.nii.gz") is None
    assert ref("anat/space-orig_mask.nii.gz") is None  # (no subject)
    rewrite = MADI.rewrite_uri
    assert (
        rewrite(
            "bids:brainextraction:sub-m01/anat/sub-m01_T1w_space-"
            "orig_desc-brain_mask.nii.gz"
        )
        == "bids:brain_extraction:sub-m01/anat/sub-m01_space-orig_desc-"
        "brain_mask.nii.gz"
    )
    assert rewrite(
        [
            "bids:madi@700-template:anat/madi@700_T1w.nii.gz",
            "bids:raw:sub-m01/anat/sub-m01_T1w.nii.gz",
            3,
        ]
    ) == [
        "bids:madi700-template:tpl-MADI700/anat/tpl-MADI700_T1w.nii.gz",
        "bids:raw:sub-m01/anat/sub-m01_T1w.nii.gz",
        3,
    ]
    assert (
        rewrite("bids:other:x_T1w_space-orig_desc-brain_mask.nii")
        == "bids:other:x_T1w_space-orig_desc-brain_mask.nii"
    )


def test_derivative_fields_and_renames():
    """`fields` by pattern (the later win), renames in order"""
    d = Derivative(
        "a@b",
        "A",
        renames=((r"^x/", "y/"), (r"y/", "z/")),
        fields=(
            (r"_mask\.", {"Type": "Brain", "A": 1}),
            (r"desc-brain", {"A": 2}),
        ),
    )
    assert d.output == "a@b" and d.dataset_link == "a@b"
    assert d.rename("x/sub-1_mask.nii.gz") == "z/sub-1_mask.nii.gz"
    assert d.extra_fields("sub-1_desc-brain_mask.nii.gz") == {
        "Type": "Brain",
        "A": 2,
    }
    assert d.extra_fields("sub-1_T1w.nii.gz") == {}


def test_derivative_declaration_checks():
    with pytest.raises(ValueError, match="folder name"):
        Derivative(folder="a/b", title="x")
    with pytest.raises(ValueError, match="folder name"):
        Derivative(folder="a", name="x:y", title="x")
    base = dict(
        site="x",
        title="X",
        page="x.html",
        archives=("x.tar.gz",),
        species="Macaca mulatta",
        licence="CC-BY-NC-SA-4.0",
        keys=("T1w",),
    )
    with pytest.raises(ValueError, match="two derivatives"):
        Collection(
            **base,
            derivatives=(Derivative("a", "A"), Derivative("b", "B", name="a")),
        )
    with pytest.raises(ValueError, match="spaces"):
        Collection(**base, spaces={"a-b": "x"})
    with pytest.raises(ValueError, match="label_species"):
        Collection(**base, label_species=r"(?P<label>\d+)")


# ----------------------------------------------------------------------
#   MADI@700: roast
# ----------------------------------------------------------------------

#: The raw dataset of the synthetic archive
MADI_RAW = META | {
    f"sub-{s}/{f}"
    for s in ("m01", "m02")
    for f in (
        f"anat/sub-{s}_T1w.nii.gz",
        f"anat/sub-{s}_T1w.json",
        f"anat/sub-{s}_T2w.nii.gz",
        f"anat/sub-{s}_T2w.json",
        f"dwi/sub-{s}_dir-AP_dwi.nii.gz",
        f"dwi/sub-{s}_dir-AP_dwi.json",
        f"dwi/sub-{s}_dir-AP_dwi.bval",
        f"dwi/sub-{s}_dir-AP_dwi.bvec",
        f"fmap/sub-{s}_dir-PA_epi.nii.gz",
        f"fmap/sub-{s}_dir-PA_epi.json",
    )
}
#: Its derivatives (`--keys derivatives`)
MADI_DERIVATIVES = {
    "brain_extraction": {
        "README",
        "dataset_description.json",
        "sub-m01/anat/sub-m01_space-orig_desc-brain_mask.json",
        "sub-m01/anat/sub-m01_space-orig_desc-brain_mask.nii.gz",
    },
    "versaflow": {
        "README",
        "dataset_description.json",
        ".bidsignore",
        "sub-m01/anat/sub-m01_T1w.json",
        "sub-m01/anat/sub-m01_T1w.nii.gz",
        "sub-m01/anat/sub-m01_desc-brain_mask.json",
        "sub-m01/anat/sub-m01_desc-brain_mask.nii.gz",
        "sub-m01/anat/sub-m01_space-NMTv2_desc-brain_mask.nii.gz",
        "sub-m01/anat/sub-m01_space-NMTv2_desc-brain_mask.json",
        "sub-m01/dwi/sub-m01_dwi.nii.gz",
        "sub-m01/dwi/sub-m01_dwi.bval",
        "sub-m01/dwi/sub-m01_dwi.bvec",
        "sub-m01/dwi/sub-m01_b0.nii.gz",
        "sub-m01/dti/sub-m01_fa.nii.gz",
        "sub-m01/tracking/sub-m01_local.trk",
        "sub-m01/transformations/nmt/sub-m01_linear.mat",
    },
    "madi700-template": {
        "README",
        "dataset_description.json",
        ".bidsignore",
        "tpl-MADI700/anat/tpl-MADI700_T1w.json",
        "tpl-MADI700/anat/tpl-MADI700_T1w.nii.gz",
        "tpl-MADI700/anat/tpl-MADI700_atlas-D99_dseg.nii.gz",
        "tpl-MADI700/atlases/madi700_desc-variance_D99.nii.gz",
        "tpl-MADI700/anat/tpl-MADI700_label-csf_mask.json",
        "tpl-MADI700/anat/tpl-MADI700_label-csf_mask.nii.gz",
        "tpl-MADI700/dti/madi700_fa.nii.gz",
    },
}


@pytest.mark.parametrize("layout", ["flat", "study"])
def test_roast_madi700(tmp_path, layout):
    """Default keys: the raw dataset without the junk, the wrapper or the
    archive's top-level files; the archive's participants table (species
    normalised, its columns and dictionary); no derivatives"""
    root, report = roast(tmp_path, "madi700", make_madi_source, layout)
    assert raw_tree(root) == MADI_RAW
    lay = layout_of(root)
    assert not (root / "derivatives").is_dir() or not files(
        root / "derivatives"
    )
    assert not any(
        "DS_Store" in p or "/._" in p or p.startswith("._")
        for p in files(root)
    )
    assert read_tsv(lay.raw / "participants.tsv") == [
        ["participant_id", "species", "sex", "age-anat", "age-dwi", "weight"],
        ["sub-m01", "Macaca fascicularis", "M", "23", "22.5", "11.5"],
        ["sub-m02", "Macaca fascicularis", "M", "22.2", "21.7", "10.3"],
    ]
    sidecar = load(lay.raw / "participants.json")
    assert sidecar["age-anat"] == MADI_JSON["age-anat"]
    assert "species" in sidecar
    desc = load(lay.raw / "dataset_description.json")
    assert desc["License"] == "CC-BY-SA-4.0"
    assert desc["Name"] == "PRIME-DE: MADI@700 (University of Bordeaux)"
    # (the derivatives are known: no note that members were skipped)
    assert not [m for _, _, m in report.notes if "skipped" in m]


def test_roast_madi700_derivatives(tmp_path):
    """`--keys derivatives`: each derivative of the archive in its
    dataset (renamed; curated description, README, `.bidsignore`), the
    `SpatialReference` of its non-standard spaces, `bids:` URIs that
    follow the renames; the raw dataset untouched"""
    root, _ = roast(
        tmp_path, "madi700", make_madi_source, keys=["derivatives"]
    )
    assert raw_tree(root) == set()
    drv = root / "derivatives"
    assert {p.name for p in drv.iterdir()} == set(MADI_DERIVATIVES)
    for name, expected in MADI_DERIVATIVES.items():
        assert files(drv / name) == expected, name
    be = drv / "brain_extraction"
    desc = load(be / "dataset_description.json")
    assert desc["DatasetType"] == "derivative"
    assert desc["License"] == "CC-BY-SA-4.0"
    assert desc["DatasetLinks"] == {
        "raw": "../..",
        "versaflow": "../versaflow",
        "madi700-template": "../madi700-template",
    }
    assert desc["GeneratedBy"][0]["Name"] == "deepbet"
    assert load(
        be / "sub-m01/anat/sub-m01_space-orig_desc-brain_mask.json"
    ) == {
        "Type": "Brain",
        "Sources": ["bids:raw:sub-m01/anat/sub-m01_T1w.nii.gz"],
        "SpatialReference": "bids:raw:sub-m01/anat/sub-m01_T1w.nii.gz",
    }
    v = drv / "versaflow" / "sub-m01" / "anat"
    assert load(v / "sub-m01_desc-brain_mask.json")["Sources"] == [
        "bids:brain_extraction:sub-m01/anat/sub-m01_space-orig_desc-brain_"
        "mask.nii.gz"
    ]
    assert load(v / "sub-m01_space-NMTv2_desc-brain_mask.json") == {
        "SpatialReference": MADI.spaces["NMTv2"]
    }
    assert "SpatialReference" not in load(v / "sub-m01_T1w.json")
    ignore = (drv / "versaflow" / ".bidsignore").read_text(encoding="utf-8")
    assert "sub-*/dti\n" in ignore and "sub-*/anat/*_T1w.*\n" in ignore
    t = drv / "madi700-template"
    assert load(t / "tpl-MADI700/anat/tpl-MADI700_T1w.json") == {
        "Sources": ["bids:versaflow:sub-m01/anat/sub-m01_T1w.nii.gz"]
    }
    assert "(`derivatives/madi@700-template/` in the archive)" not in (
        t / "README"
    ).read_text(encoding="utf-8")
    assert "--keys derivatives" in (t / "README").read_text(encoding="utf-8")


def test_roast_madi700_derivatives_study_and_sub(tmp_path):
    """Study layout: `DatasetLinks` to `rawbids/`; `--sub m02` keeps the
    files of no subject (the template) and none of `m01`"""
    root, _ = roast(
        tmp_path,
        "madi700",
        make_madi_source,
        "study",
        keys=["meta", "T1w", "derivatives"],
        sub=["m02"],
    )
    assert raw_tree(root) == {
        "README",
        "dataset_description.json",
        "participants.json",
        "participants.tsv",
        "sub-m02/anat/sub-m02_T1w.nii.gz",
        "sub-m02/anat/sub-m02_T1w.json",
    }
    drv = root / "derivatives"
    assert (
        load(drv / "versaflow" / "dataset_description.json")["DatasetLinks"][
            "raw"
        ]
        == "../../rawbids"
    )
    assert not any("m01" in p for p in files(drv / "versaflow"))
    assert "tpl-MADI700/anat/tpl-MADI700_T1w.nii.gz" in files(
        drv / "madi700-template"
    )


def test_roast_madi700_other_derivatives_skipped(tmp_path):
    """A folder of `derivatives/` that the collection does not declare is
    skipped with a note (as other members outside the subject folders)"""
    members = {
        **madi_members(),
        f"{W}/derivatives/other/sub-m01/anat/x.nii.gz": nii_bytes(),
    }
    root, report = roast(
        tmp_path,
        "madi700",
        lambda r: make_madi_source(r, members),
        keys=["derivatives"],
    )
    assert not (root / "derivatives" / "other").exists()
    assert any(
        "outside the subject folders" in m and "other" in m
        for _, _, m in report.notes
    )


def test_umbrella_madi700_derivatives(tmp_path):
    """`bx prime --site MADI@700`: no derivatives by default; `--keys
    derivatives` gives them in the site's folder (the sites layout), and
    the umbrella's keys keep it off by default"""
    top = tmp_path / "PRIME-DE"
    init_layout(top / "madi700", "flat")
    make_madi_source(top / "madi700")
    spec = PrimeUmbrella().keys_for("roast")
    assert DERIVATIVES in spec.all_choices() and DERIVATIVES in spec.off
    assert spec.effective()[0] == ()
    bx("prime", "roast", "--out", top, "--site", "MADI@700")
    assert not (top / "madi700" / "derivatives").exists()
    assert (
        top / "madi700" / "sub-m01" / "anat" / "sub-m01_T1w.nii.gz"
    ).is_file()
    bx(
        "prime",
        "roast",
        "--out",
        top,
        "--site",
        "madi700",
        "--keys",
        "derivatives",
    )
    assert (
        files(top / "madi700" / "derivatives" / "versaflow")
        == MADI_DERIVATIVES["versaflow"]
    )
    rows = read_tsv(top / "participants.tsv")
    assert rows[0][:2] == ["participant_id", "site"] and len(rows) == 3


# ----------------------------------------------------------------------
#   Utrecht: species from the subject labels
# ----------------------------------------------------------------------

#: Archive labels -> (BIDS label, species of the table)
UTRECHT_LABELS = {
    # (its INDI label taken by the first in sorted order, Gorilla: it
    # keeps the archive's label)
    "032224PanTroglodytesTroglodytes": (
        "032224PanTroglodytesTroglodytes",
        "Pan troglodytes troglodytes",
    ),
    "032230MacacaMulatta": ("032230", "Macaca mulatta"),
    "032224GorillaGorillaGorilla": ("032224", "Gorilla gorilla gorilla"),
    # (no species in its label)
    "032240": ("032240", "n/a"),
    # (a species the page does not list: kept, with a note)
    "032250HomoSapiens": ("032250", "Homo sapiens"),
}


def utrecht_members(labels=UTRECHT_LABELS) -> dict:
    out = {}
    for label in labels:
        anat = f"site-utrecht/sub-{label}/ses-001/anat/sub-{label}_ses-001"
        out[f"{anat}_acq-TR30_T1w.nii.gz"] = nii_bytes()
    out["site-utrecht/dataset_description.json"] = js({"Name": "utrecht"})
    return out


def make_utrecht_source(root: Path, labels=UTRECHT_LABELS) -> Path:
    make_tar(
        Path(root) / "sourcedata" / UTRECHT.archives[0],
        utrecht_members(labels),
    )
    return Path(root)


def test_utrecht_declaration():
    """40 species (those of the page), `NINPBBUtrecht` an alias, labels
    split into an INDI label and a species"""
    assert UTRECHT.archives == ("utrecht.tar.gz",)
    assert "NINPBBUtrecht" in UTRECHT.aliases
    assert UTRECHT.mixed and len(UTRECHT.species_names) == 40
    assert len(set(UTRECHT.species_names)) == 40
    split = UTRECHT.split_label
    assert split("032224PanTroglodytesTroglodytes") == (
        "032224",
        "Pan troglodytes troglodytes",
    )
    assert split("032230macacamulatta") == ("032230macacamulatta", None)
    assert split("032240") == ("032240", None)
    assert split("32224PanPaniscus") == ("32224PanPaniscus", None)
    # (the declared spelling wins, whatever the case of the label)
    assert split("032299CebusApella") == ("032299", "Cebus apella")
    name = tuple(next(iter(utrecht_members())).split("/"))
    assert UTRECHT.archive_label(name) == "032224PanTroglodytesTroglodytes"
    assert UTRECHT.subject_of(name) == "032224"
    assert (
        UTRECHT.remap(name)
        == "sub-032224/ses-001/anat/sub-032224_ses-001_acq-TR30_T1w.nii.gz"
    )
    assert UTRECHT.remap(name, relabel=False).startswith(
        "sub-032224PanTroglodytesTroglodytes/"
    )
    # (other collections: labels as they are)
    assert COLLECTIONS["ecnu"].split_label("032209") == ("032209", None)


@pytest.mark.requires_prime_data
def test_utrecht_bundled_table():
    """The bundled table of the sampled subject, its species from its
    label (`make_prime_phenotypes.py --listing`)"""
    rows = phenotype.read_bundled(UTRECHT.fallback, phenotype.header(UTRECHT))
    assert [(r["participant_id"], r["species"]) for r in rows] == [
        ("sub-032224", "Pan troglodytes troglodytes")
    ]


def test_roast_utrecht(tmp_path):
    """Each subject with its INDI label (unique: a second subject of one
    INDI label keeps the archive's), its species from its label in
    `participants.tsv`; notes for the kept label, the species not listed
    and the label without one"""
    root, report = roast(tmp_path, "utrecht", make_utrecht_source)
    assert raw_tree(root) == META | {
        f"sub-{b}/ses-001/anat/sub-{b}_ses-001_acq-TR30_T1w.nii.gz"
        for b, _ in UTRECHT_LABELS.values()
    }
    header, *rows = read_tsv(root / "participants.tsv")
    assert header[:2] == ["participant_id", "species"]
    assert sorted(tuple(r[:2]) for r in rows) == sorted(
        (f"sub-{b}", s) for b, s in UTRECHT_LABELS.values()
    )
    staged = (
        root
        / "sourcedata"
        / roaster.STAGED
        / "utrecht.tar.gz"
        / roaster.LABELS
    ).read_text(encoding="utf-8")
    assert (
        "032224PanTroglodytesTroglodytes\tsub-032224PanTroglodytes"
        "Troglodytes\tPan troglodytes troglodytes\n" in staged
    )
    notes = sorted(m for _, _, m in report.notes)
    assert any(
        "keep the archive's label, e.g. "
        "sub-032224PanTroglodytesTroglodytes" in m
        for m in notes
    ), notes
    assert any("does not list" in m and "Homo sapiens" in m for m in notes)
    assert any("species unknown for 1 subject" in m for m in notes)
    sidecar = load(root / "participants.json")
    assert "subject label of the archive" in sidecar["species"]["Description"]


def test_roast_utrecht_sub_and_meta(tmp_path):
    """`--sub 32230` (zero-padded, the INDI label) roasts that subject;
    a later `--keys meta` roast keeps its species (the staged map)"""
    root, _ = roast(tmp_path, "utrecht", make_utrecht_source, sub=[32230])
    assert {p.split("/")[0] for p in raw_tree(root) if "/" in p} == {
        "sub-032230"
    }
    report = roaster.python_roast("utrecht")(
        root, display=False, keys=["meta"]
    )
    assert not report.errors
    rows = {r[0]: r[1] for r in read_tsv(root / "participants.tsv")[1:]}
    assert rows["sub-032230"] == "Macaca mulatta"


def test_umbrella_utrecht(tmp_path, monkeypatch):
    """`bx prime roast --site NINPBBUtrecht`: the merged participants
    table has the species of each subject (its label)"""
    top = tmp_path / "PRIME-DE"
    init_layout(top / "utrecht", "flat")
    labels = dict(list(UTRECHT_LABELS.items())[:2])
    make_utrecht_source(top / "utrecht", labels)
    bx("prime", "roast", "--out", top, "--site", "NINPBBUtrecht")
    header, *rows = read_tsv(top / "participants.tsv")
    got = sorted(
        (r[0], r[header.index("site")], r[header.index("species")])
        for r in rows
    )
    assert got == [
        ("sub-032224", "utrecht", "Pan troglodytes troglodytes"),
        ("sub-032230", "utrecht", "Macaca mulatta"),
    ]
    assert "| utrecht | NIN Primate Brain Bank / Utrecht University | " in (
        top / "README"
    ).read_text(encoding="utf-8")


def test_utrecht_without_label_species(tmp_path, monkeypatch):
    """The same archive declared without `label_species`: labels as they
    are, species `n/a` (the mixed-species note); no map staged"""
    monkeypatch.setitem(
        COLLECTIONS,
        "utrecht",
        dataclasses.replace(UTRECHT, label_species="", column_notes={}),
    )
    labels = dict(list(UTRECHT_LABELS.items())[:1])
    root, report = roast(
        tmp_path, "utrecht", lambda r: make_utrecht_source(r, labels)
    )
    assert "sub-032224PanTroglodytesTroglodytes" in {
        p.split("/")[0] for p in raw_tree(root)
    }
    assert not (root / "sourcedata" / roaster.STAGED).exists()


# ----------------------------------------------------------------------
#   Review of #62
# ----------------------------------------------------------------------


def index_of(name: str, data: bytes) -> ArchiveIndex:
    """The archive index of a tarball (its members, sizes, offsets)"""
    with tarfile.open(fileobj=io.BytesIO(data)) as tar:
        members = [(m.name, m.size, m.offset) for m in tar if m.isfile()]
    return ArchiveIndex(
        name, len(data), members, built={"date": "2026-11-29", "by": "test"}
    )


def bundle(tmp_path, monkeypatch, path: Path) -> None:
    """A bundled index of a local archive (its name and size match)"""
    folder = tmp_path / "index"
    index_of(path.name, path.read_bytes()).dump(folder)
    monkeypatch.setattr(PrimeDataset, "index_folder", lambda self: folder)


#: A species label listed before the bare label of its number
CLASH = {
    "032224PanTroglodytesTroglodytes": (
        "032224PanTroglodytesTroglodytes",
        "Pan troglodytes troglodytes",
    ),
    "032224": ("032224", "n/a"),
    "032230MacacaMulatta": ("032230", "Macaca mulatta"),
}


@pytest.mark.parametrize("order", [1, -1])
def test_labels_unique_whatever_the_order(tmp_path, order):
    """A bare label wins its own number, whatever the order of the
    archive: the species label of that number keeps the archive's label
    (two animals are never merged in one folder)"""
    labels = dict(list(CLASH.items())[::order])
    names = [
        f"site-utrecht/sub-{label}/ses-001/anat/x.nii.gz" for label in labels
    ]
    mapping = UTRECHT.labels(names)
    assert {k: v[0] for k, v in mapping.items()} == {
        k: v[0] for k, v in CLASH.items()
    }
    assert len({v[0] for v in mapping.values()}) == len(mapping)
    root, report = roast(
        tmp_path, "utrecht", lambda r: make_utrecht_source(r, labels)
    )
    assert {p.split("/")[0] for p in raw_tree(root) if "/" in p} == {
        f"sub-{b}" for b, _ in CLASH.values()
    }
    rows = {r[0]: r[1] for r in read_tsv(root / "participants.tsv")[1:]}
    assert rows == {f"sub-{b}": s for b, s in CLASH.values()}
    assert any(
        "sub-032224PanTroglodytesTroglodytes" in m for _, _, m in report.notes
    )


def test_labels_two_species_of_one_number():
    """Two species labels of one number: the first in sorted order takes
    it, the other keeps the archive's label"""
    mapping = UTRECHT.labels(
        [
            "site-utrecht/sub-032224PanPaniscus/a",
            "site-utrecht/sub-032224GorillaGorillaGorilla/a",
        ]
    )
    assert mapping == {
        "032224GorillaGorillaGorilla": ("032224", "Gorilla gorilla gorilla"),
        "032224PanPaniscus": ("032224PanPaniscus", "Pan paniscus"),
    }


def test_labels_agree_index_roast_table_docs(tmp_path, monkeypatch):
    """One mapping (`Collection.labels`) for the archive index
    (`index_subject`), the roaster (its listing: the index here), the
    bundled table (`make_prime_phenotypes --listing`) and the docs"""
    root = make_utrecht_source(tmp_path / "utrecht", CLASH)
    archive = root / "sourcedata" / UTRECHT.archives[0]
    bundle(tmp_path, monkeypatch, archive)
    ds = catalog.load("prime-utrecht")
    index = ds.archive_indexes().get(archive.name)
    seen = set(ds.archive_indexes().subjects_of(index)) - {None}
    assert seen == {b for b, _ in CLASH.values()}
    listing = tmp_path / "utrecht.txt"
    listing.write_text(
        "\n".join(m.path for m in index.members), encoding="utf-8"
    )
    table = script.from_listing(UTRECHT, listing)
    assert sorted(
        line.split("\t")[:2] for line in table.splitlines()[1:]
    ) == sorted([f"sub-{b}", s] for b, s in CLASH.values())
    monkeypatch.setattr(docs_script, "LISTINGS", tmp_path)
    found = docs_script.patterns(UTRECHT)
    assert found == {
        "T1w": [
            "sub-<label>/ses-<label>/anat/sub-<label>_ses-<label>_acq-TR30_"
            "T1w.nii.gz"
        ]
    }
    init_layout(root, "flat")
    report = roaster.python_roast("utrecht")(root, display=False)
    assert not report.errors
    assert {p.split("/")[0] for p in raw_tree(root) if "/" in p} == {
        f"sub-{b}" for b in seen
    }


def test_index_of_derivatives(tmp_path, monkeypatch):
    """The members of the derivatives are of their subject in an archive
    index; those of no subject (templates, descriptions) are needed by a
    harvest of `raw` (the archives of a roast of `derivatives`), so that
    `--sub` keeps them"""
    root = make_madi_source(tmp_path / "madi700")
    archive = root / "sourcedata" / MADI.archives[0]
    bundle(tmp_path, monkeypatch, archive)
    ds = catalog.load("prime-madi700")
    indexes = ds.archive_indexes()
    index = indexes.get(archive.name)
    by_subject = indexes.subjects_of(index)
    m01 = {m.path for m in by_subject["m01"]}
    assert (
        "MADI@700/derivatives/versaflow/sub-m01/dti/sub-m01_fa.nii.gz" in m01
    )
    assert (
        "MADI@700/derivatives/brain_extraction/sub-m01/anat/sub-m01_"
        "T1w_space-orig_desc-brain_mask.nii.gz" in m01
    )
    none = {m.path for m in by_subject[None]}
    template = (
        "MADI@700/derivatives/madi@700-template/anat/madi@700_T1w.nii.gz"
    )
    assert template in none
    parts = tuple(template.split("/"))
    assert ds.index_needs(parts, archive.name, Wants(["raw"]))
    assert ds.index_needs(parts, archive.name, Wants(["derivatives"]))
    assert not ds.index_needs(parts, archive.name, Wants(["meta"]))
    assert not ds.index_needs(
        ("MADI@700", "README"), archive.name, Wants(["raw"])
    )
    kept = {
        m.path for m in index.select(ds.index_subject, Selection(sub=["m02"]))
    }
    assert template in kept and not kept & m01


def test_uris_of_the_sidecar_dataset_and_labels():
    """`bids::` is the dataset of the sidecar (its renames); subject
    labels that hold a species take their BIDS label in every URI (and
    `IntendedFor` paths)"""
    tpl = MADI.derivative("madi@700-template")
    assert (
        MADI.rewrite_uri("bids::anat/madi@700_T1w.nii.gz", tpl)
        == "bids::tpl-MADI700/anat/tpl-MADI700_T1w.nii.gz"
    )
    assert (
        MADI.rewrite_uri("bids::sub-m01/anat/sub-m01_T1w.nii.gz")
        == "bids::sub-m01/anat/sub-m01_T1w.nii.gz"
    )
    labels = UTRECHT.labels(
        [
            f"site-utrecht/sub-{x}/a"
            for x in ("032224PanPaniscus", "032224", "032230MacacaMulatta")
        ]
    )
    assert UTRECHT.rewrite_uri(
        [
            "bids:raw:sub-032230MacacaMulatta/anat/sub-032230MacacaMulatta_"
            "T1w.nii.gz",
            "bids::sub-032224PanPaniscus/anat/x.nii.gz",
            "ses-001/anat/sub-032230MacacaMulatta_ses-001_T1w.nii.gz",
        ],
        labels=labels,
    ) == [
        "bids:raw:sub-032230/anat/sub-032230_T1w.nii.gz",
        "bids::sub-032224PanPaniscus/anat/x.nii.gz",
        "ses-001/anat/sub-032230_ses-001_T1w.nii.gz",
    ]


def test_intended_for_relabelled(tmp_path):
    """`IntendedFor` of a raw sidecar follows the BIDS labels"""
    label = "032230MacacaMulatta"
    a = f"site-utrecht/sub-{label}/ses-001"
    members = {
        f"{a}/anat/sub-{label}_ses-001_acq-TR30_T1w.nii.gz": nii_bytes(),
        f"{a}/fmap/sub-{label}_ses-001_epi.nii.gz": nii_bytes(),
        f"{a}/fmap/sub-{label}_ses-001_epi.json": js(
            {
                "IntendedFor": f"bids::sub-{label}/ses-001/anat/sub-{label}_"
                f"ses-001_acq-TR30_T1w.nii.gz"
            }
        ),
    }
    monkey = dataclasses.replace(UTRECHT, keys=("T1w", "fmap"))
    COLLECTIONS["utrecht"] = monkey
    try:

        def make(r):
            make_tar(r / "sourcedata" / UTRECHT.archives[0], members)

        root, _ = roast(tmp_path, "utrecht", make)
    finally:
        COLLECTIONS["utrecht"] = UTRECHT
    assert (
        load(root / "sub-032230/ses-001/fmap/sub-032230_ses-001_epi.json")[
            "IntendedFor"
        ]
        == "bids::sub-032230/ses-001/anat/sub-032230_ses-001_acq-TR30_T1w."
        "nii.gz"
    )


def test_derivative_names_unique():
    """A name (folder, output, link) of two derivatives, or `raw`, is
    refused"""
    base = dict(
        site="x",
        title="X",
        page="x.html",
        archives=("x.tar.gz",),
        species="Macaca mulatta",
        licence="CC-BY-NC-SA-4.0",
        keys=("T1w",),
    )
    with pytest.raises(ValueError, match="two derivatives of one name"):
        Collection(
            **base,
            derivatives=(
                Derivative("a", "A", link="b"),
                Derivative("b", "B", name="c"),
            ),
        )
    with pytest.raises(ValueError, match="named `raw`"):
        Collection(**base, derivatives=(Derivative("a", "A", link="raw"),))


def test_unlisted_species_note_of_this_roast(tmp_path):
    """The note of species that the page does not list names only those
    of subjects on disk (not of a subject that `--sub` leaves out)"""
    root, report = roast(tmp_path, "utrecht", make_utrecht_source, sub=[32230])
    assert not [m for _, _, m in report.notes if "does not list" in m]


@pytest.mark.requires_prime_data
def test_madi700_numbers_as_labels(tmp_path, capsys):
    """MADI@700's labels are not numbers: no width, a number given to
    `--sub` is an error that names a label of the collection"""
    assert MADI.width is None
    assert catalog.load("prime-madi700").labels(["sub-m01", "m02"]) == {
        "m01",
        "m02",
    }
    with pytest.raises(UsageError, match="like sub-m01"):
        catalog.load("prime-madi700").labels(["1"])
    with pytest.raises(UsageError, match="not numbers"):
        roaster.python_roast("madi700")(tmp_path, sub=[1])
