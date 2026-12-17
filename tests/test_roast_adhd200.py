"""ADHD-200 roast: metadata of the images that harvest named."""

import json

import nibabel as nib
import numpy as np
import pytest
from cli_utils import bx
from roast_utils import (
    LAYOUTS,
    init_layout,
    layout_of,
    raw_file,
    raw_tree,
    read_tsv,
)

from brainspresso.datasets.indi.adhd200 import roaster
from brainspresso.datasets.indi.adhd200.roaster import roast

SITES = {
    "0026001": "Brown",
    "0010001": "NYU",
    "0016041": "Pittsburgh",
    "0016002": "Pittsburgh",
}
T1W = {
    "Manufacturer": "Siemens",
    "MagneticFieldStrength": "3T",
    "EchoTime": "0.00325",
    "InversionTime": 0.11,
    "RepetitionTime": 2.53,
    "NumberofSlices": 6,
    "SliceThickness": 1.3,
    "FlipAngle": 7,
    "PhaseEncodingDirection": "j-",
    "PixelSpacing": "1.0x1.3",
}
BOLD = {
    "Manufacturer": "Siemens",
    "MagneticFieldStrength": "3T",
    "RepetitionTime": 1.5,
    "NumberOfSlices": 4,
    "EchoTime": 0.03,
    "SliceTiming": [0.0, 0.75, 0.375, 1.125],
    "SliceThickness": 4.0,
    "ParallelReductionFactorIn-plane": 2.0,
    "TaskName": "rest",
}
NAME = "sub-{0}/ses-1/{1}/sub-{0}_ses-1_{2}"


def image(shape, zooms):
    """A NIfTI image."""
    img = nib.Nifti1Image(np.zeros(shape, "int16"), np.eye(4))
    img.header.set_zooms(zooms)
    img.header.set_xyzt_units("mm", "sec")
    return img


def make_source(root, bids=True):
    """Write what harvest saves (`bids`: the images are in the dataset)."""
    src = root / "sourcedata"
    src.mkdir(parents=True, exist_ok=True)
    (src / "sub2site.json").write_text(json.dumps(SITES))
    for site, files in {
        "Brown": {"T1w.json": T1W, "task-rest_bold.json": BOLD},
        "NYU": {"T1w.json": T1W, "task-rest_bold.json": BOLD},
        "Pittsburgh": {
            "T1w.json": {**T1W, "EchoTime": "Shortest"},
            "task-rest_acq-1_bold.json": BOLD,
            "task-rest_acq-2_bold.json": {
                **BOLD,
                "RepetitionTime": 3.0,
                "NumberOfSlices": 8,
                "EchoTime": 0.029,
            },
        },
    }.items():
        folder = src / "RawDataBIDS" / site
        folder.mkdir(parents=True)
        for name, content in files.items():
            (folder / name).write_text(json.dumps(content))
    head = "participant_id\tgender\tage\thandedness\tdx\tmed_status"
    for site, row in {
        "Brown": "26001\tMale\t16.92\tRight\tN/A\tMedication Na´ve",
        "NYU": "10001\tFemale\t7.29\t1\tADHD-Combined\tN/A",
        "Pittsburgh": "16041\tMale\t17\tLeft\tTypically Developing "
        "Children\tNot Medication Naive\n16002\tMale\t-999\t"
        "Left\tADHD-Inattentive\tN/A",
    }.items():
        (src / "RawDataBIDS" / site / "participants.tsv").write_text(
            f"{head}\n{row}\n", encoding="latin-1"
        )
    (src / "NYU").mkdir()
    (src / "NYU" / "NYU_phenotypic.csv").write_text(
        '"ScanDir ID","Site","Gender","Age","Handedness","DX","ADHD Index",'
        '"IQ Measure","Full4 IQ","QC_Rest_1"\n'
        "10001,5,0,99,0.83,0,40,2,109,0\n"
    )
    raw = layout_of(root).raw if bids else src
    for sub in SITES:
        anat = (6, 5, 5) if sub != "0016002" else (7, 5, 5)
        tr = 3.0 if sub.startswith("0016") else 1.5
        slices = {"0016002": 8, "0010001": 5}.get(sub, 4)
        for kind, suffix, img in (
            ("anat", "T1w", image(anat, (1.33, 1, 1))),
            (
                "func",
                "task-rest_run-1_bold",
                image((3, 3, slices, 2), (3, 3, 4, tr)),
            ),
        ):
            path = raw / (NAME.format(sub, kind, suffix) + ".nii.gz")
            path.parent.mkdir(parents=True, exist_ok=True)
            nib.save(img, path)
    return root


@pytest.fixture(params=LAYOUTS)
def root(tmp_path, request):
    """A harvested ADHD-200."""
    root = tmp_path / "ADHD-200"
    init_layout(root, request.param)
    return make_source(root)


def sidecar(root, sub, kind, suffix):
    """Read a sidecar."""
    return json.loads(
        raw_file(root, NAME.format(sub, kind, suffix) + ".json").read_text()
    )


def expected():
    """Images and sidecars of every subject."""
    return {
        NAME.format(sub, kind, suffix) + ext
        for sub in SITES
        for kind, suffix in (("anat", "T1w"), ("func", "task-rest_run-1_bold"))
        for ext in (".nii.gz", ".json")
    }


def test_cli(root):
    """Every image gets a sidecar; the dataset files are written"""
    bx("adhd200", "roast", root.parent)
    assert {p for p in raw_tree(root) if p.startswith("sub-")} == expected()
    assert {
        "README",
        "dataset_description.json",
        "participants.json",
        "participants.tsv",
    } <= raw_tree(root)


@pytest.mark.parametrize("layout", LAYOUTS)
def test_images_in_sourcedata(tmp_path, layout):
    """`harvest --no-bids`: the images are copied too"""
    root = tmp_path / "ADHD-200"
    init_layout(root, layout)
    make_source(root, bids=False)
    report = roast(root, keys=["raw"], display=False)
    assert not report.errors, report.errors
    assert raw_tree(root) == expected()


def test_participants(root):
    """The BIDS tables, completed by the CSV files; scores of NYU"""
    report = roast(root, keys=["meta"], display=False)
    assert not report.errors, report.errors
    header, *rows = read_tsv(raw_file(root, "participants.tsv"))
    rows = {r[0]: dict(zip(header, r)) for r in rows}
    assert set(rows) == {f"sub-{sub}" for sub in SITES}
    nyu = rows["sub-0010001"]
    assert (nyu["site"], nyu["sex"], nyu["age"], nyu["group"]) == (
        "NYU",
        "F",
        "7.29",
        "ADHD-C",
    )
    assert (nyu["handedness"], nyu["handedness_score"]) == ("n/a", "1")
    assert (
        nyu["adhd_index"],
        nyu["iq_measure"],
        nyu["fiq4"],
        nyu["qc_rest_1"],
    ) == ("40", "WASI", "109", "questionable")
    brown = rows["sub-0026001"]
    assert (
        brown["handedness"],
        brown["group"],
        brown["medication_naive"],
    ) == ("R", "n/a", "Y")
    assert rows["sub-0016041"]["medication_naive"] == "N"
    assert rows["sub-0016002"]["age"] == "n/a"
    described = json.loads(raw_file(root, "participants.json").read_text())
    assert set(header) == {"participant_id", *described}


def test_sidecars(root):
    """Fields are converted to BIDS; those known to be wrong left out"""
    roast(root, display=False)
    t1 = sidecar(root, "0026001", "anat", "T1w")
    assert t1 == {
        "Manufacturer": "Siemens",
        "MagneticFieldStrength": 3.0,
        "SliceThickness": 1.3,
        "FlipAngle": 7.0,
        "EchoTime": 0.00325,
        "InversionTime": 0.11,
        "PhaseEncodingAxis": "j",
        "RepetitionTimePreparation": 2.53,
    }
    assert "InversionTime" not in sidecar(root, "0010001", "anat", "T1w")
    assert "EchoTime" not in sidecar(root, "0016041", "anat", "T1w")
    bold = sidecar(root, "0026001", "func", "task-rest_run-1_bold")
    assert bold["TaskName"] == "rest"
    assert bold["RepetitionTime"] == 1.5
    assert bold["SliceTiming"] == BOLD["SliceTiming"]
    assert bold["ParallelReductionFactorInPlane"] == 2.0


def test_protocol_of_the_image(root):
    """The protocol is that of the geometry of the image, if any"""
    roast(root, display=False)
    name = "task-rest_run-1_bold"
    # 8 slices and 3 s: the second protocol (its 4 timings do not fit)
    bold = sidecar(root, "0016002", "func", name)
    assert (bold["EchoTime"], bold["RepetitionTime"]) == (0.029, 3.0)
    assert "SliceTiming" not in bold
    # one slice more than the protocol
    assert "SliceTiming" not in sidecar(root, "0010001", "func", name)
    assert sidecar(root, "0010001", "func", name)["EchoTime"] == 0.03
    # an anatomical image of another protocol: the scanner only
    assert sidecar(root, "0016002", "anat", "T1w") == {
        "Manufacturer": "Siemens",
        "MagneticFieldStrength": 3.0,
    }


def test_wrong_header_tr(root):
    """sub-0016041: 3 s in its header, 1.5 s in the protocol it matches"""
    roast(root, display=False)
    bold = sidecar(root, "0016041", "func", "task-rest_run-1_bold")
    assert (bold["RepetitionTime"], bold["EchoTime"]) == (1.5, 0.03)


def test_selection(root):
    """`--keys` and `--sub`"""
    before = raw_tree(root)
    report = roast(root, keys=["T1w"], sub=[26001], display=False)
    assert not report.errors
    assert raw_tree(root) - before == {
        NAME.format("0026001", "anat", "T1w") + ".json"
    }


def test_missing_inputs(root):
    """What is missing is named, with the command that gets it"""
    for path in (root / "sourcedata" / "RawDataBIDS" / "Brown").iterdir():
        path.unlink()
    report = roast(root, keys=["raw"], sub=[26001], display=False)
    assert len(report.errors) == 2
    assert all("RawDataBIDS/Brown" in e[2] for e in report.errors)
    (root / "sourcedata" / "sub2site.json").unlink()
    report = roast(root, keys=["raw"], display=False)
    assert [e[1] for e in report.errors] == ["sub2site.json"]


@pytest.mark.parametrize(
    "value, out",
    [
        ("3T", 3.0),
        ("1.5T", 1.5),
        ("0.00325", 0.00325),
        (2, 2.0),
        ("Shortest", None),
        ("64x64", None),
        (None, None),
    ],
)
def test_number(value, out):
    """Numbers written as text"""
    assert roaster.number(value) == out


def test_freesurfer(root):
    """`freesurfer-5.3/<id>/`: converted to `derivatives/adhd200-freesurfer`,
    sourced from the first T1w of the subject"""
    fs = root / "sourcedata" / "freesurfer-5.3" / "0026001" / "mri"
    fs.mkdir(parents=True)
    img = nib.MGHImage(np.zeros((4, 4, 4), "float32"), np.eye(4))
    nib.save(img, fs / "norm.mgz")
    report = roast(root, keys=["fs"], display=False)
    assert not report.errors, report.errors
    drv = root / "derivatives" / "adhd200-freesurfer"
    out = {
        p.relative_to(drv).as_posix() for p in drv.rglob("*") if p.is_file()
    }
    assert "dataset_description.json" in out
    norm = "sub-0026001/anat/sub-0026001_desc-norm_T1w"
    assert {f"{norm}.nii.gz", f"{norm}.json"} <= out
    side = json.loads((drv / f"{norm}.json").read_text())
    assert side["SkullStripped"] is True
