"""CoRR roast: T1w, rest, DWI and the phenotype tables."""

import gzip
import io
import json
import tarfile

import nibabel as nib
import numpy as np
import pytest
from cli_utils import bx
from roast_utils import (
    LAYOUTS,
    init_layout,
    make_tar,
    raw_file,
    raw_tree,
    read_tsv,
)

from brainspresso.datasets.indi.corr import roaster
from brainspresso.datasets.indi.corr.roaster import roast

CSV = (
    "SUBID,SESSION,AGE_AT_SCAN_1,SEX,HANDEDNESS,RETEST_DESIGN,"
    "RETEST_DURATION,RETEST_UNITS,VISUAL_STIMULATION_CONDITION\n"
    "3001,Baseline,25.13,2,R,1,#,#,2\n"
    "3001,Retest_1,25.13,2,R,1,10,m,2\n"
    "3002,Baseline,23.96,1,#,3,#,#,4\n"
)
#: Voxels and TR of the resting-state protocol of BMB_1
BMB = (3.0, 3.0, 4.0, 2.3)
BVAL = b"0 1000 1000\n"
BVEC = b"0 1 0\n0 0 1\n0 0 0\n"


def image(shape, zooms=(3.0, 3.0, 3.0, 2.0)):
    """A compressed NIfTI image."""
    img = nib.Nifti1Image(np.zeros(shape, "int16"), np.eye(4))
    img.header.set_zooms(zooms[: len(shape)])
    img.header.set_xyzt_units("mm", "sec")
    return gzip.compress(img.to_bytes())


def make_source(root):
    """Harvested CoRR: two samples, NKI_TRT acquisitions, Utah_2."""
    src = root / "sourcedata"
    src.mkdir(parents=True)
    (src / "BMB_1_phenotypic_data.csv").write_text(CSV)
    (src / "nki_2_corr_phenodata.csv").write_text(
        "Subject ID,Age,Dominant Hand,Sex\nA00055693,8,L,2\n"
    )
    b = "0003001/session_1"
    make_tar(
        src / "BMB_1_0003001_0003042.tar.gz",
        {
            f"{b}/anat_1/anat.nii.gz": image((4, 4, 4), (1, 1, 1)),
            f"{b}/rest_1/rest.nii.gz": image((4, 4, 34, 3), BMB),
            f"{b}/rest_2/rest.nii.gz": image((4, 4, 34, 3), BMB),
            "0003002/session_1/rest_1/rest.nii.gz": image((4, 4, 34, 3), BMB),
        },
    )
    make_tar(
        src / "NKI_TRT_0021001.tar.gz",
        {
            "0021001/session_1/rest_645_1/rest.nii.gz": image(
                (4, 4, 4, 2), (3, 3, 3, 0.645)
            ),
            "0021001/session_1/dti_1/dti.nii.gz": image((4, 4, 4, 3)),
            "0021001/session_1/dti_1/dti.bval": BVAL,
            "0021001/session_1/dti_1/dti.bvec": BVEC,
            "0021001/session_1/checkerboard_645_1/checkerboard_645_1.nii.gz": image(  # noqa: E501
                (4, 4, 4, 2)
            ),
            "0021001/session_2/dti_1/dti.nii.gz": image((4, 4, 4, 4)),
            "0021001/session_2/dti_1/dti.bval": BVAL,
            "0021001/session_2/dti_1/dti.bvec": BVEC,
        },
    )
    make_tar(
        src / "Utah_2_0026017_part1.tar.gz",
        {
            "session_3/rest_1/rest.nii": gzip.decompress(image((4, 4, 4, 2))),
        },
    )
    make_tar(
        src / "UWM_0027259_0027273.tar.gz",
        {
            "0027259/session_2/rest_1/rest.nii.gz": image((4, 4, 4, 2)),
        },
    )
    return root


@pytest.fixture(params=LAYOUTS)
def root(tmp_path, request):
    """A harvested CoRR."""
    root = tmp_path / "CoRR"
    init_layout(root, request.param)
    return make_source(root)


def sidecar(root, name):
    """Read a sidecar."""
    return json.loads(raw_file(root, name).read_text())


def test_names(root):
    """Sessions, runs (only if several), acquisitions, Utah_2"""
    report = roast(root, keys=["raw"], json="no", display=False)
    assert [e[1] for e in report.errors] == [
        "sub-21001_ses-2_dwi.bvec",
        "sub-21001_ses-2_dwi.bval",
    ]
    assert {p for p in raw_tree(root) if p.startswith("sub-")} == {
        "sub-3001/ses-1/anat/sub-3001_ses-1_T1w.nii.gz",
        "sub-3001/ses-1/func/sub-3001_ses-1_task-rest_run-1_bold.nii.gz",
        "sub-3001/ses-1/func/sub-3001_ses-1_task-rest_run-2_bold.nii.gz",
        "sub-3002/ses-1/func/sub-3002_ses-1_task-rest_bold.nii.gz",
        "sub-21001/ses-1/func/sub-21001_ses-1_task-rest_acq-645_bold.nii.gz",
        "sub-21001/ses-1/func/"
        "sub-21001_ses-1_task-CHECKERBOARD_acq-645_bold.nii.gz",
        "sub-21001/ses-1/dwi/sub-21001_ses-1_dwi.nii.gz",
        "sub-21001/ses-1/dwi/sub-21001_ses-1_dwi.bval",
        "sub-21001/ses-1/dwi/sub-21001_ses-1_dwi.bvec",
        "sub-21001/ses-2/dwi/sub-21001_ses-2_dwi.nii.gz",
        "sub-26017/ses-3/func/sub-26017_ses-3_task-rest_bold.nii",
        "sub-27259/ses-2/func/sub-27259_ses-2_task-rest_bold.nii.gz",
    }


def test_sidecars(root):
    """Templates of the sample; checked against the image; no template:
    the task and the repetition time of the header"""
    report = roast(root, keys=["raw"], display=False)
    assert len(report.errors) == 2  # (table of ses-2)
    bold = sidecar(
        root, "sub-3001/ses-1/func/sub-3001_ses-1_task-rest_run-1_bold.json"
    )
    template = json.loads((roaster.TEMPLATES / "BMB/1/bold.json").read_text())
    assert bold == {"TaskName": "rest", **template}
    nki = sidecar(
        root,
        "sub-21001/ses-1/func/sub-21001_ses-1_task-rest_acq-645_bold.json",
    )
    # (4 slices, not 40: the scanner only, and the TR of the header)
    assert nki["RepetitionTime"] == 0.645
    assert "SliceTiming" not in nki and "EchoTime" not in nki
    assert sidecar(
        root, "sub-27259/ses-2/func/sub-27259_ses-2_task-rest_bold.json"
    ) == {"TaskName": "rest", "RepetitionTime": 2.0}
    t1 = sidecar(root, "sub-3001/ses-1/anat/sub-3001_ses-1_T1w.json")
    assert t1["SliceThickness"] == 1.0 or "SliceThickness" not in t1


def test_gradients(root):
    """Tables written if they match the image, else an error"""
    report = roast(root, keys=["dwi"], json="no", display=False)
    assert all("expected (1, 4)" in e[2] for e in report.errors)
    assert (
        raw_file(
            root, "sub-21001/ses-1/dwi/sub-21001_ses-1_dwi.bval"
        ).read_text()
        == "0 1000 1000\n"
    )


def test_tables(root):
    """Codes spelt out; every visit; the baseline in participants"""
    # (an image of each subject: the tables list those on disk)
    make_tar(
        root / "sourcedata" / "nki_2_imaging_data_A00055693.tar.gz",
        {"A00055693/session_1/rest_1/rest_645.nii.gz": image((4, 4, 4, 2))},
    )
    bx(
        "corr",
        "roast",
        root.parent,
        "--keys",
        "meta",
        "rest",
        "--sidecars",
        "no",
    )
    header, *rows = read_tsv(raw_file(root, "participants.tsv"))
    rows = {r[0]: dict(zip(header, r)) for r in rows}
    assert rows["sub-3001"]["sex"] == "M"
    assert rows["sub-3001"]["sample"] == "BMB_1"
    assert rows["sub-3002"]["handedness"] == "n/a"
    assert rows["sub-A00055693"]["sex"] == "n/a"
    header, *rows = read_tsv(raw_file(root, "phenotype/visits.tsv"))
    visits = [dict(zip(header, r)) for r in rows]
    assert [(v["participant_id"], v["visit"]) for v in visits] == [
        ("sub-3001", "Baseline"),
        ("sub-3001", "Retest_1"),
        ("sub-3002", "Baseline"),
        ("sub-A00055693", "Baseline"),
    ]
    assert (
        visits[1]["retest_design"],
        visits[1]["retest_duration"],
        visits[1]["retest_units"],
        visits[1]["visual_stimulation"],
    ) == ("within session", "10", "minutes", "blank screen")
    assert visits[2]["retest_design"] == "within and between sessions"


@pytest.mark.parametrize(
    "name, site",
    [
        ("BMB_1_0003001_0003042.tar.gz", ("BMB", "1")),
        ("IACAS_0025457_0025482.tar.gz", ("IACAS", "1")),
        ("IBA_TRT_0027223_0027233.tar.gz", ("IBA", "TRT")),
        ("nki_2_imaging_data_A00018030_A00027159.tar.gz", ("NKI", "2")),
        ("IPCAS_8_0025586_0025598.tar.gz", ("IPCAS", "8")),
        ("RawData/XHCUMS", ("XHCUMS", "1")),
    ],
)
def test_parse_site(name, site):
    """Site and sample of a tarball or bucket folder"""
    assert roaster.parse_site(name) == site


def test_protocol_mismatch():
    """A template is checked against the header of its image"""
    header = nib.Nifti1Image(
        np.zeros((4, 4, 20, 3), "int16"), np.eye(4)
    ).header
    header.set_zooms((2, 2, 2, 8))
    header.set_xyzt_units("mm", "sec")
    assert roaster.protocol_mismatch(
        {"SliceThickness": 5.0, "SpacingBetweenSlices": 6.5}, header
    )
    assert (
        roaster.protocol_mismatch(
            {
                "SliceThickness": 1.5,
                "SpacingBetweenSlices": 2.0,
                "RepetitionTime": 8.0,
            },
            header,
        )
        is None
    )
    assert "repetition time" in roaster.protocol_mismatch(
        {"RepetitionTime": 3.0}, header
    )
    assert "slice times" in roaster.protocol_mismatch(
        {"SliceTiming": [0, 1]}, header
    )


def write(root, name, members):
    """Write one more tarball."""
    make_tar(root / "sourcedata" / name, members)


def test_other_modalities(root):
    """MP2RAGE (MPG), field maps (Utah_2), MSIT and its events (IBA),
    perfusion of the scanner (HNU_1)"""
    mpg = "0027430/session_1/anat_1/"
    write(
        root,
        "MPG_1_0027430.tar.gz",
        {
            **{
                f"{mpg}{name}.nii.gz": image((4, 4, 4), (0.7, 0.7, 0.7))
                for name in (
                    "anat",
                    "anat_uni",
                    "anat_inv1",
                    "anat_inv1_phs",
                    "anat_inv2",
                    "anat_inv2_phs",
                )
            },
            "0027430/session_1/fieldmap_1/fieldmap_phase.nii.gz": image(
                (4, 4, 4)
            ),
            "0027430/session_1/rest_1_prefrontal/rest.nii.gz": image(
                (4, 4, 4, 2), (0.75, 0.75, 0.75, 4.0)
            ),
        },
    )
    write(
        root,
        "Utah_2_0026017_part2.tar.gz",
        {
            "session_6/rest_1/rest.nii": gzip.decompress(image((4, 4, 4, 2))),
            **{
                f"session_6/FieldMap/{name}.nii": gzip.decompress(
                    image((4, 4, 4), (1.719, 1.719, 3.3))
                )
                for name in ("magnitude1", "magnitude2", "phase")
            },
        },
    )
    behavior = (
        "### Individual Stim Info\n# TR, Task, Block, RT, Error\n"
        "0, 0, 0, -1.00, -1\n1, 1, 1, 1400.48, 0\n"
        "2, 2, 1, -1.00, -1\n"
    ).encode()
    write(
        root,
        "IBA_TRT_0027223_0027233.tar.gz",
        {
            "0027223/session_1/msit_1/msit.nii.gz": image(
                (4, 4, 4, 3), (3, 3, 4, 1.75)
            ),
            "0027223/session_1/msit_1/behavior.txt": behavior,
        },
    )
    write(
        root,
        "HNU_1_0025450.tar.gz",
        {
            "0025450/session_1/asl_1/asl.nii.gz": image((4, 4, 4, 2)),
            "0025450/session_1/cbf_1/cbf.nii.gz": image((4, 4, 4)),
        },
    )
    report = roast(
        root,
        keys=["mp2rage", "fmap", "task", "perf", "rest"],
        sub=[27430, 26017, 27223, 25450],
        display=False,
    )
    assert not report.errors, report.errors
    tree = raw_tree(root)
    anat = "sub-27430/ses-1/anat/sub-27430_ses-1_"
    assert {
        f"{anat}{name}.nii.gz"
        for name in (
            "T1map",
            "UNIT1",
            "inv-1_part-mag_MP2RAGE",
            "inv-1_part-phase_MP2RAGE",
            "inv-2_part-mag_MP2RAGE",
            "inv-2_part-phase_MP2RAGE",
        )
    } <= tree
    inv2 = sidecar(root, f"{anat}inv-2_part-mag_MP2RAGE.json")
    assert (inv2["InversionTime"], inv2["FlipAngle"]) == (2.75, 5.0)
    assert "InversionTime" not in sidecar(root, f"{anat}UNIT1.json")
    assert not any("/fmap/" in p for p in tree if "27430" in p)
    slab = sidecar(
        root,
        "sub-27430/ses-1/func/"
        "sub-27430_ses-1_task-rest_acq-prefrontal_bold.json",
    )
    assert slab["RepetitionTime"] == 4.0
    fmap = "sub-26017/ses-6/fmap/sub-26017_ses-6_"
    phase = sidecar(root, f"{fmap}phasediff.json")
    assert (phase["EchoTime1"], phase["EchoTime2"]) == (0.01, 0.01246)
    assert phase["IntendedFor"] == [
        "bids::sub-26017/ses-6/func/sub-26017_ses-6_task-rest_bold.nii"
    ]
    assert sidecar(root, f"{fmap}magnitude2.json")["EchoTime"] == 0.01246
    func = "sub-27223/ses-1/func/sub-27223_ses-1_task-msit_"
    assert sidecar(root, f"{func}bold.json")["TaskName"] == "msit"
    header, *rows = read_tsv(raw_file(root, f"{func}events.tsv"))
    assert header == [
        "onset",
        "duration",
        "trial_type",
        "block",
        "response_time",
        "response",
    ]
    assert rows == [
        ["1.7500", "1.75", "congruent", "1", "1.4005", "correct"],
        ["3.5000", "1.75", "incongruent", "1", "n/a", "none"],
    ]
    drv = root / "derivatives" / "corr-scanner"
    assert {
        p.relative_to(drv).as_posix() for p in drv.rglob("*") if p.is_file()
    } == {
        "dataset_description.json",
        *(
            f"sub-25450/ses-1/perf/sub-25450_ses-1_{n}.{e}"
            for n in ("asl", "cbf")
            for e in ("nii.gz", "json")
        ),
    }


def test_flipped_dwi(root):
    """SWU_4: `dti_flipped` is used where a folder has both"""
    b = "0025634/session_1/dti_1/"
    write(
        root,
        "SWU_4_0025629_0025638.tar.gz",
        {
            f"{b}dti_flipped.nii.gz": image((4, 4, 2, 3), (2, 2, 2, 0)),
            f"{b}dti.nii.gz": image((4, 4, 3, 3), (2, 2, 2, 0)),
            f"{b}dti.bval": BVAL,
            f"{b}dti.bvec": BVEC,
        },
    )
    report = roast(root, keys=["dwi"], sub=[25634], json="no", display=False)
    assert not report.errors, report.errors
    assert (
        nib.load(
            raw_file(root, "sub-25634/ses-1/dwi/sub-25634_ses-1_dwi.nii.gz")
        ).shape[2]
        == 2
    )


def test_header_in_milliseconds(root):
    """A header TR in ms is that of the protocol in s"""
    nyu = "0025000/session_1/rest_1/rest.nii.gz"
    img = nib.Nifti1Image(np.zeros((4, 4, 4, 2), "int16"), np.eye(4))
    img.header.set_xyzt_units("mm", "msec")
    img.header.set_zooms((3, 3, 4, 2000))
    write(
        root,
        "NYU_2_0025000_0025006.tar.gz",
        {nyu: gzip.compress(img.to_bytes())},
    )
    roast(root, keys=["rest"], sub=[25000], display=False)
    meta = sidecar(
        root, "sub-25000/ses-1/func/sub-25000_ses-1_task-rest_bold.json"
    )
    assert meta["RepetitionTime"] == 2.0


def test_repeated_subject(root):
    """XHCUMS lists a subject twice: the identical copy is skipped, a
    copy that differs is an error"""
    a, b = image((4, 4, 4, 2)), image((4, 4, 4, 3))
    path = root / "sourcedata" / "XHCUMS_0025997_0026000.tar.gz"
    with tarfile.open(path, "w:gz") as tar:  # (the same name twice)
        for name, data in (
            ("0025998/session_1/rest_1/rest.nii.gz", a),
            ("0025998/session_2/rest_1/rest.nii.gz", a),
            ("0025998/session_1/rest_1/rest.nii.gz", a),
            ("0026000/session_1/rest_1/rest.nii.gz", a),
            ("0026000/session_2/rest_1/rest.nii.gz", a),
            ("0026000/session_1/rest_2/rest.nii.gz", b),
        ):
            info = tarfile.TarInfo(name)
            info.size = len(data)
            tar.addfile(info, io.BytesIO(data))
    report = roast(
        root, keys=["rest"], sub=[25998, 26000], json="no", display=False
    )
    assert [e[1] for e in report.errors] == ["sub-26000_ses-1"]
    assert {p for p in raw_tree(root) if "sub-259" in p} == {
        f"sub-25998/ses-{s}/func/sub-25998_ses-{s}_task-rest_bold.nii.gz"
        for s in (1, 2)
    }
