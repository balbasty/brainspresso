"""Tests of the GSP roast step."""

import json

import pytest
from cli_utils import bx
from roast_utils import (
    LAYOUTS,
    init_layout,
    layout_of,
    make_tar,
    nii_bytes,
    raw_file,
    raw_tree,
    read_tsv,
)

from brainspresso.datasets.gsp import roaster
from brainspresso.datasets.gsp.dataset import GSP
from brainspresso.datasets.gsp.roaster import roast

HEADER = (
    "Subject_ID,Subject_Rescan_ID,MRI,Behavior,Sex,Age_Bin,Hand,Educ,"
    "Race_Ethn,Scanner_Bin,Console,Coil,ANAT,BOLD1,BOLD1_sSNR,"
    "BOLD1_MotMicro,BOLD1_MotAbsMax,BOLD2,BOLD2_sSNR,BOLD2_MotMicro,"
    "BOLD2_MotAbsMax,Flank_CORRpc,MenRot_TOT_CORRpc,ICV,L_Ins_Thick"
)
# CR line endings, as the released file
LIST = (
    "\r".join(
        [
            HEADER,
            "Sub0001_Ses1,,2,Present,F,25,RHT,16,W_NOT_HL,E,B17,Tim_12,1,2,247.06,"
            "0,0.61,3,248.76,0,1.08,0.97,0.9,1400805.96,3.057",
            "Sub0002_Ses1,Sub0002_Ses2,1,Absent,M,19,LFT,12,Other,B,B15,Tim_12,1,2,"
            "171.9,8,0.29,,,,,,,1372000,2.9",
            "Sub0003_Ses1,,1,Absent,M,21,AMB,14,Other,A,B13,Tim_12,1,2,150,1,0.3,"
            ",,,,,,1300000,2.8",
        ]
    )
    + "\r"
)
RETEST = (
    "\n".join(
        [
            "Subject_ID,Delay,MRI,Sex,Age_Bin,Scanner_Bin,Console,Coil,ANAT,BOLD1,"
            "BOLD1_sSNR,BOLD1_MotMicro,BOLD1_MotAbsMax,BOLD2,BOLD2_sSNR,"
            "BOLD2_MotMicro,BOLD2_MotAbsMax,ICV,L_Ins_Thick",
            "Sub0002_Ses1,35,1,M,19,B,B15,Tim_12,1,2,171.9,8,0.29,,,,,1372000,2.9",
            "Sub0002_Ses2,35,2,M,19,E,B17,Tim_12,1,2,180.5,2,0.2,3,181,1,0.25,"
            "1371000,2.91",
        ]
    )
    + "\n"
)


#: The T1w of the tars (made once: the gzip header holds the time of
#: compression, a second call can differ)
T1W = nii_bytes()


def make_source(root):
    """Write the harvested files of GSP in `<root>/sourcedata/`."""
    src = root / "sourcedata"
    src.mkdir(parents=True, exist_ok=True)
    (src / roaster.LIST).write_bytes(LIST.encode())
    (src / roaster.RETEST).write_bytes(RETEST.encode())
    bold = nii_bytes((2, 2, 2, 3), tr=3.0)
    make_tar(
        src / "GSP_part1_140630.tar",
        {
            "Sub0001_Ses1/Sub0001_Ses1_Scan_01_ANAT1.nii.gz": T1W,
            "Sub0001_Ses1/Sub0001_Ses1_Scan_02_BOLD1.nii.gz": bold,
            "Sub0001_Ses1/Sub0001_Ses1_Scan_03_BOLD2.nii.gz": bold,
            "Sub0002_Ses1/Sub0002_Ses1_Scan_01_ANAT1.nii.gz": T1W,
            "Sub0002_Ses1/Sub0002_Ses1_Scan_02_BOLD1.nii.gz": bold,
        },
        mode="w",
        dirs=["Sub0001_Ses1", "Sub0002_Ses1"],
    )
    make_tar(
        src / "GSP_retest_140630.tar",
        {
            # (the Ses1 images of the main release: not extracted again)
            "Sub0002_Ses1/Sub0002_Ses1_Scan_01_ANAT1.nii.gz": nii_bytes(
                value=9
            ),
            "Sub0002_Ses2/Sub0002_Ses2_Scan_01_ANAT1.nii.gz": T1W,
            "Sub0002_Ses2/Sub0002_Ses2_Scan_02_BOLD1.nii.gz": bold,
            "Sub0002_Ses2/Sub0002_Ses2_Scan_03_BOLD2.nii.gz": bold,
        },
        mode="w",
    )
    return root


@pytest.fixture(params=LAYOUTS)
def root(tmp_path, request):
    root = tmp_path / "GSP"
    init_layout(root, request.param)
    return make_source(root)


def images(sub, ses, runs):
    stem = f"sub-{sub}/ses-{ses}"
    out = {
        f"{stem}/anat/sub-{sub}_ses-{ses}_T1w.{ext}"
        for ext in ("nii.gz", "json")
    }
    out |= {
        f"{stem}/func/sub-{sub}_ses-{ses}_task-rest_run-{r}_bold.{ext}"
        for r in runs
        for ext in ("nii.gz", "json")
    }
    return out


RAW = (
    images("0001", 1, (1, 2))
    | images("0002", 1, (1,))
    | images("0002", 2, (1, 2))
)
TABLES = {
    "sub-0001/sub-0001_sessions.tsv",
    "sub-0001/ses-1/sub-0001_ses-1_scans.tsv",
    "sub-0002/sub-0002_sessions.tsv",
    "sub-0002/ses-1/sub-0002_ses-1_scans.tsv",
    "sub-0002/ses-2/sub-0002_ses-2_scans.tsv",
}
META = {
    "README",
    "dataset_description.json",
    "participants.json",
    "participants.tsv",
    "sessions.json",
    "scans.json",
}
PHENO = {
    f"phenotype/{name}.{ext}"
    for name in roaster.PHENOTYPES
    for ext in ("tsv", "json")
}


def test_member():
    assert roaster.parse_member(
        "Sub0043_Ses2/Sub0043_Ses2_Scan_03_BOLD2.nii.gz"
    ) == ("0043", "2", "rest", 2)
    assert roaster.parse_member(
        "Sub0001_Ses1/Sub0001_Ses1_Scan_01_ANAT1.nii.gz"
    ) == ("0001", "1", "T1w", 1)
    assert roaster.parse_member("Sub0001_Ses1/notes.txt") is None


def test_roast_all(root):
    report = roast(root, display=False)
    assert not report.errors, report.errors
    assert raw_tree(root) == RAW | TABLES | META | PHENO
    # ses-1 of a retest subject: the image of the main release
    t1w = raw_file(root, "sub-0002/ses-1/anat/sub-0002_ses-1_T1w.nii.gz")
    assert t1w.read_bytes() == T1W
    bold = json.loads(
        raw_file(
            root,
            "sub-0002/ses-2/func/sub-0002_ses-2_task-rest_run-2_bold.json",
        ).read_text()
    )
    assert bold["RepetitionTime"] == 3.0
    assert bold["TaskName"] == "rest"
    assert len(bold["SliceTiming"]) == 47
    assert max(bold["SliceTiming"]) < bold["RepetitionTime"]


def test_tables(root):
    roast(root, display=False)
    assert read_tsv(raw_file(root, "participants.tsv")) == [
        [
            "participant_id",
            "sex",
            "age",
            "handedness",
            "education",
            "race_ethnicity",
        ],
        ["sub-0001", "F", "25", "R", "16", "W_NOT_HL"],
        ["sub-0002", "M", "19", "L", "12", "Other"],
    ]
    # (sub-0003 has no image: trimmed, in the pristine copy)
    orig = layout_of(root).original(raw_file(root, "participants.tsv"))
    assert read_tsv(orig)[-1][:4] == ["sub-0003", "M", "21", "A"]
    assert read_tsv(raw_file(root, "sub-0002/sub-0002_sessions.tsv")) == [
        ["session_id", "age", "scanner", "console", "delay"],
        ["ses-1", "19", "B", "B15", "0"],
        ["ses-2", "19", "E", "B17", "35"],
    ]
    assert read_tsv(
        raw_file(root, "sub-0002/ses-2/sub-0002_ses-2_scans.tsv")
    ) == [
        ["filename", "ssnr", "motion_micro", "motion_max"],
        ["anat/sub-0002_ses-2_T1w.nii.gz", "n/a", "n/a", "n/a"],
        [
            "func/sub-0002_ses-2_task-rest_run-1_bold.nii.gz",
            "180.5",
            "2",
            "0.2",
        ],
        [
            "func/sub-0002_ses-2_task-rest_run-2_bold.nii.gz",
            "181",
            "1",
            "0.25",
        ],
    ]
    flanker = read_tsv(raw_file(root, "phenotype/flanker.tsv"))
    assert [r[0] for r in flanker[1:]] == ["sub-0001"]
    assert flanker[1][flanker[0].index("total_correct")] == "0.97"
    # (empty cells, columns the file lacks: n/a)
    assert flanker[1][flanker[0].index("switch_correct")] == "n/a"
    morph = read_tsv(raw_file(root, "phenotype/morphometry.tsv"))
    assert morph[0][:3] == ["participant_id", "session_id", "icv"]
    # (one row per participant: the index of a phenotype table)
    assert [r[:2] for r in morph[1:]] == [
        ["sub-0001", "ses-1"],
        ["sub-0002", "ses-1"],
    ]
    retest = read_tsv(raw_file(root, "phenotype/morphometry_retest.tsv"))
    assert retest[0] == morph[0]
    assert [r[:2] for r in retest[1:]] == [["sub-0002", "ses-2"]]
    assert retest[1][retest[0].index("lh_insula_thickness")] == "2.91"


def test_sidecars_describe_every_column():
    """Every column of a table is in its data dictionary"""

    def described(name, columns):
        meta = json.loads((roaster.TEMPLATES / name).read_text())
        assert set(columns) <= set(meta), set(columns) - set(meta)

    described("participants.json", roaster.PARTICIPANTS)
    described("sessions.json", roaster.SESSIONS)
    described("scans.json", roaster.SCANS)
    for name, (columns, _, _) in roaster.PHENOTYPES.items():
        described(f"phenotype/{name}.json", columns)


def test_keys_and_sessions(root):
    report = roast(root, keys={"T1w"}, ses="2", display=False)
    assert not report.errors, report.errors
    assert raw_tree(root) == {
        "sub-0002/ses-2/anat/sub-0002_ses-2_T1w.nii.gz",
        "sub-0002/ses-2/anat/sub-0002_ses-2_T1w.json",
    }


def test_missing_parts(tmp_path, caplog):
    """A tarball that is not there: skipped with a warning"""
    root = tmp_path / "GSP"
    init_layout(root, "flat")
    make_source(root)
    (root / "sourcedata" / "GSP_retest_140630.tar").unlink()
    report = roast(root, keys={"raw"}, display=False)
    assert not report.errors, report.errors
    assert "GSP_part2_140630.tar not found" in caplog.text
    assert not any("ses-2" in p for p in raw_tree(root))


def test_no_tarball(tmp_path):
    root = tmp_path / "GSP"
    init_layout(root, "flat")
    (root / "sourcedata").mkdir(parents=True)
    report = roast(root, keys={"raw"}, display=False)
    assert report.errors


def test_cli(root):
    bx("gsp", "roast", "--out", root, "--sub", "2", "--keys", "raw")
    assert {p.split("/")[0] for p in raw_tree(root)} == {"sub-0002"}


def test_dataset():
    gsp = GSP()
    assert gsp.has_roast()
    assert "ses-2" in gsp.describe("roast")
