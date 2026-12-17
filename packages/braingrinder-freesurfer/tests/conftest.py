"""A small raw dataset, and stand-ins for FreeSurfer's programs."""

import gzip
import json
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
from braingrinder import Host, Installation

FAKE = Path(__file__).with_name("fake")

#: Files of the raw dataset: name -> content (gzipped for .gz)
RAW = {
    "dataset_description.json": '{"Name": "raw", "BIDSVersion": "1.10.0"}',
    "sub-01/ses-1/anat/sub-01_ses-1_run-1_T1w.nii.gz": "t1w 01-1 run 1",
    "sub-01/ses-1/anat/sub-01_ses-1_run-2_T1w.nii.gz": "t1w 01-1 run 2",
    "sub-01/ses-1/anat/sub-01_ses-1_T2w.nii.gz": "t2w",
    "sub-01/ses-1/func/sub-01_ses-1_task-rest_bold.nii.gz": "bold",
    "sub-02/anat/sub-02_acq-mprage_T1w.nii.gz": "t1w 02",
    "sub-02/anat/sub-02_FLAIR.nii.gz": "flair 02",
}


@pytest.fixture
def raw(tmp_path):
    """The raw dataset, on disk."""
    root = tmp_path / "raw"
    for rel, content in RAW.items():
        path = root / rel
        path.parent.mkdir(parents=True, exist_ok=True)
        if rel.endswith(".gz"):
            path.write_bytes(gzip.compress(content.encode()))
        else:
            path.write_text(content)
    return root


@pytest.fixture
def fake(tmp_path):
    """Stand-ins for mri_synthstrip and mri_synthseg on the host."""
    log = tmp_path / "calls.jsonl"
    installation = Installation(
        Host(env={"FAKE_LOG": str(log)}),
        {
            name: (sys.executable, str(FAKE / f"{name}.py"))
            for name in (
                "mri_synthstrip",
                "mri_synthseg",
                "recon-all",
                "run_samseg",
            )
        },
    )

    def calls():
        if not log.exists():
            return []
        return [json.loads(line) for line in log.read_text().splitlines()]

    return SimpleNamespace(installation=installation, calls=calls)
