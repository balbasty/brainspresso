"""A small raw dataset, and an installation of the test tool."""

import gzip
import sys
from pathlib import Path

import pytest
from braingrinder import Host, Installation

#: The test tool (`upper.py`)
SCRIPT = Path(__file__).with_name("upper.py")

#: Files of the raw dataset: name -> content (gzipped for .gz)
RAW = {
    "dataset_description.json": '{"Name": "raw", "BIDSVersion": "1.10.0"}',
    "participants.tsv": "participant_id\nsub-01\nsub-02\nsub-03\nsub-04\n",
    "sub-01/ses-1/anat/sub-01_ses-1_T1w.nii.gz": "hello 01-1",
    "sub-01/ses-1/anat/sub-01_ses-1_T1w.json": '{"EchoTime": 0.003}',
    "sub-01/ses-2/anat/sub-01_ses-2_T1w.nii.gz": "hello 01-2",
    "sub-02/anat/sub-02_T1w.nii.gz": "hello 02",
    "sub-03/anat/sub-03_acq-a_T1w.nii.gz": "a",
    "sub-03/anat/sub-03_acq-b_T1w.nii.gz": "b",
    "sub-04/func/sub-04_task-rest_bold.nii.gz": "bold",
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
def upper():
    """The test tool, installed on the host."""
    return Installation(Host(), {"upper": (sys.executable, str(SCRIPT))})


def gunzipped(path):
    """Return the content of a gzipped file."""
    return gzip.decompress(Path(path).read_bytes()).decode()
