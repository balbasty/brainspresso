"""SynthStrip, for real, in its image (docker).

Runs only where docker works and the image is there (or may be pulled:
`BRAINGRINDER_DOCKER=1`).
"""
from __future__ import annotations

import os
import shutil
import subprocess

import pytest
from braingrinder_freesurfer import SynthStrip

IMAGE = "freesurfer/synthstrip:1.8"


def _docker_ready() -> bool:
    if shutil.which("docker") is None:
        return False
    try:
        if subprocess.run(["docker", "info"], capture_output=True,
                          timeout=30).returncode:
            return False
        if os.environ.get("BRAINGRINDER_DOCKER") == "1":
            return True
        return subprocess.run(["docker", "image", "inspect", IMAGE],
                              capture_output=True, timeout=30).returncode == 0
    except (OSError, subprocess.TimeoutExpired):
        return False


pytestmark = pytest.mark.skipif(
    not _docker_ready(), reason=f"docker, or the image {IMAGE}, not available"
)


@pytest.fixture
def head(tmp_path):
    """A raw dataset with one synthetic head: a brain inside a skull."""
    nibabel = pytest.importorskip("nibabel")
    numpy = pytest.importorskip("numpy")
    shape = (96, 112, 96)
    grid = numpy.stack(numpy.meshgrid(
        *[numpy.linspace(-1, 1, n) for n in shape], indexing="ij"))
    radius = numpy.sqrt((grid ** 2).sum(0))
    data = numpy.where(radius < 0.75, 100.0, 0.0)          # brain
    data[(radius >= 0.8) & (radius < 0.9)] = 250.0         # skull
    data += numpy.random.default_rng(0).normal(0, 5, shape).clip(0)
    root = tmp_path / "raw"
    anat = root / "sub-01" / "anat"
    anat.mkdir(parents=True)
    (root / "dataset_description.json").write_text(
        '{"Name": "head", "BIDSVersion": "1.10.0"}')
    affine = numpy.diag([2.0, 2.0, 2.0, 1.0])
    nibabel.save(nibabel.Nifti1Image(data.astype("float32"), affine),
                 anat / "sub-01_T1w.nii.gz")
    return root


def test_synthstrip_in_its_image(head):
    nibabel = pytest.importorskip("nibabel")
    report = SynthStrip(threads=2).grind(head, brew=("image",),
                                         runtime="docker")
    [result] = report.results
    assert result.status == "done", result.reason
    anat = head / "derivatives" / "synthstrip-1.8" / "sub-01" / "anat"
    brain = nibabel.load(anat / "sub-01_desc-brain_T1w.nii.gz")
    mask = nibabel.load(anat / "sub-01_desc-brain_mask.nii.gz")
    source = nibabel.load(head / "sub-01" / "anat" / "sub-01_T1w.nii.gz")
    assert brain.shape == mask.shape == source.shape
    inside = mask.get_fdata() > 0
    assert inside.any() and not inside.all()
