"""SynthStrip and SynthSeg, for real, in their images (docker).

SynthStrip runs where docker works and its image is there (or may be
pulled: `BRAINGRINDER_DOCKER=1`); SynthSeg only where FreeSurfer's image
is already there (22.5 GB: tests never pull it).
"""

from __future__ import annotations

import os
import shutil
import subprocess

import pytest
from braingrinder_freesurfer import SynthSeg, SynthStrip

IMAGE = "freesurfer/synthstrip:1.8"
#: FreeSurfer's smallest image with SynthSeg (22.5 GB): only where present
FREESURFER = "freesurfer/freesurfer:7.3.2"


def _docker_ready(image: str = IMAGE, pull: bool = True) -> bool:
    if shutil.which("docker") is None:
        return False
    try:
        if subprocess.run(
            ["docker", "info"], capture_output=True, timeout=30
        ).returncode:
            return False
        if pull and os.environ.get("BRAINGRINDER_DOCKER") == "1":
            return True
        return (
            subprocess.run(
                ["docker", "image", "inspect", image],
                capture_output=True,
                timeout=30,
            ).returncode
            == 0
        )
    except (OSError, subprocess.TimeoutExpired):
        return False


needs_synthstrip = pytest.mark.skipif(
    not _docker_ready(), reason=f"docker, or the image {IMAGE}, not available"
)
needs_freesurfer = pytest.mark.skipif(
    not _docker_ready(FREESURFER, pull=False),
    reason=f"docker, or the image {FREESURFER} (not pulled by tests), "
    "not available",
)


@pytest.fixture
def head(tmp_path):
    """A raw dataset with one synthetic head: a brain inside a skull."""
    nibabel = pytest.importorskip("nibabel")
    numpy = pytest.importorskip("numpy")
    shape = (96, 112, 96)
    grid = numpy.stack(
        numpy.meshgrid(
            *[numpy.linspace(-1, 1, n) for n in shape], indexing="ij"
        )
    )
    radius = numpy.sqrt((grid**2).sum(0))
    data = numpy.where(radius < 0.75, 100.0, 0.0)  # brain
    data[(radius >= 0.8) & (radius < 0.9)] = 250.0  # skull
    data += numpy.random.default_rng(0).normal(0, 5, shape).clip(0)
    root = tmp_path / "raw"
    anat = root / "sub-01" / "anat"
    anat.mkdir(parents=True)
    (root / "dataset_description.json").write_text(
        '{"Name": "head", "BIDSVersion": "1.10.0"}'
    )
    affine = numpy.diag([2.0, 2.0, 2.0, 1.0])
    nibabel.save(
        nibabel.Nifti1Image(data.astype("float32"), affine),
        anat / "sub-01_T1w.nii.gz",
    )
    return root


@needs_synthstrip
def test_synthstrip_in_its_image(head):
    nibabel = pytest.importorskip("nibabel")
    report = SynthStrip(threads=2).grind(
        head, brew=("image",), runtime="docker"
    )
    [result] = report.results
    assert result.status == "done", result.reason
    anat = head / "derivatives" / "synthstrip-1.8" / "sub-01" / "anat"
    brain = nibabel.load(anat / "sub-01_desc-brain_T1w.nii.gz")
    mask = nibabel.load(anat / "sub-01_desc-brain_mask.nii.gz")
    source = nibabel.load(head / "sub-01" / "anat" / "sub-01_T1w.nii.gz")
    assert brain.shape == mask.shape == source.shape
    inside = mask.get_fdata() > 0
    assert inside.any() and not inside.all()


@needs_freesurfer
def test_synthseg_in_freesurfer(head):
    """SynthSeg in FreeSurfer 7.3.2 (about 6 minutes on a CPU)."""
    nibabel = pytest.importorskip("nibabel")
    # one thread: with 2 or more, 7.3.2's mri_synthseg died of
    # std::bad_alloc on a machine with 15 GB of memory
    report = SynthSeg(version="7.3.2", threads=1, qc=True).grind(
        head, brew=("image",), runtime="docker"
    )
    [result] = report.results
    assert result.status == "done", result.reason
    anat = head / "derivatives" / "synthseg-7.3.2" / "sub-01" / "anat"
    dseg = nibabel.load(anat / "sub-01_desc-synthseg_dseg.nii.gz")
    assert dseg.header.get_zooms()[:3] == (1.0, 1.0, 1.0)  # resampled
    volumes = (anat / "sub-01_desc-synthseg_volumes.tsv").read_text()
    assert volumes.split("\t")[:2] == ["subject", "total intracranial"]
    assert (anat / "sub-01_desc-synthseg_qc.tsv").exists()
