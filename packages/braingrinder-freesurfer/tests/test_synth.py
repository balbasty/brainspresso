"""SynthStrip and SynthSeg, with stand-ins for FreeSurfer's programs."""

from __future__ import annotations

import gzip
from pathlib import Path

import pytest
from braingrinder_freesurfer import SynthSeg, SynthStrip


def gunzipped(path):
    return gzip.decompress(Path(path).read_bytes()).decode()


def statuses(report):
    return {r.unit: r.status for r in report.results}


def test_synthstrip_runs_on_each_t1w(raw, fake):
    report = SynthStrip(threads=4).grind(raw, installation=fake.installation)
    # one unit per T1w; no unit for the T2w or the BOLD
    assert statuses(report) == {
        "sub-01/ses-1/run-1": "done",
        "sub-01/ses-1/run-2": "done",
        "sub-02/acq-mprage": "done",
    }
    out = raw / "derivatives" / "synthstrip-1.8"
    anat = out / "sub-01/ses-1/anat"
    assert (
        gunzipped(anat / "sub-01_ses-1_run-2_desc-brain_T1w.nii.gz")
        == "t1w 01-1 run 2"
    )
    assert (anat / "sub-01_ses-1_run-2_desc-brain_mask.nii.gz").exists()
    call = next(c for c in fake.calls() if "run-2" in c[2])
    assert call[0] == "mri_synthstrip"
    assert call[call.index("-b") + 1] == "1"
    assert call[call.index("-t") + 1] == "4"  # 1.8 has threads
    assert "--no-csf" not in call


def test_synthstrip_from_freesurfer(raw, fake):
    grinder = SynthStrip(freesurfer="7.4.1", no_csf=True, threads=4)
    assert grinder.folder() == "synthstrip-fs7.4.1"
    assert grinder.tool.version == "7.4.1"
    grinder.grind(raw, installation=fake.installation, sub="02")
    [call] = fake.calls()
    assert "--no-csf" in call
    assert "-t" not in call  # 7.4.1 has no threads
    with pytest.raises(ValueError, match="has no SynthStrip"):
        SynthStrip(freesurfer="7.2.0")


def test_synthseg_writes_a_segmentation_and_tables(raw, fake):
    grinder = SynthSeg(version="8.2.0", parc=True, qc=True, threads=2)
    report = grinder.grind(raw, installation=fake.installation, sub="02")
    assert statuses(report) == {"sub-02/acq-mprage": "done"}
    anat = raw / "derivatives" / "synthseg-8.2.0" / "sub-02" / "anat"
    assert (
        gunzipped(anat / "sub-02_acq-mprage_desc-synthseg_dseg.nii.gz")
        == "t1w 02"
    )
    volumes = anat / "sub-02_acq-mprage_desc-synthseg_volumes.tsv"
    assert (
        volumes.read_text().splitlines()[0]
        == "subject\ttotal intracranial\tleft cerebral white matter"
    )
    assert (anat / "sub-02_acq-mprage_desc-synthseg_qc.tsv").exists()
    [call] = fake.calls()
    assert {"--parc", "--cpu"} <= set(call)
    assert "--robust" not in call
    assert call[call.index("--threads") + 1] == "2"
    assert call[call.index("--vol") + 1].endswith("_volumes.csv")


def test_synthseg_without_tables(raw, fake):
    SynthSeg(volumes=False).grind(
        raw, installation=fake.installation, sub="02"
    )
    [call] = fake.calls()
    assert "--vol" not in call and "--qc" not in call
    anat = raw / "derivatives" / "synthseg-8.2.0" / "sub-02" / "anat"
    assert [p.name for p in anat.glob("*.tsv")] == []


def test_synthseg_refuses_what_a_release_lacks():
    with pytest.raises(ValueError, match="needs FreeSurfer 7.3.2 or later"):
        SynthSeg(version="7.3.1")
    with pytest.raises(ValueError, match="--keepgeom needs FreeSurfer 8.0.0"):
        SynthSeg(version="7.4.1", keepgeom=True)
    with pytest.raises(ValueError, match="--ct needs FreeSurfer 7.4.1"):
        SynthSeg(version="7.3.2", ct=True)
    with pytest.raises(ValueError, match="unknown FreeSurfer release"):
        SynthSeg(version="9.9.9")
    assert (
        SynthSeg(version="8.0.0", keepgeom=True).folder() == "synthseg-8.0.0"
    )
