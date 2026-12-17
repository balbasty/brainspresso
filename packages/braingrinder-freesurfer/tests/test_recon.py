"""recon-all and SAMSEG, with stand-ins for FreeSurfer's programs."""
from __future__ import annotations

import nibabel
import pytest
from braingrinder import Installation
from braingrinder_freesurfer import FreeSurfer, ReconAll, Samseg


def statuses(report):
    return {r.unit: r.status for r in report.results}


def licensed(fake, licence):
    """The stand-ins, with a licence file."""
    return Installation(
        fake.installation.environment, fake.installation.commands,
        files={"FS_LICENSE": str(licence)},
    )


@pytest.fixture
def licence(tmp_path):
    path = tmp_path / "license.txt"
    path.write_text("not a real licence\n")
    return path


def test_recon_all_makes_a_subject_per_session(raw, fake, licence):
    report = ReconAll(threads=4).grind(
        raw, installation=licensed(fake, licence))
    assert statuses(report) == {"sub-01/ses-1": "done", "sub-02": "done"}
    out = raw / "derivatives" / "freesurfer-8.2.0"
    assert (out / "sub-01_ses-1" / "mri" / "orig" / "002.mgz").exists()
    assert (out / "sub-02" / "scripts" / "recon-all.done").exists()
    call = next(c for c in fake.calls() if "sub-01_ses-1" in c)
    assert call[:3] == ["recon-all", "-s", "sub-01_ses-1"]
    assert call.count("-i") == 2                      # both T1w runs
    assert call[call.index("-threads") + 1] == "4"
    assert "-all" in call and "-T2pial" not in call
    assert call[-1] == f"FS_LICENSE={licence}"


def test_recon_all_with_flair(raw, fake, licence):
    report = ReconAll(flairpial=True).grind(
        raw, installation=licensed(fake, licence))
    # sub-01 has no FLAIR: blocked, with the reason
    assert statuses(report) == {"sub-01/ses-1": "blocked", "sub-02": "done"}
    [call] = fake.calls()
    assert call[call.index("-FLAIR") + 1].endswith("sub-02_FLAIR.nii.gz")
    assert "-FLAIRpial" in call


def test_recon_all_needs_a_licence(raw, fake, monkeypatch, tmp_path):
    monkeypatch.setattr(FreeSurfer, "files",
                        {"FS_LICENSE": str(tmp_path / "nowhere.txt")})
    report = ReconAll().grind(raw, installation=fake.installation, sub="02")
    [result] = report.results
    assert result.status == "failed"
    assert "FreeSurfer needs its licence file" in result.reason
    assert fake.calls() == []


def test_samseg_segments_each_session(raw, fake):
    report = Samseg(threads=2, lesion=True).grind(
        raw, installation=fake.installation)
    # sub-01/ses-1 has two T1w: one per contrast is needed
    assert statuses(report) == {"sub-01/ses-1": "blocked", "sub-02": "done"}
    out = raw / "derivatives" / "samseg-8.2.0"
    assert (out / "sourcedata/samseg/sub-02/seg.mgz").exists()
    assert (out / "sourcedata/samseg/sub-02/samseg.stats").exists()
    dseg = out / "sub-02/anat/sub-02_acq-mprage_desc-samseg_dseg.nii.gz"
    image = nibabel.load(dseg)                       # mgz served as NIfTI
    assert image.shape == (4, 4, 4)
    assert int(image.get_fdata().max()) == 17
    [call] = fake.calls()
    assert call[call.index("--threads") + 1] == "2"
    assert "--lesion" in call


def test_samseg_with_two_contrasts(raw, fake):
    Samseg(contrasts=("T1w", "FLAIR")).grind(
        raw, installation=fake.installation, sub="02")
    [call] = fake.calls()
    images = call[call.index("-i") + 1:call.index("-o")]
    assert [i.rsplit("/", 1)[1] for i in images] == [
        "sub-02_acq-mprage_T1w.nii.gz", "sub-02_FLAIR.nii.gz",
    ]


def test_options_are_checked():
    with pytest.raises(ValueError, match="needs FreeSurfer 7.1.1"):
        Samseg(version="6.0")
    with pytest.raises(ValueError, match="--contrasts are among"):
        Samseg(contrasts=("PD",))
    assert ReconAll(version="6.0").folder() == "freesurfer-6.0"
