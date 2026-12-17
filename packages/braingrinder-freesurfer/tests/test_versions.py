"""The releases, their features and how they are found."""

from __future__ import annotations

import typing

import pytest
from braingrinder_freesurfer import VERSIONS, FreeSurfer, SynthStripRelease
from braingrinder_freesurfer.tool import _stamped, parse_version
from braingrinder_freesurfer.versions import (
    SYNTHSTRIP_VERSIONS,
    SynthStripVersion,
    Version,
)


def test_every_release_has_its_image_and_the_family_name():
    for version, tool in VERSIONS.items():
        assert tool.version == version
        assert tool.requires == version
        assert tool.name == "freesurfer"
        assert tool.image.image == f"freesurfer/freesurfer:{version}"
    assert set(typing.get_args(Version)) == set(VERSIONS)
    assert set(typing.get_args(SynthStripVersion)) == set(SYNTHSTRIP_VERSIONS)
    assert SYNTHSTRIP_VERSIONS["1.8"].name == "synthstrip"


def test_features_follow_the_version():
    assert not VERSIONS["7.2.0"].has("synthstrip")
    assert VERSIONS["7.3.0"].has("synthstrip")
    assert not VERSIONS["7.3.1"].has("synthseg")
    assert VERSIONS["7.3.2"].has("synthseg")
    assert not VERSIONS["7.4.1"].has("synthseg-keepgeom")
    assert VERSIONS["8.0.0"].has("synthseg-keepgeom")
    with pytest.raises(KeyError):
        VERSIONS["8.2.0"].has("teleport")


def test_commands_follow_the_version():
    assert VERSIONS["6.0"].declared() == ("recon-all",)
    assert VERSIONS["7.2.0"].declared() == ("recon-all", "run_samseg")
    assert set(VERSIONS["8.2.0"].declared()) == {
        "recon-all",
        "run_samseg",
        "mri_synthstrip",
        "mri_synthseg",
    }
    assert SYNTHSTRIP_VERSIONS["1.8"].declared() == ("mri_synthstrip",)


def test_versions_parse_and_stamps_match():
    assert parse_version("7.4.1") == (7, 4, 1)
    assert parse_version("6.0") < parse_version("7.1.1")
    stamp = "freesurfer-linux-ubuntu22_x86_64-7.4.1-20230614-7eb8460"
    assert _stamped(stamp, "7.4.1")
    assert not _stamped(stamp, "7.4")
    assert not _stamped(stamp, "4.1")
    old = "freesurfer-Linux-centos6_x86_64-stable-pub-v6.0.0-2beb96c"
    assert _stamped(old, "6.0")


def test_a_host_install_is_found_by_its_build_stamp(tmp_path, monkeypatch):
    home = tmp_path / "freesurfer"
    home.mkdir()
    (home / "build-stamp.txt").write_text(
        "freesurfer-linux-ubuntu22_x86_64-7.4.1-20230614-7eb8460\n"
    )
    monkeypatch.setenv("FREESURFER_HOME", str(home))
    found = VERSIONS["7.4.1"]().find()
    assert found is not None and found.method == "host"
    assert found.environment.env == {"FREESURFER_HOME": str(home)}
    assert VERSIONS["8.2.0"]().find() is None  # another release
    monkeypatch.delenv("FREESURFER_HOME")
    assert VERSIONS["7.4.1"]().find() is None


def test_tools_are_tools():
    assert issubclass(VERSIONS["8.2.0"], FreeSurfer)
    assert issubclass(SYNTHSTRIP_VERSIONS["1.8"], SynthStripRelease)
