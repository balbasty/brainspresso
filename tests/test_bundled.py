"""The lookup of the data packages (`brainspresso.datasets.bundled`)."""

from pathlib import Path

import pytest

from brainspresso.datasets import bundled
from brainspresso.datasets.ixi import roaster as ixi


def test_without_packages(no_data):
    """No data package: no file, a note that says to install it"""
    for key, package in bundled.PACKAGES.items():
        assert bundled.package_root(key) is None
        assert bundled.package_version(key) is None
        assert bundled.bundled_table(key, "anything.tsv") is None
        note = bundled.missing_note(key, "participants table")
        assert note.startswith(
            f"no participants table from the "
            f"{package.distribution} package "
            f"(`{package.extra}` extra)"
        )
        assert f'pip install "brainspresso[{package.extra}]"' in note
        assert f"pip install ./packages/{package.distribution}" in note


@pytest.mark.requires_data
def test_with_packages():
    """Installed: the files, by their path in the package"""
    assert bundled.bundled_table("open", "ixi/IXI.xls").is_file()
    assert bundled.bundled_table("nc", "fcon1000/participants.tsv").is_file()
    assert bundled.bundled_table("nc", "ixi/IXI.xls") is None
    for key, package in bundled.PACKAGES.items():
        assert bundled.package_version(key) == package.version


@pytest.mark.requires_data
def test_older_package(monkeypatch):
    """An installed package without the file: "upgrade it", with the
    version brainspresso needs if the one installed is older"""
    monkeypatch.setattr(bundled, "package_version", lambda key: "0.0.1")
    note = bundled.missing_note("nc", "participants table for x")
    assert note.startswith(
        "brainspresso-data-nc 0.0.1 has no participants "
        "table for x: upgrade it (brainspresso needs "
        "0.6.0 or later) with: pip install"
    )


def test_template_package(tmp_path):
    """The templates folders whose files moved, found by the end of
    their path (a worker process may import another copy of the package
    than the one that named them), only for the files that moved"""
    assert bundled.template_package(ixi.TEMPLATES)[:2] == ("open", "ixi")
    other = (
        tmp_path
        / "site-packages"
        / "brainspresso"
        / "datasets"
        / "ixi"
        / "templates"
    )
    assert bundled.template_package(other)[:2] == ("open", "ixi")
    assert bundled.template_package(tmp_path / "templates") is None
    assert bundled.template_package(
        Path(ixi.TEMPLATES).parent.parent / "bullitt" / "templates"
    )[:2] == ("nc", "bullitt")
    assert bundled.template_package(None) is None
    assert bundled.template_missing(ixi.TEMPLATES, "IXI.xls") == "open"
    assert bundled.template_missing(ixi.TEMPLATES, "README") is None
    abide = (
        Path(bundled.__file__).parent / "indi" / "abide" / "ii" / "templates"
    )
    assert bundled.template_missing(abide, "phenotype/srs.json") == "nc"
    assert bundled.template_missing(abide, "participants.json") is None
