"""
Smoke tests for the installed package: every module imports, every
dataset of the catalog loads and is registered, and package data is
shipped.

The command line turns a dataset that fails to import into a stub
command (with a warning) so that one broken dataset does not break the
CLI; these tests make such failures fail CI (e.g. subpackages or
template files missing from a wheel). Commands whose optional
dependencies are missing are stubs that print the hint (see
`brainspresso.utils.deps`).
"""
import importlib
import json
import pkgutil
import subprocess
import sys
from pathlib import Path

import pytest

import brainspresso
from brainspresso.cli import app
from brainspresso.datasets.catalog import CATALOG, load


def all_modules():
    root = Path(brainspresso.__file__).parent
    for info in pkgutil.walk_packages([str(root)], "brainspresso."):
        yield info.name


# Optional dependencies that are not part of the `test` extra. A module
# that fails to import *only* because one of them is missing is skipped;
# any other import error fails.
OPTIONAL_DEPENDENCIES = {"datalad", "xlrd", "openpyxl", "pymupdf", "nrrd"}


def import_or_skip(module):
    try:
        return importlib.import_module(module)
    except ModuleNotFoundError as e:
        if (e.name or "").split(".")[0] in OPTIONAL_DEPENDENCIES:
            pytest.skip(f"{module} needs {e.name}")
        raise


@pytest.mark.parametrize("module", sorted(all_modules()))
def test_import(module):
    import_or_skip(module)


@pytest.mark.parametrize("dataset", sorted(CATALOG))
def test_dataset_import(dataset):
    module = CATALOG[dataset][0].partition(":")[0]
    import_or_skip(module)
    assert load(dataset).name == dataset


def test_cli_commands():
    commands = set(app._commands)
    expected = {
        "abide1", "abide2", "adhd200", "cobre", "corr", "gsp", "ixi",
        "oasis1", "oasis2", "oasis3", "openneuro", "unc-wisconsin",
        "bullitt",
        "fcon1000", "nki-rs", "hbn", "sald", "slim", "mpi-lemon", "acpi",
        "natview", "simon",
    }
    assert expected <= commands


# Run in a fresh interpreter, with optional dependencies made unimportable
HIDE_DEPS = """
import sys, json
for name in ("xlrd", "openpyxl"):
    sys.modules[name] = None
from brainspresso.cli import app
from brainspresso.utils.deps import UNAVAILABLE
import contextlib, io
out = io.StringIO()
with contextlib.redirect_stderr(out):
    try:
        app(["ixi", "roast", "--keys", "T1w"])
    except SystemExit as e:
        code = e.code
print(json.dumps({
    "commands": sorted(app._commands),
    "ixi": sorted(app["ixi"]._commands),
    "oasis1": sorted(app["oasis1"]._commands),
    "unavailable": [[u.command, list(u.missing), u.hint] for u in UNAVAILABLE],
    "stub": [code, out.getvalue()],
}))
"""


def test_missing_optional_dependencies():
    out = subprocess.run(
        [sys.executable, "-c", HIDE_DEPS],
        capture_output=True, text=True, check=True,
    )
    # Nothing is logged about missing extras
    assert out.stderr == ""
    info = json.loads(out.stdout)
    # Commands whose dependencies are missing are stubs...
    assert "roast" in info["ixi"] and "harvest" in info["ixi"]
    assert "roast" in info["oasis1"] and "harvest" in info["oasis1"]
    code, err = info["stub"]
    assert code == 1
    assert "pip install 'brainspresso[ixi]'" in err
    # ... but other commands still are
    assert {"ixi", "oasis1", "openneuro", "corr", "adhd200"} <= set(
        info["commands"]
    )
    # ... and they are recorded, with a hint
    unavailable = {u[0]: u for u in info["unavailable"]}
    assert unavailable["ixi roast"][1] == ["xlrd"]
    assert unavailable["ixi roast"][2] == "pip install 'brainspresso[ixi]'"
    assert {"oasis1 roast", "oasis2 roast"} <= set(unavailable)


def test_package_data():
    root = Path(brainspresso.__file__).parent
    assert (root / "freesurfer" / "lut" / "FreeSurferColorLUT.txt").exists()
    assert (root / "datasets" / "ixi" / "templates" / "README").exists()
    templates = root / "datasets" / "oasis" / "iii" / "templates"
    assert any((templates / "phenotype" / "UDSv3").glob("*.json"))
    bullitt = root / "datasets" / "bullitt" / "templates"
    for name in ("participants.tsv", "acq-flash_T1w.json",
                 "derivatives_bidsignore"):
        assert (bullitt / name).exists()
    # INDI: templates and fill-in indexes next to each project
    indi = root / "datasets" / "indi"
    for name in ("mpi_lemon", "nki_rs", "sald", "slim"):
        assert (indi / name / "templates" / "_fill.json").exists()
    assert (indi / "hbn" / "templates" / ".bidsignore").exists()
    assert (indi / "fcon1000" / "templates" / "_sites.tsv").exists()
    assert (indi / "simon" / "templates" / "derivatives" / "niak"
            / "dataset_description.json").exists()
    for path in ("abide/i", "abide/ii", "corr", "cobre"):
        assert any((indi / path / "templates").rglob("*.json")), path
    # PRIME-DE: no curated table (CC BY-NC-SA 4.0) in the brainspresso
    # package: they are a data package of their own (the prime-data
    # extra), which the package excludes
    prime = indi / "prime"
    assert not [p for p in prime.rglob("*") if p.suffix in (".tsv", ".csv")]
    # the source tree (not the installed package, which is not next to
    # setup.cfg in a non-editable install)
    repo = Path(__file__).resolve().parent.parent
    cfg = (repo / "setup.cfg").read_text()
    assert "exclude =\n    packages\n" in cfg
    assert "prime-data =\n    brainspresso-prime-data" in cfg
    data = repo / "packages" / "brainspresso-prime-data"
    assert "CC-BY-NC-SA-4.0" in (data / "pyproject.toml").read_text()
    for site in ("ecnu", "ecnu-chen"):
        assert (data / "src" / "brainspresso_prime_data" / "tables" / site
                / "participants.tsv").exists()
    # the page tables as fetched (test fixtures) are not installed
    assert list((data / "pages").glob("*.csv"))
    assert "pages" not in (data / "pyproject.toml").read_text()
    for name in CATALOG:
        folder = load(name).template_dir
        if folder is not None and name != "natview":     # (none)
            assert folder.is_dir(), name
    # printouts are not shipped
    assert not list(root.rglob("*.pdf"))
