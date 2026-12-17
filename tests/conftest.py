"""Shared fixtures: tests never read the config of the user running them."""

import importlib.util
import os

import pytest


@pytest.fixture(autouse=True)
def _no_user_config(tmp_path_factory, monkeypatch):
    """
    No user config file, no root file, no `BRAINSPRESSO_OPT_*` variable.

    The root of the datasets (`BDP_PATH`, else the current folder, whose
    `.brainspresso/config.toml` is read even with `--out`) is an empty
    folder; tests that need another set or unset it.
    """
    base = tmp_path_factory.getbasetemp()
    monkeypatch.setenv(
        "BRAINSPRESSO_CONFIG_HOME", str(base / "no-config-home")
    )
    monkeypatch.setenv("BDP_PATH", str(base / "no-config-root"))
    for var in list(os.environ):
        if var.startswith("BRAINSPRESSO_OPT_"):
            monkeypatch.delenv(var)


#: The data packages of the third-party tables (`datasets.bundled`):
#: marker -> import names (`packages/brainspresso-data-{open,nc}`)
DATA_MARKERS = {
    "requires_data_open": ("brainspresso_data_open",),
    "requires_data_nc": ("brainspresso_data_nc",),
    # (both; `requires_prime_data`: the PRIME-DE tables, in both)
    "requires_data": ("brainspresso_data_open", "brainspresso_data_nc"),
    "requires_prime_data": ("brainspresso_data_open", "brainspresso_data_nc"),
}
#: Which data packages are installed
DATA = {
    name: importlib.util.find_spec(name) is not None
    for name in ("brainspresso_data_open", "brainspresso_data_nc")
}
#: Whether the curated PRIME-DE tables are installed (both packages)
PRIME_DATA = all(DATA.values())
#: Set (CI, which installs them): a missing data package is an error,
#: not a skip, so that the tests that need it always run there
#: (`BRAINSPRESSO_REQUIRE_PRIME_DATA`: its former name, still read)
REQUIRE_DATA = ("BRAINSPRESSO_REQUIRE_DATA", "BRAINSPRESSO_REQUIRE_PRIME_DATA")
#: How to install them
INSTALL = (
    "pip install ./packages/brainspresso-data-open "
    "./packages/brainspresso-data-nc"
)


def pytest_configure(config):
    config.addinivalue_line(
        "markers",
        "slow: a slow benchmark, skipped unless BRAINSPRESSO_SLOW is set",
    )
    for marker, modules in DATA_MARKERS.items():
        config.addinivalue_line(
            "markers",
            f"{marker}: needs the data package(s) "
            f"{', '.join(modules)}; skipped without them, unless "
            f"{REQUIRE_DATA[0]} is set",
        )
    required = [var for var in REQUIRE_DATA if os.environ.get(var)]
    missing = [name for name, found in DATA.items() if not found]
    if required and missing:
        raise pytest.UsageError(
            f"{required[0]} is set, but {', '.join(missing)} "
            f"{'is' if len(missing) == 1 else 'are'} not installed "
            f"({INSTALL})"
        )


def pytest_collection_modifyitems(config, items):
    for item in items:
        for marker, modules in DATA_MARKERS.items():
            missing = [m for m in modules if not DATA[m]]
            if marker in item.keywords and missing:
                item.add_marker(
                    pytest.mark.skip(
                        reason=f"{', '.join(missing)} not installed ({INSTALL})"  # noqa: E501
                    )
                )
                break


@pytest.fixture
def no_data(monkeypatch):
    """
    No data package installed (`datasets.bundled.package_root` finds
    none): what users get without the `data-open` and `data-nc` extras.
    """
    from brainspresso.datasets import bundled  # noqa: PLC0415

    monkeypatch.setattr(bundled, "package_root", lambda package: None)
