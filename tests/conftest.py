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
    monkeypatch.setenv("BRAINSPRESSO_CONFIG_HOME",
                       str(base / "no-config-home"))
    monkeypatch.setenv("BDP_PATH", str(base / "no-config-root"))
    for var in list(os.environ):
        if var.startswith("BRAINSPRESSO_OPT_"):
            monkeypatch.delenv(var)


#: Whether the curated PRIME-DE tables are installed (the `prime-data`
#: extra, `packages/brainspresso-prime-data`)
PRIME_DATA = importlib.util.find_spec("brainspresso_prime_data") is not None
#: Set (CI, which installs them): a missing data package is an error,
#: not a skip, so that the tests that need it always run there
REQUIRE_PRIME_DATA = "BRAINSPRESSO_REQUIRE_PRIME_DATA"


def pytest_configure(config):
    config.addinivalue_line(
        "markers", "requires_prime_data: needs the curated PRIME-DE "
        "tables (brainspresso_prime_data); skipped without them, unless "
        f"{REQUIRE_PRIME_DATA} is set")
    if os.environ.get(REQUIRE_PRIME_DATA) and not PRIME_DATA:
        raise pytest.UsageError(
            f"{REQUIRE_PRIME_DATA} is set, but brainspresso_prime_data is "
            f"not installed (pip install ./packages/brainspresso-prime-data)")


def pytest_collection_modifyitems(config, items):
    if PRIME_DATA:
        return
    skip = pytest.mark.skip(reason="brainspresso_prime_data is not "
                                   "installed (the prime-data extra)")
    for item in items:
        if "requires_prime_data" in item.keywords:
            item.add_marker(skip)
