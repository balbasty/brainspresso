"""
Curated participants tables of the PRIME-DE collections (CC BY-NC-SA 4.0).

`tables/<site>/participants.tsv` (and `sessions.tsv`), one folder per
collection of brainspresso (`brainspresso.datasets.indi.prime`).
"""
from __future__ import annotations

from importlib.resources import files

__all__ = ["TABLES", "__version__", "table"]

#: Version of the tables (that of `pyproject.toml`)
__version__ = "0.4.0"

#: Folder of the tables
TABLES = files(__name__) / "tables"


def table(site: str, name: str = "participants.tsv"):
    """
    Return a table of a collection.

    Parameters
    ----------
    site : str
        The collection (`ecnu`)
    name : str
        The table (`participants.tsv`, `sessions.tsv`)

    Returns
    -------
    Traversable | None
        None if the package has no such table
    """
    path = TABLES / site / name
    return path if path.is_file() else None
