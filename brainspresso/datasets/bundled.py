"""
Third-party tables bundled in the optional data packages.

Data under a licence other than brainspresso's (MIT) is not part of the
brainspresso package: it is in one of two packages of its own, split by
licence class (`packages/` of the repository; `docs/licences.md`):

* `brainspresso-data-open` (`brainspresso_data_open`, the `data-open`
  extra): licences that allow commercial use (IXI, FreeSurfer lookup
  tables, PRIME-DE MADI@700);
* `brainspresso-data-nc` (`brainspresso_data_nc`, the `data-nc` extra):
  non-commercial licences (FCON1000, Bullitt, ABIDE dictionaries, the
  other PRIME-DE collections).

Every reader looks a file up with `bundled_table` and falls back
gracefully when it is missing (no error: a note that names the extra,
`missing_note`, and a degraded output, such as a participants table
that lists the subjects on disk only).

```python
bundled_table("open", "ixi/IXI.xls")    # Path, or None
missing_note("nc", "participants table for ohsu")
# "no participants table for ohsu from the brainspresso-data-nc
#  package (`data-nc` extra) (install it with: pip install ...)"
```

Templates folders of datasets whose files moved to a data package are
declared in `TEMPLATES` (`template_resource`): `RoastContext.resource`
finds these files in the data package when neither `sourcedata/` nor
the templates hold them, and `roast.copy_templates` turns those that it
cannot find into one note.
"""

from __future__ import annotations

import fnmatch
import importlib
from dataclasses import dataclass
from pathlib import Path, PurePosixPath

__all__ = [
    "DataPackage",
    "PACKAGES",
    "TEMPLATES",
    "bundled_table",
    "describe",
    "install_hint",
    "missing_note",
    "package_root",
    "package_version",
    "template_missing",
    "template_package",
    "template_resource",
]


@dataclass(frozen=True)
class DataPackage:
    """
    A data package of brainspresso.

    Parameters
    ----------
    distribution : str
        Its name on PyPI (`brainspresso-data-nc`)
    module : str
        Its import name (`brainspresso_data_nc`)
    extra : str
        The extra of brainspresso that installs it (`data-nc`)
    version : str
        The version that has every table this brainspresso reads (that
        of the extra, `setup.cfg`)
    """

    distribution: str
    module: str
    extra: str
    version: str

    @property
    def folder(self) -> str:
        """Its folder in a checkout of brainspresso (`packages/<dist>`)."""
        return f"packages/{self.distribution}"


#: The data packages: key -> package
PACKAGES: dict[str, DataPackage] = {
    "open": DataPackage(
        "brainspresso-data-open",
        "brainspresso_data_open",
        "data-open",
        "0.1.0",
    ),
    "nc": DataPackage(
        "brainspresso-data-nc", "brainspresso_data_nc", "data-nc", "0.6.0"
    ),
}

#: Templates folders (relative to the brainspresso package) whose files
#: moved to a data package: folder -> (package, folder in the package,
#: patterns of the moved files, relative to the templates folder)
TEMPLATES: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "datasets/ixi/templates": (
        "open",
        "ixi",
        ("IXI.xls", "bvals.txt", "bvecs.txt"),
    ),
    "datasets/bullitt/templates": ("nc", "bullitt", ("participants.tsv",)),
    "datasets/indi/abide/i/templates": (
        "nc",
        "abide/i",
        ("phenotype/*.json",),
    ),
    "datasets/indi/abide/ii/templates": (
        "nc",
        "abide/ii",
        ("phenotype/*.json",),
    ),
}


def package_root(package: str) -> Path | None:
    """
    Folder of an installed data package.

    Parameters
    ----------
    package : {"open", "nc"}
        The data package

    Returns
    -------
    Path | None
        None if it is not installed
    """
    try:
        module = importlib.import_module(PACKAGES[package].module)
    except ImportError:
        return None
    return Path(str(module.ROOT))


def package_version(package: str) -> str | None:
    """Version of an installed data package (None: not installed)."""
    if package_root(package) is None:
        return None
    module = importlib.import_module(PACKAGES[package].module)
    return getattr(module, "__version__", "0.0.0")


def bundled_table(package: str, path: str) -> Path | None:
    """
    A file of a data package.

    Parameters
    ----------
    package : {"open", "nc"}
        The data package
    path : str
        The file, in the package (`ixi/IXI.xls`)

    Returns
    -------
    Path | None
        None if the package is not installed or has no such file
    """
    root = package_root(package)
    if root is None:
        return None
    out = root.joinpath(*PurePosixPath(path).parts)
    return out if out.is_file() else None


def describe(package: str) -> str:
    """
    What a data package is, in messages and help.

    "the brainspresso-data-nc package (`data-nc` extra)"
    """
    p = PACKAGES[package]
    return f"the {p.distribution} package (`{p.extra}` extra)"


def install_hint(package: str) -> str:
    """How to install a data package (from PyPI, or from a checkout)."""
    p = PACKAGES[package]
    return (
        f'pip install "brainspresso[{p.extra}]" (from a checkout: '
        f"pip install ./{p.folder})"
    )


def _version(text: str) -> tuple[int, ...]:
    """A version as numbers (`0.2.0` -> (0, 2, 0); other parts 0)."""
    return tuple(int(p) if p.isdigit() else 0 for p in text.split(".")[:3])


def missing_note(package: str, what: str) -> str:
    """
    Why a bundled file is missing, and what to do.

    Parameters
    ----------
    package : {"open", "nc"}
        The data package that holds it
    what : str
        What is missing ("participants table for ohsu")

    Returns
    -------
    str
        "install it" without the data package; "upgrade it" when the
        package installed has no such file (with the version that
        brainspresso needs, if the one installed is older)
    """
    p = PACKAGES[package]
    version = package_version(package)
    if version is None:
        return (
            f"no {what} from {describe(package)} (install it with: "
            f"{install_hint(package)})"
        )
    older = _version(version) < _version(p.version)
    return (
        f"{p.distribution} {version} has no {what}: upgrade it"
        + (f" (brainspresso needs {p.version} or later)" if older else "")
        + f" with: {install_hint(package)}"
    )


def template_package(
    templates: str | Path | None,
) -> tuple[str, str, tuple[str, ...]] | None:
    """
    The data package of the moved files of a templates folder.

    Parameters
    ----------
    templates : path | None
        A templates folder (`RoastContext.templates`)

    Returns
    -------
    (package, folder, patterns) | None
        None if it is not a templates folder of brainspresso whose files
        moved (`TEMPLATES`: a path that ends with
        `brainspresso/<folder>`)
    """
    if templates is None:
        return None
    # (by the end of its path, not its place: a context pickled for a
    # worker process may name the templates of another copy of the
    # package, an installed one or a checkout, than the one it imports)
    path = PurePosixPath(Path(templates).resolve().as_posix())
    for folder, found in TEMPLATES.items():
        parts = ("brainspresso", *PurePosixPath(folder).parts)
        if path.parts[-len(parts) :] == parts:
            return found
    return None


def _moved(patterns: tuple[str, ...], name: str) -> bool:
    return any(fnmatch.fnmatchcase(name, p) for p in patterns)


def template_resource(templates: str | Path | None, name: str) -> Path | None:
    """
    A file of a templates folder that moved to a data package.

    Parameters
    ----------
    templates : path | None
        The templates folder of a dataset
    name : str
        The file, relative to it (`phenotype/adir.json`)

    Returns
    -------
    Path | None
        Its copy in the data package; None if it did not move, or the
        package is not installed or has no such file
    """
    found = template_package(templates)
    name = PurePosixPath(name).as_posix()
    if found is None or not _moved(found[2], name):
        return None
    package, folder, _ = found
    return bundled_table(package, f"{folder}/{name}")


def template_missing(templates: str | Path | None, name: str) -> str | None:
    """
    The package of a moved template file (None: the file did not move).

    For the notes of `roast.copy_templates`: a file that moved and is
    missing is a note naming the extra, not an error.
    """
    found = template_package(templates)
    if found is None or not _moved(found[2], PurePosixPath(name).as_posix()):
        return None
    return found[0]
