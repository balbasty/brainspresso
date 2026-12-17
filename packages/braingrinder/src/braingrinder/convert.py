"""
Conversions between file formats, by extension.

The kitchen converts an input that a tool cannot read when it stages it,
and an output to the extension of its destination when it serves it.
`register(".mgz", ".nii.gz")(fn)` adds a converter `fn(src, dst)`.
"""

from __future__ import annotations

import csv
import gzip
import os
import shutil
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

__all__ = ["convert", "extension", "register", "with_extension"]

#: Extensions of two parts (besides `<ext>.gz`)
_DOUBLE = (".ome.tif", ".ome.zarr", ".dtseries.nii", ".dscalar.nii")

#: Converters, by (source extension, destination extension)
CONVERTERS: dict[tuple[str, str], Callable[[Any, Path], None]] = {}


def extension(name: str | os.PathLike) -> str:
    """Return the extension of a name: `.nii.gz`, `.nii`, `.ome.tif`..."""
    name = os.path.basename(os.fspath(name))
    for ext in _DOUBLE:
        if name.endswith(ext):
            return ext
    stem, ext = os.path.splitext(name)
    if ext == ".gz":
        ext = os.path.splitext(stem)[1] + ext
    return ext


def with_extension(path: Path, ext: str) -> Path:
    """Return a path with another extension."""
    old = extension(path)
    stem = path.name[: len(path.name) - len(old)] if old else path.name
    return path.with_name(stem + ext)


def register(src: str, dst: str) -> Callable:
    """Register a converter from one extension to another."""

    def decorate(fn: Callable[[Any, Path], None]) -> Callable:
        CONVERTERS[(src, dst)] = fn
        return fn

    return decorate


def copy(src: Any, dst: Path) -> None:  # noqa: ANN401
    """Copy a file (local or not) to a local path."""
    with src.open("rb") as r, open(dst, "wb") as w:
        shutil.copyfileobj(r, w)


def convert(src: Any, dst: Path) -> None:  # noqa: ANN401
    """
    Write `src` at `dst`, converted to the extension of `dst`.

    Raises
    ------
    ValueError
        If no converter goes from one extension to the other
    """
    a, b = extension(src.name), extension(dst.name)
    if a == b:
        return copy(src, dst)
    fn = CONVERTERS.get((a, b))
    if fn is None:
        raise ValueError(f"no converter from {a} to {b} ({src} -> {dst})")
    fn(src, dst)


def _gzip(src: Any, dst: Path) -> None:  # noqa: ANN401
    with src.open("rb") as r, gzip.open(dst, "wb") as w:
        shutil.copyfileobj(r, w)


def _gunzip(src: Any, dst: Path) -> None:  # noqa: ANN401
    with (
        src.open("rb") as r,
        gzip.GzipFile(fileobj=r) as z,
        open(dst, "wb") as w,
    ):
        shutil.copyfileobj(z, w)


for _ext in (".nii", ".tsv", ".json"):
    register(_ext, _ext + ".gz")(_gzip)
    register(_ext + ".gz", _ext)(_gunzip)


def _csv_to_tsv(src: Any, dst: Path) -> None:  # noqa: ANN401
    with src.open("r", newline="") as r, open(dst, "w", newline="") as w:
        csv.writer(w, delimiter="\t", lineterminator="\n").writerows(
            csv.reader(r)
        )


register(".csv", ".tsv")(_csv_to_tsv)


def _nibabel(src: Any, dst: Path) -> None:  # noqa: ANN401
    import nibabel  # noqa: PLC0415 (optional: only for these conversions)

    try:
        path = os.fspath(src)
    except TypeError:  # not a local file: copy it
        with tempfile.TemporaryDirectory() as tmp:
            local = Path(tmp) / src.name
            copy(src, local)
            nibabel.save(nibabel.load(local), os.fspath(dst))
        return
    nibabel.save(nibabel.load(path), os.fspath(dst))


for _a, _b in (
    (".mgz", ".nii.gz"),
    (".mgz", ".nii"),
    (".nii.gz", ".mgz"),
    (".nii", ".mgz"),
):
    register(_a, _b)(_nibabel)
