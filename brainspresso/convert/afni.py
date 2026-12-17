"""
Conversion of AFNI datasets (a `.HEAD` and `.BRIK` pair) to NIfTI.

An AFNI dataset is a text header (`<prefix>+<view>.HEAD`: attributes
`type`, `name`, `count`, then the values) and its data (`.BRIK`, or a
compressed `.BRIK.gz`). nibabel reads most of them (`nibabel.brikhead`),
but splits the header on blank lines: a string attribute that holds
some (the NIML `ATLAS_LABEL_TABLE` of an atlas, a long `HISTORY_NOTE`)
makes it fail. The header is parsed here instead (`parse_head`: a
string is the `count` characters after its opening quote, whatever they
hold),
then given to nibabel's `AFNIHeader` and `AFNIArrayProxy` (data type,
shape, scaling of each sub-brick, the RAS affine of the view).

* `afni_to_nifti`: a pair (paths, bytes or file objects) to NIfTI;
* `parse_head`, `volume_labels` (`BRICK_LABS`), `statistics`
  (`BRICK_STATAUX`: the statistic of each sub-brick and its parameters,
  `STATCODES`), `label_table` (`ATLAS_LABEL_TABLE`: value -> structure);
* `pair`, `sources`: the files of a dataset named by its `.HEAD` or its
  `.BRIK[.gz]` (the sources of its `Convert` action).

```python
afni_to_nifti("Do_Stats+orig.HEAD", "stats.nii.gz")   # .BRIK or .BRIK.gz
info = parse_head(Path("Do_AtlasSegm+orig.HEAD").read_bytes())
label_table(info)       # [(2, "8Bm"), (3, "11l"), ...]
```

Errors follow the contract of `convert.base` (`ConvertError`, the file
name first, the cause chained).
"""

from __future__ import annotations

import gzip
import io
import os
import re
import zlib
from pathlib import Path
from typing import IO, Mapping

import nibabel as nib
import numpy as np
from nibabel.brikhead import AFNIArrayProxy, AFNIHeader, AFNIImage

from brainspresso.convert.base import (
    ConvertError,
    check_size,
    input_errors,
    name_of,
)
from brainspresso.utils.log import LoggingOutputSuppressor

__all__ = [
    "STATCODES",
    "VIEWS",
    "afni_image",
    "afni_to_nifti",
    "ijk_to_dicom",
    "label_table",
    "pair",
    "parse_head",
    "sources",
    "statistics",
    "to_nifti",
    "volume_labels",
    "xform_code",
]

#: An attribute of a HEAD file (its values follow)
_ATTRIBUTE = re.compile(
    r"type\s*=\s*(?P<type>string|integer|float)-attribute\s*\n"
    r"\s*name\s*=\s*(?P<name>\S+)\s*\n"
    r"\s*count\s*=\s*(?P<count>\d+)[ \t]*\n?"
)
#: An entry of an `ATLAS_LABEL_TABLE` (NIML)
_POINT = re.compile(r"<ATLAS_POINT\b(?P<body>.*?)/>", re.S)
_FIELD = re.compile(r'(?P<key>\w+)\s*=\s*"(?P<value>[^"]*)"')

#: AFNI statistic codes (`BRICK_STATAUX`) -> (name, its parameters)
STATCODES: Mapping[int, tuple[str, tuple[str, ...]]] = {
    2: ("correlation", ("samples", "fit parameters", "orts")),
    3: ("t", ("degrees of freedom",)),
    4: (
        "F",
        ("numerator degrees of freedom", "denominator degrees of freedom"),
    ),
    5: ("z", ()),
    6: ("chi-squared", ("degrees of freedom",)),
    7: ("beta", ("a", "b")),
    8: ("binomial", ("trials", "probability")),
    9: ("gamma", ("shape", "scale")),
    10: ("Poisson", ("mean",)),
}
#: Attributes that `AFNIHeader` reads (the others are left out of it)
_NIBABEL = (
    "DATASET_RANK",
    "DATASET_DIMENSIONS",
    "BRICK_TYPES",
    "BRICK_FLOAT_FACS",
    "BYTEORDER_STRING",
    "ORIENT_SPECIFIC",
    "ORIGIN",
    "DELTA",
    "IJK_TO_DICOM_REAL",
    "TAXIS_FLOATS",
    "TAXIS_NUMS",
    "TEMPLATE_SPACE",
    "BRICK_LABS",
    "SCENE_DATA",
    "TYPESTRING",
)
#: Attributes that a dataset must have
_REQUIRED = (
    "DATASET_RANK",
    "DATASET_DIMENSIONS",
    "BRICK_TYPES",
    "ORIENT_SPECIFIC",
    "ORIGIN",
    "DELTA",
)


def _text(src: str | os.PathLike | bytes | IO[bytes]) -> str:
    """Read a HEAD file as text (bytes as Latin-1: a character a byte)."""
    if isinstance(src, (str, os.PathLike)):
        src = Path(src).read_bytes()
    elif not isinstance(src, (bytes, bytearray)):
        src = src.read()
    return bytes(src).decode("latin-1")


def parse_head(
    src: str | os.PathLike | bytes | IO[bytes], name: str | None = None
) -> dict:
    """
    Parse the attributes of an AFNI HEAD file.

    Parameters
    ----------
    src : path | bytes | file
        The HEAD file
    name : str, optional
        Its name in messages (default: that of `src`)

    Returns
    -------
    dict[str, str | int | float | list]
        Attribute -> value, as nibabel's `parse_AFNI_header` gives them:
        a string without its opening quote and its final `~` (the `~`
        that separate its parts are kept: `BRICK_LABS`); numbers as a
        list, or a scalar if there is one

    Raises
    ------
    ConvertError
        If an attribute cannot be read (a number that is not one, fewer
        values than its count, a string without its quote or its end),
        or if there is none
    """
    name = name or (
        name_of(src) if not isinstance(src, (bytes, bytearray)) else "<HEAD>"
    )
    with input_errors(name):
        text = _text(src)
    out: dict = {}
    pos = 0
    while True:
        match = _ATTRIBUTE.search(text, pos)
        if match is None:
            break
        kind, key, count = match["type"], match["name"], int(match["count"])
        pos = match.end()
        if kind == "string":
            start = text.find("'", pos)
            if start < 0 or text[pos:start].strip():
                raise ConvertError(
                    f"{name}: string attribute {key} does "
                    f"not start with a quote"
                )
            # (`count` characters, the last a `~`; `~` also separates the
            # parts of a string, `BRICK_LABS`: a count that does not end
            # on one runs to the next attribute instead)
            value = text[start + 1 : start + 1 + count]
            if count and value.endswith("~"):
                pos = start + 1 + count
            else:
                nxt = _ATTRIBUTE.search(text, start + 1)
                pos = nxt.start() if nxt else len(text)
                value = text[start + 1 : pos].rstrip()
                if not value.endswith("~"):
                    raise ConvertError(
                        f"{name}: string attribute {key} has no end (`~`)"
                    )
            out[key] = value.rstrip("~")
            continue
        nxt = _ATTRIBUTE.search(text, pos)
        values = text[pos : nxt.start() if nxt else len(text)].split()
        if len(values) < count:
            raise ConvertError(
                f"{name}: attribute {key} has {len(values)} "
                f"values for {count} declared"
            )
        cast = int if kind == "integer" else float
        try:
            numbers = [cast(v) for v in values[:count]]
        except ValueError as e:
            raise ConvertError(
                f"{name}: attribute {key} is not a list of {kind}s ({e})"
            ) from e
        out[key] = numbers[0] if len(numbers) == 1 else numbers
        pos = nxt.start() if nxt else len(text)
    if not out:
        raise ConvertError(f"{name}: not an AFNI header (no attribute)")
    return out


#: What a malformed header raises in the functions that read its
#: attributes (`ConvertError` naming the file instead)
_HEADER_ERRORS = (ValueError, TypeError, KeyError, IndexError, OverflowError)


def _bricks(info: Mapping, name: str) -> int:
    """Count the sub-bricks (`DATASET_RANK[1]`)."""
    rank = _as_list(info.get("DATASET_RANK", [3, 1]))
    n = int(rank[1]) if len(rank) > 1 else 1
    if n < 1:
        raise ConvertError(f"{name}: DATASET_RANK gives {n} sub-bricks")
    return n


def volume_labels(info: Mapping, name: str = "<AFNI>") -> list[str]:
    """
    Labels of the sub-bricks of a dataset (`BRICK_LABS`).

    Parameters
    ----------
    info : dict
        Its attributes (`parse_head`)
    name : str
        Its name in messages

    Returns
    -------
    list[str]
        One per sub-brick (`#<n>` where the header gives none)

    Raises
    ------
    ConvertError
        If `DATASET_RANK` is malformed (`<name>: ...`)
    """
    with input_errors(name, "malformed header", errors=_HEADER_ERRORS):
        n = _bricks(info, name)
        labels = (
            str(info.get("BRICK_LABS", "")).split("~")
            if info.get("BRICK_LABS")
            else []
        )
        labels += [""] * (n - len(labels))
        return [label or f"#{i}" for i, label in enumerate(labels[:n])]


def statistics(info: Mapping, name: str = "<AFNI>") -> list[dict | None]:
    """
    Give the statistic of each sub-brick of a dataset (`BRICK_STATAUX`).

    `BRICK_STATAUX` is a list of entries `index, code, n, p_1 ... p_n`
    (the sub-brick, its statistic code, `STATCODES`, and its parameters:
    degrees of freedom...).

    Parameters
    ----------
    info : dict
        Its attributes (`parse_head`)
    name : str
        Its name in messages

    Returns
    -------
    list[dict | None]
        One per sub-brick: `{"code": int, "statistic": str,
        "parameters": [float]}` (and `"parameter_names"` when the code is
        known), None for a sub-brick that is not a statistic

    Raises
    ------
    ConvertError
        If the attribute is truncated or malformed, or names a sub-brick
        that the dataset does not have (`<name>: ...`)
    """
    with input_errors(name, "malformed BRICK_STATAUX", errors=_HEADER_ERRORS):
        n = _bricks(info, name)
        out: list[dict | None] = [None] * n
        values = _as_list(info.get("BRICK_STATAUX", []))
        i = 0
        while i < len(values):
            if i + 3 > len(values):
                raise ConvertError(f"{name}: BRICK_STATAUX is truncated")
            index, code, count = (int(v) for v in values[i : i + 3])
            params = [float(v) for v in values[i + 3 : i + 3 + count]]
            if count < 0 or len(params) != count or not 0 <= index < n:
                raise ConvertError(
                    f"{name}: BRICK_STATAUX: invalid entry "
                    f"for sub-brick {index}"
                )
            stat, names = STATCODES.get(code, (f"code {code}", ()))
            entry = {"code": code, "statistic": stat, "parameters": params}
            if len(names) == len(params) and names:
                entry["parameter_names"] = list(names)
            out[index] = entry
            i += 3 + count
        return out


def label_table(info: Mapping, name: str = "<AFNI>") -> list[tuple[int, str]]:
    """
    Values and structures of an atlas (`ATLAS_LABEL_TABLE`).

    Parameters
    ----------
    info : dict
        Its attributes (`parse_head`)
    name : str
        Its name in messages

    Returns
    -------
    list[tuple[int, str]]
        `(value, structure)` of each `ATLAS_POINT` (its `VAL` and
        `STRUCT`), sorted by value; [] if the header has no table

    Raises
    ------
    ConvertError
        If an entry has no `VAL` or `STRUCT`, a value that is not an
        integer, or a value given twice
    """
    table = info.get("ATLAS_LABEL_TABLE")
    if not table:
        return []
    out: dict[int, str] = {}
    for point in _POINT.finditer(str(table)):
        fields = {m["key"]: m["value"] for m in _FIELD.finditer(point["body"])}
        if "VAL" not in fields or "STRUCT" not in fields:
            raise ConvertError(
                f"{name}: ATLAS_LABEL_TABLE: an ATLAS_POINT "
                f"without VAL or STRUCT"
            )
        try:
            value = int(fields["VAL"])
        except ValueError as e:
            raise ConvertError(
                f"{name}: ATLAS_LABEL_TABLE: VAL "
                f"{fields['VAL']!r} is not an integer"
            ) from e
        if value in out:
            raise ConvertError(
                f"{name}: ATLAS_LABEL_TABLE: value {value} given twice"
            )
        out[value] = fields["STRUCT"]
    return sorted(out.items())


def _as_list(value) -> list:
    return list(value) if isinstance(value, (list, tuple)) else [value]


def _data(src: str | os.PathLike | bytes | IO[bytes]) -> bytes:
    """Read a BRIK file, decompressed (gzip magic)."""
    if isinstance(src, (str, os.PathLike)):
        data = Path(src).read_bytes()
    elif isinstance(src, (bytes, bytearray)):
        data = bytes(src)
    else:
        data = src.read()
    if data[:2] == b"\x1f\x8b":
        data = gzip.decompress(data)
    return data


def ijk_to_dicom(info: Mapping, name: str = "<AFNI>") -> list[float]:
    """
    Compute the voxel-to-DICOM (LPS+) matrix of a header without one.

    From `ORIENT_SPECIFIC` (the DICOM axis of each voxel axis: codes
    0-1 x, 2-3 y, 4-5 z), `DELTA` (signed voxel sizes, in that axis's
    DICOM direction) and `ORIGIN` (the DICOM coordinate of the first
    voxel along it), as AFNI writes `IJK_TO_DICOM_REAL` (older headers
    have none).

    Returns
    -------
    list[float]
        The 3x4 matrix, row by row (12 values)

    Raises
    ------
    ConvertError
        If the orientation is not a permutation of the three axes
    """
    with input_errors(
        name,
        "malformed ORIENT_SPECIFIC, DELTA or ORIGIN",
        errors=_HEADER_ERRORS,
    ):
        orient = [int(v) for v in _as_list(info["ORIENT_SPECIFIC"])][:3]
        delta = [float(v) for v in _as_list(info["DELTA"])][:3]
        origin = [float(v) for v in _as_list(info["ORIGIN"])][:3]
    axes = [code // 2 for code in orient]
    if (
        len(axes) != 3
        or sorted(axes) != [0, 1, 2]
        or not all(0 <= c <= 5 for c in orient)
        or len(delta) != 3
        or len(origin) != 3
    ):
        raise ConvertError(
            f"{name}: invalid ORIENT_SPECIFIC {orient} (or DELTA, ORIGIN)"
        )
    matrix = np.zeros((3, 4))
    for i, axis in enumerate(axes):
        matrix[axis, i] = delta[i]
        matrix[axis, 3] = origin[i]
    return [float(v) for v in matrix.ravel()]


def afni_image(
    head: str | os.PathLike | bytes | IO[bytes] | Mapping,
    brik: str | os.PathLike | bytes | IO[bytes],
    name: str = "<AFNI>",
) -> AFNIImage:
    """
    Read an AFNI dataset (with nibabel, from the header parsed here).

    Parameters
    ----------
    head : path | bytes | file | dict
        Its HEAD file, or its attributes (`parse_head`)
    brik : path | bytes | file
        Its BRIK file (compressed with gzip or not)
    name : str
        Its name in messages

    Returns
    -------
    nibabel.brikhead.AFNIImage
        Its data read in memory, as stored (unscaled: the factors of its
        sub-bricks are `image.header.get_data_scaling()`, None if none)

    Raises
    ------
    ConvertError
        If the header or the data cannot be read, or the data is shorter
        than the header says
    """
    info = dict(head) if isinstance(head, Mapping) else parse_head(head, name)
    missing = [k for k in _REQUIRED if k not in info]
    if missing:
        raise ConvertError(
            f"{name}: not an AFNI dataset header (no {', '.join(missing)})"
        )
    info.setdefault("BYTEORDER_STRING", "")
    with input_errors(
        name,
        errors=(
            OSError,
            EOFError,
            ValueError,
            KeyError,
            IndexError,
            TypeError,
            OverflowError,
            zlib.error,
            nib.spatialimages.HeaderDataError,
            nib.spatialimages.ImageDataError,
        ),
    ):
        if "IJK_TO_DICOM_REAL" not in info:
            info["IJK_TO_DICOM_REAL"] = info.get(
                "IJK_TO_DICOM"
            ) or ijk_to_dicom(info, name)
        header = AFNIHeader({k: v for k, v in info.items() if k in _NIBABEL})
        header.info = info
        data = _data(brik)
        check_size(
            name,
            header.get_data_shape(),
            header.get_data_dtype().itemsize,
            len(data),
            field="DATASET_DIMENSIONS",
        )
        proxy = AFNIArrayProxy(io.BytesIO(data), header.copy(), mmap=False)
        # (as stored: the factors of its sub-bricks are those of the
        # header, `get_data_scaling`, applied by `to_nifti`)
        image = AFNIImage(
            proxy.get_unscaled(), header.get_affine(), header=header
        )
    return image


#: AFNI view (`SCENE_DATA[0]`) -> its name
VIEWS = {0: "orig", 1: "acpc", 2: "tlrc"}


def xform_code(info: Mapping) -> int:
    """
    Give the NIfTI sform/qform code of the view of a dataset.

    The view is `SCENE_DATA[0]` (0 `+orig`, 1 `+acpc`, 2 `+tlrc`), else
    that of `TEMPLATE_SPACE` (`ORIG`, `ACPC`, else a template):

    * `+orig`: 1, scanner (the coordinates of the acquisition);
    * `+acpc`: 2, aligned (aligned to the AC-PC line: an anatomical
      frame of the subject, not a template);
    * `+tlrc`: by `TEMPLATE_SPACE`, 3 (Talairach) for `TLRC`, 4 (MNI
      152) for `MNI*`, else 5 (another template: NIfTI's
      `NIFTI_XFORM_TEMPLATE_OTHER`), which a macaque template (`D99`,
      `NMT`) is, as is a `+tlrc` view whose template is not said.

    Parameters
    ----------
    info : dict
        Its attributes (`parse_head`)

    Returns
    -------
    int
    """
    space = str(info.get("TEMPLATE_SPACE") or "").strip().upper()
    scene = _as_list(info.get("SCENE_DATA", []))
    try:
        view = VIEWS.get(int(scene[0])) if scene else None
    except (TypeError, ValueError):
        view = None
    if view is None:
        view = {"ORIG": "orig", "ACPC": "acpc", "": "orig"}.get(space, "tlrc")
    if view == "orig":
        return 1
    if view == "acpc":
        return 2
    if space in ("TLRC", "TT_N27", "TALAIRACH"):
        return 3
    return 4 if space.startswith("MNI") else 5


def to_nifti(image: AFNIImage) -> nib.Nifti1Image:
    """
    Convert an AFNI image to NIfTI.

    Its data (a single sub-brick: 3D) in the data type it is stored in;
    the factors of its sub-bricks (`BRICK_FLOAT_FACS`): one for all of
    them, the NIfTI scale (`scl_slope`) of the stored data; several,
    the data scaled, as float32 (NIfTI has one scale per image). Its RAS
    affine as sform and qform, with the code of its view
    (`xform_code`); units mm.

    Parameters
    ----------
    image : AFNIImage
        As `afni_image` reads it (unscaled)

    Returns
    -------
    nib.Nifti1Image
    """
    data = np.asarray(image.dataobj)
    scaling = image.header.get_data_scaling()
    slope = None
    if scaling is not None:
        factors = np.unique(scaling)
        if len(factors) == 1:
            slope = float(factors[0])
        else:
            data = (data * np.asarray(scaling, np.float64)).astype(np.float32)
    if data.ndim == 4 and data.shape[3] == 1:
        data = data[..., 0]
    out = nib.Nifti1Image(data, image.affine)
    out.header.set_data_dtype(data.dtype)
    if slope is not None:
        out.header.set_slope_inter(slope, 0.0)
    out.header.set_xyzt_units("mm")
    code = xform_code(image.header.info)
    out.set_sform(image.affine, code=code)
    out.set_qform(image.affine, code=code)
    return out


def companions(path: str | os.PathLike) -> list[Path]:
    """List the `.BRIK` and `.BRIK.gz` names of a HEAD (both cases)."""
    path = Path(path)
    stem = (
        path.name[: -len(".HEAD")]
        if path.name.upper().endswith(".HEAD")
        else path.name
    )
    upper = path.suffix.isupper()
    names = [
        f"{stem}.BRIK",
        f"{stem}.BRIK.gz",
        f"{stem}.brik",
        f"{stem}.brik.gz",
    ]
    if not upper:
        names = names[2:] + names[:2]
    return [path.with_name(n) for n in names]


def pair(path: str | os.PathLike) -> tuple[Path, Path]:
    """
    Give the `.HEAD` and `.BRIK[.gz]` of a dataset named by either.

    Parameters
    ----------
    path : path
        Its HEAD, BRIK or BRIK.gz

    Returns
    -------
    head, brik : Path
        The two files (the BRIK that exists: plain, else compressed; if
        none does, the plain name, for the message of the error)
    """
    path = Path(path)
    lower = path.name.lower()
    if lower.endswith((".brik", ".brik.gz")):
        stem = (
            path.name[: -len(".BRIK.gz")]
            if lower.endswith(".gz")
            else path.name[: -len(".BRIK")]
        )
        ext = (
            ".HEAD"
            if path.name[len(stem) + 1 : len(stem) + 5].isupper()
            else ".head"
        )
        return path.with_name(stem + ext), path
    found = [p for p in companions(path) if p.exists()]
    return path, found[0] if found else companions(path)[0]


def sources(path: str | os.PathLike) -> list[Path]:
    """
    List the files of a dataset (the sources of its conversion).

    Parameters
    ----------
    path : path
        Its HEAD or BRIK

    Returns
    -------
    list[Path]
        `path`, then the other file if it exists
    """
    path = Path(path)
    head, brik = pair(path)
    other = brik if head == path else head
    return [path, other] if other.exists() else [path]


def afni_to_nifti(
    src: str | os.PathLike | bytes | IO[bytes],
    dst: str | os.PathLike,
    *,
    brik: str | os.PathLike | bytes | IO[bytes] | None = None,
    name: str | None = None,
) -> nib.Nifti1Image:
    """
    Convert an AFNI dataset to NIfTI.

    Parameters
    ----------
    src : path | bytes | file
        Its HEAD file (or, with a path, its BRIK: the HEAD next to it)
    dst : path
        Output `.nii` or `.nii.gz` file
    brik : path | bytes | file, optional
        Its BRIK (default: next to the HEAD path, `pair`)
    name : str, optional
        Its name in messages (default: that of `src`)

    Returns
    -------
    nib.Nifti1Image
        The image written (`to_nifti`)

    Raises
    ------
    ConvertError
        If the dataset cannot be read (nothing is written); an error
        writing `dst` passes through
    """
    if brik is None:
        if not isinstance(src, (str, os.PathLike)):
            raise TypeError(
                "afni_to_nifti: give the BRIK of a HEAD that is not a path"
            )
        src, brik = pair(src)
    name = name or name_of(
        src if not isinstance(src, (bytes, bytearray)) else brik
    )
    out = to_nifti(afni_image(src, brik, name))
    with LoggingOutputSuppressor("nibabel.global"):
        nib.save(out, str(dst))
    return out
