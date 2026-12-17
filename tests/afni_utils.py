"""
Synthetic AFNI datasets (HEAD and BRIK), written by hand.

nibabel reads AFNI datasets but does not write them: `afni_dataset`
writes the attributes that AFNI writes (and nibabel reads), in AFNI's
text format, and the data of each sub-brick in turn (x fastest).
"""

import gzip

import numpy as np

#: AFNI `BRICK_TYPES` of the data types
BRICK_TYPES = {
    np.dtype("uint8"): 0,
    np.dtype("int16"): 1,
    np.dtype("float32"): 3,
}


def attribute(name: str, value) -> str:
    """An attribute of a HEAD file (str, list of int or of float)."""
    if isinstance(value, str):
        return (
            f"type = string-attribute\nname = {name}\n"
            f"count = {len(value) + 1}\n'{value}~\n"
        )
    values = list(value)
    if all(isinstance(v, (int, np.integer)) for v in values):
        kind, text = "integer", " ".join(str(int(v)) for v in values)
    else:
        kind, text = "float", " ".join(repr(float(v)) for v in values)
    return (
        f"type = {kind}-attribute\nname = {name}\n"
        f"count = {len(values)}\n {text}\n"
    )


def label_table_niml(table: dict) -> str:
    """An `ATLAS_LABEL_TABLE` (NIML, with the blank lines of AFNI)."""
    points = "".join(
        f'\n<ATLAS_POINT\n data_type="atlas_point"\n STRUCT="{name}"\n'
        f' VAL="{value}"\n OKEY="{value}"\n GYoAR="0"\n'
        f' COG="0 0 0"\n/>\n'
        for value, name in table.items()
    )
    return (
        f'<atlas_point_list\n ni_form="ni_group">\n{points}\n'
        f"</atlas_point_list>"
    )


def afni_dataset(
    prefix: str,
    data,
    *,
    delta=(2.0, 2.0, 2.0),
    origin=(-1.0, -1.0, -1.0),
    orient=(1, 2, 4),
    labels=None,
    stataux=None,
    table=None,
    gz=False,
    matrix=True,
    extra=None,
) -> dict[str, bytes]:
    """
    The HEAD and BRIK of an AFNI dataset (`<prefix>+orig.*`).

    Parameters
    ----------
    prefix : str
        Its name (`Do_Stats`)
    data : array (x, y, z[, n])
        Its sub-bricks (uint8, int16 or float32)
    delta, origin, orient : sequence
        `DELTA`, `ORIGIN`, `ORIENT_SPECIFIC` (default: RAS+, 2 mm)
    labels : list[str]
        `BRICK_LABS`
    stataux : list[float]
        `BRICK_STATAUX`
    table : dict[int, str]
        `ATLAS_LABEL_TABLE` (value -> structure)
    gz : bool
        `.BRIK.gz`
    matrix : bool
        Write `IJK_TO_DICOM_REAL` (else the reader computes it)
    extra : dict
        Other attributes

    Returns
    -------
    dict[str, bytes]
        File name -> content
    """
    data = np.asarray(data)
    if data.ndim == 3:
        data = data[..., None]
    nx, ny, nz, n = data.shape
    attrs = {
        "HISTORY_NOTE": "[test] 3dcalc -prefix x\\n[test] 3dcopy x y",
        "TYPESTRING": "3DIM_HEAD_ANAT" if n == 1 else "3DIM_HEAD_FUNC",
        "DATASET_RANK": [3, n, 0, 0, 0, 0, 0, 0],
        "DATASET_DIMENSIONS": [nx, ny, nz, 0, 0],
        "ORIENT_SPECIFIC": list(orient),
        "ORIGIN": [float(x) for x in origin],
        "DELTA": [float(x) for x in delta],
        "BRICK_TYPES": [BRICK_TYPES[data.dtype]] * n,
        "BRICK_FLOAT_FACS": [0.0] * n,
        "BYTEORDER_STRING": "LSB_FIRST",
        "TEMPLATE_SPACE": "ORIG",
    }
    if matrix:
        m = np.zeros((3, 4))
        for i, code in enumerate(orient):
            m[code // 2, i] = delta[i]
            m[code // 2, 3] = origin[i]
        attrs["IJK_TO_DICOM_REAL"] = [float(v) for v in m.ravel()]
    if labels is not None:
        attrs["BRICK_LABS"] = "~".join(labels)
    if stataux is not None:
        attrs["BRICK_STATAUX"] = [float(v) for v in stataux]
    if table is not None:
        attrs["ATLAS_LABEL_TABLE"] = label_table_niml(table)
    attrs.update(extra or {})
    head = "\n".join(attribute(k, v) for k, v in attrs.items())
    brik = b"".join(
        data[..., i].astype(data.dtype.newbyteorder("<")).tobytes(order="F")
        for i in range(n)
    )
    if gz:
        brik = gzip.compress(brik, mtime=0)
    ext = ".BRIK.gz" if gz else ".BRIK"
    return {
        f"{prefix}+orig.HEAD": ("\n" + head).encode("latin-1"),
        f"{prefix}+orig{ext}": brik,
    }


def write_dataset(folder, prefix: str, data, **options):
    """Write an AFNI dataset in a folder; return the path of its HEAD."""
    folder.mkdir(parents=True, exist_ok=True)
    for name, content in afni_dataset(prefix, data, **options).items():
        (folder / name).write_bytes(content)
    return folder / f"{prefix}+orig.HEAD"
