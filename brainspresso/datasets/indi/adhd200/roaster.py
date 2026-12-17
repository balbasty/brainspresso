"""
ADHD-200: write the metadata of the harvested images.

Harvest saves the images with BIDS names, in the raw dataset (or, with
`--no-bids`, in `sourcedata/`, from which roast copies them). Roast
writes what they lack: sidecars, participants and dataset files.

Expected input
--------------
ADHD-200/sourcedata/
    sub2site.json                           (subject -> site)
    [<site>/]<site>[_TestRelease]_phenotypic.csv
    RawDataBIDS/<site>/participants.tsv
    RawDataBIDS/<site>/[acq-<n>_]T1w.json
    RawDataBIDS/<site>/task-rest*_bold.json
    sub-<id>/ses-<n>/...                    (`--no-bids`: the images)

Output (study layout)
---------------------
ADHD-200/rawbids/
    README, dataset_description.json, participants.{tsv,json}
    sub-{07d}/ses-<n>/anat/sub-{07d}_ses-<n>_T1w.{nii.gz,json}
    sub-{07d}/ses-<n>/func/sub-{07d}_ses-<n>_task-rest_run-<n>_bold.{nii.gz,json}
ADHD-200/derivatives/adhd200-freesurfer/   (key `fs`)
    atlas-*_dseg.tsv
    sub-{07d}/anat/...      (`freesurfer.bidsify` of
                             `sourcedata/freesurfer-5.3/<id>/`)

Participants: `RawDataBIDS/<site>/participants.tsv` (every subject), and
the CSV files for the values that it lacks (the two never differ).

Sidecars: the protocols of a site are its JSON files. That of an image is
the one whose slices and repetition time are those of its header
(`find_protocol`); an image of another geometry only gets the fields that
describe the scanner (`SCANNER`), and its repetition time. Fields are
converted to BIDS (`convert_protocol`): the source has numbers as text
(`"3T"`), misspelt names and values that are not parameters.
"""  # noqa: E501

from __future__ import annotations

import re
from functools import partial
from logging import getLogger
from pathlib import Path
from typing import Iterator, Mapping

import nibabel as nib

from brainspresso.actions import Action, CopyBytes, Fail, WriteJSON
from brainspresso.bids.keys import KeyAliases
from brainspresso.freesurfer import bidsify as fs
from brainspresso.roast import (
    RoastContext,
    copy_templates,
    subject_shards,
)
from brainspresso.roast.run import python_api
from brainspresso.roast.tables import (
    NANS,
    Table,
    read_csv,
    table_action,
)
from brainspresso.utils.io import read_json, write_json
from brainspresso.utils.path import sorted_paths

lg = getLogger(__name__)

__all__ = ["KEYS", "roast", "roast_adhd200"]

TEMPLATES = Path(__file__).parent / "templates"
SITES_JSON = "sub2site.json"
BIDS = "RawDataBIDS"
WIDTH = 7  # subject labels: `sub-0026001`

FS_NAME = "adhd200-freesurfer"
FS_VERSION = (5, 3)
FS_FOLDER = "freesurfer-5.3"

KEYS = KeyAliases(
    {
        "all": {
            "meta": {"meta", "pheno"},
            "raw": {"T1w", "rest"},
            "derivatives": {"fs"},
        }
    },
    bids={
        "T1w": {"datatype": ["anat"], "suffix": ["T1w"]},
        "rest": {"datatype": ["func"], "suffix": ["bold"]},
    },
    folders={"fs": [f"derivatives/{FS_NAME}"]},
)

#: Images: name after `sub-<id>_ses-<n>_` -> key
IMAGE = re.compile(
    r"sub-(?P<sub>\d+)_ses-\d+_(?:(?P<T1w>T1w)|task-rest_"
    r"run-\d+_(?P<rest>bold))\.nii\.gz"
)


def roast_adhd200(ctx: RoastContext) -> Iterator:
    """
    Roast ADHD-200 (the roaster of the bucket).

    Parameters
    ----------
    ctx : RoastContext
        Context of the roast

    Yields
    ------
    Action | Shard
        Metadata actions, then one shard per subject
    """
    if ctx.wants("meta") or ctx.wants("pheno"):
        yield from roast_meta(ctx)
    if ctx.wants("fs"):
        yield from roast_freesurfer(ctx)
    if not ctx.wants_any(("T1w", "rest")):
        return
    subjects = find_subjects(ctx)
    if not subjects:
        yield Fail(
            "no image found (harvest `--keys raw` first)",
            name="raw",
            tag="subjects",
        )
        return
    path = ctx.source / SITES_JSON
    if not path.is_file():
        yield Fail(
            f"{SITES_JSON} not found (harvest `--keys meta`)",
            name=SITES_JSON,
            tag="subjects",
        )
        return
    sites = read_json(path)
    yield from subject_shards(
        ctx,
        sorted(subjects),
        roast_subject,
        sites,
        inputs=lambda sub: [
            *subject_images(ctx, sub),
            *protocol_files(ctx, sites.get(sub)),
        ],
        scope_keys=("T1w", "rest"),
    )


# ----------------------------------------------------------------------
#   Participants
# ----------------------------------------------------------------------

#: Values that mean "missing" (`pending`: diagnoses not released)
MISSING = NANS | {"-999", "-999.0", "pending", "withheld", "N/A", "n/a"}

#: Columns: those of the tables of the BIDS copy, then of the CSV files
COLUMNS = {
    "participant_id": ("participant_id", "ScanDir ID", "ScanDirID"),
    "site": "site_name",  # (added by `read_tables`)
    "age": "age",
    "sex": "gender",
    "handedness": "handedness",
    "handedness_score": "handedness_score",
    "group": "dx",
    "secondary_dx": ("secondary_dx", "secondary_dx_", "Secondary Dx"),
    "medication_naive": ("med_status", "Med Status"),
    "adhd_measure": ("adhd_measure", "ADHD Measure"),
    "adhd_index": ("adhd_index", "ADHD Index"),
    "inattentive": "inattentive",
    "hyper_impulsive": ("hyper_impulsive", "Hyper/Impulsive"),
    "iq_measure": ("iq_measure", "IQ Measure"),
    "viq": ("verbal_iq", "Verbal IQ"),
    "piq": ("performance_iq", "Performance IQ"),
    "fiq2": ("full2_iq", "Full2 IQ"),
    "fiq4": ("full4_iq", "Full4 IQ"),
    "disclaimer": "disclaimer",
    "qc_anat_1": ("qc_anatomical_1", "qc_s1_anat"),
    "qc_anat_2": "qc_anatomical_2",
    **{
        f"qc_rest_{i}": (f"qc_rest_{i}", f"qc_s1_rest_{i}")
        for i in range(1, 7)
    },
    "qc_ses2_anat": "qc_s2_anat",
    "qc_ses2_rest_1": "qc_s2_rest_1",
    "qc_ses2_rest_2": "qc_s2_rest_2",
}


def medication_naive(value: str) -> str:
    """`Y`, `N` (the text has two spellings of "naive", one corrupt)."""
    if value in ("1", "2"):
        return {"1": "Y", "2": "N"}[value]
    return "N" if value.lower().startswith("not ") else "Y"


QC = {
    "1": "pass",
    "0": "questionable",
    "Pass": "pass",
    "Questionable": "questionable",
}

#: Values: text in the BIDS copy, codes (ADHD-200 key) in the CSV files
VALUES = {
    "sex": {"Male": "M", "Female": "F", "1": "M", "0": "F"},
    "handedness": {
        "Right": "R",
        "Left": "L",
        "Ambidextrous": "A",
        "1": "R",
        "0": "L",
        "2": "A",
    },
    "group": {
        "Typically Developing Children": "TDC",
        "0": "TDC",
        "ADHD-Combined": "ADHD-C",
        "1": "ADHD-C",
        "ADHD-Hyperactive/Impulsive": "ADHD-H",
        "2": "ADHD-H",
        "ADHD-Inattentive": "ADHD-I",
        "3": "ADHD-I",
    },
    "medication_naive": medication_naive,
    "adhd_measure": {
        "ADHD Rating Scale IV (ADHD-RS)": "ADHD-RS",
        "1": "ADHD-RS",
        "2": "CPRS-LV",
        "3": "CRS-3E",
    },
    "iq_measure": {
        "1": "WISC-IV",
        "Wechsler Abbreviated Scale of Intelligence (WASI)": "WASI",
        "2": "WASI",
        "Wechsler Intelligence Scale for Chinese Children-Revised "
        "(WISCC-R)": "WISCC-R",
        "3": "WISCC-R",
        "Two subtest WASI": "WASI-2",
        "4": "WASI-2",
        "Two subtest WISC or WAIS - Block Design and Vocabulary": (
            "WISC-WAIS-2"
        ),
        "5": "WISC-WAIS-2",
    },
    **{column: QC for column in COLUMNS if column.startswith("qc_")},
}


def participant_label(value: str) -> str:
    """Label of a subject (`26001`, `sub-0026001` -> `0026001`)."""
    value = str(value).strip()
    value = value[4:] if value.startswith("sub-") else value
    return f"{int(value):0{WIDTH}d}" if value.isdigit() else value


PARTICIPANTS = Table(
    COLUMNS, VALUES, nans=frozenset(MISSING), label=participant_label
)


def phenotype_files(source: Path) -> list[Path]:
    """
    Phenotype tables, by priority.

    Parameters
    ----------
    source : Path
        Source folder

    Returns
    -------
    list[Path]
        The tables of the BIDS copy, then the CSV files
    """
    return [
        *sorted_paths(source.glob(f"{BIDS}/*/participants.tsv")),
        *sorted_paths(source.glob("*_phenotypic.csv")),
        *sorted_paths(source.glob("*/*_phenotypic.csv")),
    ]


def participant_rows(
    paths: list[Path], sites: Mapping[str, str]
) -> list[list[str]]:
    """
    Merge the phenotype tables.

    Parameters
    ----------
    paths : list[Path]
        Tables, by priority: the first one that has a value gives it
    sites : dict[str, str]
        Site of each subject with images

    Returns
    -------
    list[list[str]]
        Header and rows, sorted by subject

    Raises
    ------
    roast.tables.TableError
        If a table cannot be read
    """
    header = list(COLUMNS)
    hand, score = header.index("handedness"), header.index("handedness_score")
    out: dict[str, list[str]] = {}
    for path in paths:
        site = (
            re.sub(r"(_TestRelease)?_phenotypic$", "", path.stem)
            if path.suffix == ".csv"
            else path.parent.name
        )
        sheet = read_csv(
            path, delimiter="," if path.suffix == ".csv" else "\t"
        )
        # (columns that only some tables have: not warned about)
        where = {c: sheet.find(PARTICIPANTS.names(c)) for c in header}
        for _, cells in sheet.rows:
            label = participant_label(
                sheet.cell(cells, where["participant_id"]) or ""
            )
            if not label.isdigit():
                continue
            row = [f"sub-{label}", sites.get(label, site)]
            row += [
                PARTICIPANTS.convert(c, sheet.cell(cells, where[c]))
                if where[c] is not None
                else "n/a"
                for c in header[2:]
            ]
            if site == "NYU":
                # (a score, whose 1 and 0 are not categories)
                row[score] = PARTICIPANTS.convert(
                    "handedness_score", sheet.cell(cells, where["handedness"])
                )
                row[hand] = "n/a"
            known = out.setdefault(label, row)
            out[label] = [
                new if old == "n/a" else old for old, new in zip(known, row)
            ]
    return [header, *(out[label] for label in sorted(out))]


def roast_meta(ctx: RoastContext) -> Iterator[Action]:
    """
    Write the dataset files and the participants table.

    Parameters
    ----------
    ctx : RoastContext
        Context of the roast

    Yields
    ------
    Action
        Copies of the templates, then the pristine participants table
    """
    yield from copy_templates(
        ctx, ["README", "dataset_description.json", "participants.json"]
    )
    paths = phenotype_files(ctx.source)
    if not paths:
        yield Fail(
            "no phenotype table found (harvest `--keys meta`)",
            name="participants.tsv",
            tag="meta",
        )
        return
    sites = ctx.source / SITES_JSON
    yield table_action(
        ctx,
        ctx.layout.raw / "participants.tsv",
        partial(
            participant_rows,
            paths,
            read_json(sites) if sites.is_file() else {},
        ),
        paths,
    )


# ----------------------------------------------------------------------
#   Sidecars
# ----------------------------------------------------------------------

#: Fields that describe the scanner, whatever the protocol
SCANNER = ("Manufacturer", "ManufacturersModelName", "MagneticFieldStrength")

#: Fields of a protocol, besides those that `convert_protocol` converts
PROTOCOL = (
    "ReceiveCoilName",
    "PulseSequenceType",
    "PartialFourier",
    "ParallelAcquisitionTechnique",
    "SliceThickness",
    "PixelBandwidth",
    "FlipAngle",
    "EchoTime",
    "InversionTime",
    "Instructions",
    "TaskDescription",
)

#: Fields that are wrong in the source: (site, suffix) -> names
WRONG = {("NYU", "T1w"): ("InversionTime",)}  # 0.11 s

#: Repetition times that are wrong in the header of an image (README)
REPETITION_TIMES = {"0016041": 1.5}

#: Tolerance on the thickness of the slices (mm) and on the TR (s)
TOLERANCE = 0.05


def number(value) -> float | None:
    """Number of a field (`"3T"`, `"0.00325"`), None if it has none."""
    match = re.fullmatch(r"\s*(\d+(?:\.\d*)?|\.\d+)\s*T?\s*", str(value))
    return float(f"{float(match[1]):.10g}") if match else None


def slices(protocol: Mapping) -> int | None:
    """Number of slices of a protocol (two spellings)."""
    value = number(
        protocol.get("NumberOfSlices", protocol.get("NumberofSlices"))
    )
    return None if value is None else int(value)


def mismatch(
    protocol: Mapping, shape: tuple, zooms: tuple, tr: float | None
) -> float | None:
    """
    How much a protocol differs from an image.

    Parameters
    ----------
    protocol : dict
        JSON file of the source
    shape, zooms : tuple
        Of the image (its first three axes)
    tr : float | None
        Repetition time of a functional image (None: anatomical)

    Returns
    -------
    float | None
        Difference of the thickness of the slices; None if the image is
        not one of this protocol. The slices of an anatomical image are
        along any axis. Those of a functional one are along the third;
        their number may differ by a few (the field of view was
        adjusted), not their TR
    """
    n = slices(protocol)
    if tr is not None:
        expected = number(protocol.get("RepetitionTime"))
        if (
            n is None
            or expected is None
            or abs(expected - tr) > 0.005
            or abs(n - shape[2]) > 2
        ):
            return None
        return float(abs(n - shape[2]))
    thickness = number(protocol.get("SliceThickness"))
    if n is None or thickness is None:
        return None
    found = [
        abs(zoom - thickness)
        for size, zoom in zip(shape, zooms)
        if size == n and abs(zoom - thickness) <= TOLERANCE
    ]
    return min(found, default=None)


def convert_protocol(
    protocol: Mapping, drop: tuple = (), nslices: int | None = None
) -> dict:
    """
    Convert a protocol of the source to BIDS fields.

    Parameters
    ----------
    protocol : dict
        JSON file of the source
    drop : tuple[str]
        Fields left out
    nslices : int, optional
        Slices of a functional image: its slice timing is left out if it
        has another length

    Returns
    -------
    dict
    """
    out = {}
    text = {
        "Manufacturer",
        "ManufacturersModelName",
        "ReceiveCoilName",
        "PulseSequenceType",
        "ParallelAcquisitionTechnique",
        "Instructions",
        "TaskDescription",
    }
    for key in (*SCANNER, *PROTOCOL):
        value = protocol.get(key)
        if value is None or key in drop:
            continue
        value = str(value).strip() if key in text else number(value)
        if value not in (None, ""):
            out[key] = value
    factor = number(protocol.get("ParallelReductionFactorIn-plane"))
    if factor is not None:
        out["ParallelReductionFactorInPlane"] = factor
    axis = str(protocol.get("PhaseEncodingDirection", "")).strip()[:1]
    if axis and axis in "ijk":
        out["PhaseEncodingAxis"] = axis
    tr = number(protocol.get("RepetitionTime"))
    if nslices is None:
        if tr is not None:
            out["RepetitionTimePreparation"] = tr
        return out
    out["RepetitionTime"] = tr
    spacing = number(protocol.get("SpacingBetweenSlices"))
    if spacing is not None:
        out["SpacingBetweenSlices"] = spacing
    timing = protocol.get("SliceTiming") or []
    if len(timing) == nslices:
        out["SliceEncodingDirection"] = "k"
        out["SliceTiming"] = [number(t) for t in timing]
    return out


def protocol_files(ctx: RoastContext, site: str | None) -> list[Path]:
    """Protocols of a site (not those of single subjects)."""
    if site is None:
        return []
    folder = ctx.source / BIDS / site
    return [
        *sorted_paths(folder.glob("*T1w.json")),
        *sorted_paths(folder.glob("*_bold.json")),
    ]


def write_sidecar(
    image: Path, sub: str, site: str, suffix: str, paths: list[Path], file
) -> None:
    """
    Write the sidecar of an image.

    Parameters
    ----------
    image : Path
        The image
    sub, site : str
        Its subject and site
    suffix : {"T1w", "bold"}
        Its suffix
    paths : list[Path]
        Protocols of the site for this suffix
    file : file
        Output, opened
    """
    header = nib.load(image).header
    shape, zooms = header.get_data_shape(), header.get_zooms()
    tr = None
    if suffix == "bold":
        tr = REPETITION_TIMES.get(sub) or float(f"{float(zooms[3]):.6g}")
    protocols = [read_json(path) for path in paths]
    found = [
        (d, i)
        for i, d in enumerate(
            mismatch(p, shape[:3], zooms[:3], tr) for p in protocols
        )
        if d is not None
    ]
    nslices = None if tr is None else shape[2]
    if found:
        meta = convert_protocol(
            protocols[min(found)[1]], WRONG.get((site, suffix), ()), nslices
        )
    else:
        lg.info(
            f"{image.name}: not a protocol of {site}: its sidecar only "
            f"describes the scanner"
        )
        all_ = [convert_protocol(p) for p in protocols]
        meta = {
            k: all_[0][k]
            for k in SCANNER
            if all_
            and all(
                p.get(k) is not None and p.get(k) == all_[0].get(k)
                for p in all_
            )
        }
    if tr is not None:
        meta = {"TaskName": "rest", **meta, "RepetitionTime": tr}
    write_json(meta, file)


# ----------------------------------------------------------------------
#   Subjects
# ----------------------------------------------------------------------


def find_subjects(ctx: RoastContext) -> set[str]:
    """Labels of the subjects that have a folder (raw, or source)."""
    out = set()
    for root in {Path(ctx.layout.raw), Path(ctx.source)}:
        if root.is_dir():
            out.update(p.name[4:] for p in root.glob("sub-*") if p.is_dir())
    return {sub for sub in out if sub.isdigit()}


def subject_images(ctx: RoastContext, sub: str) -> list[Path]:
    """
    Images of a subject.

    Parameters
    ----------
    ctx : RoastContext
        Context of the roast
    sub : str
        Subject label

    Returns
    -------
    list[Path]
        Those of `sourcedata/` (`--no-bids`), and those of the raw dataset
        that it does not have
    """
    out = {}
    for root in (Path(ctx.source), Path(ctx.layout.raw)):
        for path in root.glob(f"sub-{sub}/ses-*/*/*.nii.gz"):
            out.setdefault(path.relative_to(root).as_posix(), path)
    return [out[name] for name in sorted(out)]


def roast_subject(
    ctx: RoastContext, sub: str, sites: Mapping[str, str]
) -> Iterator[Action]:
    """
    Write the sidecars of a subject (and copy its images; a shard).

    Parameters
    ----------
    ctx : RoastContext
        Context of the roast
    sub : str
        Subject label
    sites : dict[str, str]
        Site of each subject

    Yields
    ------
    Action
        Per image: its copy, if it is in `sourcedata/`, then its sidecar
    """
    site = sites.get(sub)
    for image in subject_images(ctx, sub):
        match = IMAGE.fullmatch(image.name)
        if match is None or match["sub"] != sub:
            continue
        key = "T1w" if match["T1w"] else "rest"
        if not ctx.wants(key):
            continue
        dst = Path(ctx.layout.raw, *image.parts[-4:])
        if image != dst:
            yield CopyBytes(image, dst, tag=key)
        if not ctx.accepts("sidecar"):
            continue
        suffix = match["T1w"] or match["rest"]
        name = image.name[: -len(".nii.gz")] + ".json"
        paths = [
            p for p in protocol_files(ctx, site) if p.stem.endswith(suffix)
        ]
        if not paths:
            yield Fail(
                f"{image.name}: no scan parameters "
                f"({BIDS}/{site}/*{suffix}.json: harvest "
                f"`--keys meta`)",
                name=name,
                tag=key,
            )
            continue
        yield Action(
            [image, *paths],
            dst.with_name(name),
            partial(write_sidecar, image, sub, site, suffix, paths),
            mode="t",
            tag=key,
        )


# ----------------------------------------------------------------------
#   FreeSurfer (key `fs`)
# ----------------------------------------------------------------------


def roast_freesurfer(ctx: RoastContext) -> Iterator:
    """
    Convert the FreeSurfer subjects (already unpacked by harvest).

    Parameters
    ----------
    ctx : RoastContext
        Context of the roast

    Yields
    ------
    Action | Shard
        The description and lookup tables of the derivative, then one
        shard per subject
    """
    folder = ctx.source / FS_FOLDER
    subjects = (
        sorted(
            p.name for p in folder.iterdir() if p.is_dir() and p.name.isdigit()
        )
        if folder.is_dir()
        else []
    )
    if not subjects:
        lg.info(
            f"{FS_FOLDER}/ not found: FreeSurfer not converted "
            f"(harvest `--keys fs`)"
        )
        return
    drv = ctx.layout.derivative(FS_NAME)
    desc = drv.dataset_description()
    desc["Name"] = "ADHD-200 - FreeSurfer"
    desc["License"] = "CC BY-NC"
    desc["GeneratedBy"] = [
        {
            "Name": "FreeSurfer",
            "Version": ".".join(map(str, FS_VERSION)),
            "Description": "FreeSurfer outputs distributed with the dataset "
            "(s3://fcp-indi/data/Projects/ADHD200/surfaces).",
        }
    ]
    yield WriteJSON(desc, drv.description, tag="fs")
    yield from fs.bidsify_toplevel(drv.root, FS_VERSION)
    yield from subject_shards(
        ctx,
        subjects,
        roast_freesurfer_subject,
        tag="fs",
        inputs=lambda sub: sorted_paths(
            p for p in (folder / sub).rglob("*") if p.is_file()
        ),
        scope_keys=("fs",),
    )


def roast_freesurfer_subject(ctx: RoastContext, sub: str) -> Iterator[Action]:
    """
    Convert one FreeSurfer subject (a shard).

    Its source image is the T1w of its first session, the one that
    FreeSurfer was run on if the subject has one (the tree does not say).
    """
    drv = ctx.layout.derivative(FS_NAME)
    t1w = sorted(
        Path(ctx.layout.raw).glob(
            f"sub-{sub}/ses-*/anat/sub-{sub}_ses-*_T1w.nii.gz"
        )
    )
    sources = (
        [f"bids:raw:{t1w[0].relative_to(ctx.layout.raw).as_posix()}"]
        if t1w
        else []
    )
    for action in fs.bidsify(
        ctx.source / FS_FOLDER / sub,
        drv.root / f"sub-{sub}",
        sources,
        json=ctx.json,
    ):
        action.tag = "fs"
        yield action


# ----------------------------------------------------------------------
#   Python API
# ----------------------------------------------------------------------

#: Roast `<root>` (the `ADHD-200` folder): `roast(root, keys=..., sub=...)`
roast = python_api(
    roast_adhd200, KEYS, folder="ADHD-200", width=WIDTH, example=26001
)
