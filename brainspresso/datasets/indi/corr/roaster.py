"""
CoRR: convert the harvested files to BIDS.

Expected input
--------------
CoRR/sourcedata/
    <SITE>[_<sample>]_<ids>.tar.gz          (NITRC tarballs)
        [<id>/]session_<n>/<folder>/<file>
    RawData/<SITE>[_<sample>]/<id>/session_<n>/<folder>/<file>   (bucket)
    <SITE>[_<sample>]_phenotypic_data.csv, nki_2_corr_phenodata.csv

Output (study layout)
---------------------
CoRR/rawbids/
    README, dataset_description.json, participants.{tsv,json}
    phenotype/visits.{tsv,json}
    sub-<id>/ses-<n>/anat/sub-<id>_ses-<n>[_run-<n>]_T1w.{nii.gz,json}
    sub-<id>/ses-<n>/func/sub-<id>_ses-<n>_task-rest[_acq-<x>][_run-<n>]_bold.{nii.gz,json}
    sub-<id>/ses-<n>/dwi/sub-<id>_ses-<n>[_run-<n>]_dwi.{nii.gz,json,bval,bvec}

Subjects are the numbers of the archives without leading zeros (`0003001`
is `3001`), and `A000...` at NKI_2. Sessions are those of the archives
(`session_<n>` is `ses-<n>`). A session with several scans of one name has
`run-<n>` on all of them (`<n>`: the number of their folder), one with a
single scan none. The phenotype files list visits (`Baseline`,
`Retest_<n>`), which are not always sessions (some sites retested within a
session): they are in `phenotype/visits.tsv`, and the baseline in
`participants.tsv`.

Each tarball (or site folder of the bucket) is one shard, read once, in
archive order: the images of a session are spooled until the next session
starts (their names depend on the other scans of the session), then moved
into place. Sidecars are the templates of the site and sample
(`templates/<SITE>/<sample>/`); the repetition time of a functional image
without one in its template is that of its header.
"""  # noqa: E501

from __future__ import annotations

import io
import re
import tempfile
from collections import Counter
from dataclasses import dataclass, field
from functools import partial
from logging import getLogger
from pathlib import Path, PurePosixPath
from typing import Iterator, NamedTuple

import numpy as np

from brainspresso.actions import Action, Fail, WriteJSON
from brainspresso.bids.keys import KeyAliases
from brainspresso.convert.nifti import image_ext
from brainspresso.roast import (
    RoastContext,
    archives,
    copy_templates,
    sidecars,
)
from brainspresso.roast.archives import place, spool
from brainspresso.roast.helpers import archive_shards
from brainspresso.roast.run import python_api
from brainspresso.roast.tables import NANS, Table, read_csv, table_action
from brainspresso.utils.archive import TarArchive
from brainspresso.utils.path import sorted_paths

lg = getLogger(__name__)

__all__ = ["KEYS", "roast", "roast_corr"]

TEMPLATES = Path(__file__).parent / "templates"
RAWDATA = "RawData"
SPOOL_NAME = "corr"
#: Images computed by the scanner (HNU_1 perfusion)
DERIVATIVE = "corr-scanner"
#: Task labels (those of NKI-RS for the NKI samples)
TASKS = {
    "checkerboard": "CHECKERBOARD",
    "breathhold": "BREATHHOLD",
    "breath_hold": "BREATHHOLD",
    "eyemovement": "EYEMOVEMENT",
    "msit": "msit",
}

KEYS = KeyAliases(
    {
        "all": {
            "meta": {"meta", "pheno"},
            "raw": {"T1w", "mp2rage", "rest", "task", "dwi", "fmap"},
            "derivatives": {"perf"},
        }
    },
    bids={
        "T1w": {"datatype": ["anat"], "suffix": ["T1w"]},
        "mp2rage": {
            "datatype": ["anat"],
            "suffix": ["MP2RAGE", "UNIT1", "T1map"],
        },
        "rest": {"datatype": ["func"], "suffix": ["bold"], "task": ["rest"]},
        "task": {
            "datatype": ["func"],
            "suffix": ["bold", "events"],
            "task": list(TASKS),
        },
        "dwi": {"datatype": ["dwi"], "suffix": ["dwi"]},
        "fmap": {"datatype": ["fmap"]},
    },
    folders={"pheno": ["phenotype"], "perf": [f"derivatives/{DERIVATIVE}"]},
)
RAW_KEYS = ("T1w", "mp2rage", "rest", "task", "dwi", "fmap", "perf")

#: Gradient tables (extension of a member, any case -> BIDS)
GRADIENTS = {
    ".bval": ".bval",
    ".bvals": ".bval",
    ".bvec": ".bvec",
    ".bvecs": ".bvec",
}


# ----------------------------------------------------------------------
#   Sites
# ----------------------------------------------------------------------

#: Site of a tarball or bucket folder: `<SITE>[_<sample>]`
SITE = re.compile(
    r"(?P<site>nki|[A-Za-z]+?)(?:_(?P<sample>\d{1,2}|TRT))?"
    r"(?=_\d{7}|_imaging_data|$)",
    re.IGNORECASE,
)


def parse_site(name: str) -> tuple[str, str] | None:
    """
    Site and sample of a tarball or bucket folder.

    Parameters
    ----------
    name : str
        `BMB_1_0003001_0003042.tar.gz`, `IACAS_0025457_0025482.tar.gz`,
        `nki_2_imaging_data_...`, `RawData/IBA_TRT`

    Returns
    -------
    (SITE, sample) | None
        `("BMB", "1")`, `("IACAS", "1")`, `("NKI", "2")`; None if the name
        gives none
    """
    stem = PurePosixPath(name).name.split(".")[0]
    match = SITE.match(stem)
    if match is None:
        return None
    site = match["site"]
    site = "NKI" if site.lower() == "nki" else site
    return site, match["sample"] or "1"


# ----------------------------------------------------------------------
#   Scans
# ----------------------------------------------------------------------


class Kind(NamedTuple):
    """
    A kind of scan.

    Parameters
    ----------
    key : str
        Its key (`--keys`)
    datatype : str
        BIDS datatype
    entities : str
        Entities before the run (`task-rest_acq-645_`)
    suffix : str
        BIDS suffix
    acq : str | None
        Its acquisition label (templates of NKI)
    """

    key: str
    datatype: str
    entities: str
    suffix: str
    acq: str | None = None

    def name(self, sub: str, ses: str, run: int | None) -> str:
        """`sub-<id>_ses-<n>_<entities>[run-<n>_]<suffix>`."""
        run_ = "" if run is None else f"run-{run}_"
        return f"sub-{sub}_ses-{ses}_{self.entities}{run_}{self.suffix}"


T1W = Kind("T1w", "anat", "", "T1w")
DWI = Kind("dwi", "dwi", "", "dwi")
#: MPG (7 T): the images of the MP2RAGE (`anat_<n>/anat_<image>`)
MP2RAGE = {
    "anat": Kind("mp2rage", "anat", "", "T1map"),
    "anat_uni": Kind("mp2rage", "anat", "", "UNIT1"),
    "anat_inv1": Kind("mp2rage", "anat", "inv-1_part-mag_", "MP2RAGE"),
    "anat_inv1_phs": Kind("mp2rage", "anat", "inv-1_part-phase_", "MP2RAGE"),
    "anat_inv2": Kind("mp2rage", "anat", "inv-2_part-mag_", "MP2RAGE"),
    "anat_inv2_phs": Kind("mp2rage", "anat", "inv-2_part-phase_", "MP2RAGE"),
}
#: Utah_2: the field map of a session (`FieldMap/`)
FIELDMAP = {
    "magnitude1": Kind("fmap", "fmap", "", "magnitude1"),
    "magnitude2": Kind("fmap", "fmap", "", "magnitude2"),
    "phase": Kind("fmap", "fmap", "", "phasediff"),
}
#: HNU_1: images that the scanner computed (`DERIVATIVE`)
PERF = {
    "asl": Kind("perf", "perf", "", "asl"),
    "cbf": Kind("perf", "perf", "", "cbf"),
}


def rest(acq: str | None = None) -> Kind:
    """The kind of a resting-state scan (`acq`: its TR at NKI)."""
    entities = "task-rest_" + (f"acq-{acq}_" if acq else "")
    return Kind("rest", "func", entities, "bold", acq)


def task(name: str, acq: str | None = None) -> Kind:
    """The kind of a task scan (`acq`: its TR at NKI)."""
    entities = f"task-{TASKS[name]}_" + (f"acq-{acq}_" if acq else "")
    return Kind("task", "func", entities, "bold", acq)


#: Scan folders: (folder pattern, file pattern) -> kind (a function of
#: the groups of the file pattern); the first that matches
SCANS = (
    (r"anat_\d+", r"anat", lambda m: T1W),
    (r"mprage_siemens_defaced", r"mprage_siemens_defaced", lambda m: T1W),
    (r"rest_\d+", r"rest", lambda m: rest()),
    (r"rest_(?P<tr>\d+)_\d+", r"rest", None),  # NKI_TRT (folder)
    (r"rest_\d+", r"rest_(?P<tr>\d+)", lambda m: rest(m["tr"])),  # NKI_2
    (r"rest_cap", r"rest_cap", lambda m: rest("CAP")),
    (r"rest_\d+_prefrontal", r"rest", lambda m: rest("prefrontal")),  # MPG
    (
        r"(?:checkerboard|eyemovement|breathhold)_\d+_\d+",  # NKI_TRT
        r"(?P<task>checkerboard|eyemovement|breathhold)_(?P<tr>\d+)_\d+",
        lambda m: task(m["task"], m["tr"]),
    ),
    (
        r"(?:checkerboard|breath_hold)_\d+",  # NKI_2
        r"(?P<task>checkerboard|breath_hold)_(?P<tr>\d+)",
        lambda m: task(m["task"], m["tr"]),
    ),
    (r"msit_\d+", r"msit", lambda m: task("msit")),  # IBA
    (r"dti_\d+", r"dti_flipped", lambda m: DWI),  # SWU_4
    (r"dti_\d+", r"dti", lambda m: DWI),
    (r"diff_137_ap", r"diff_137_ap", lambda m: DWI),
)

#: Images of the SWU_4 DWI folders that hold both (35 sessions): the
#: flipped one is right (it matches the other subjects, its gradient
#: table fits it), the other is upside down
PREFERRED = {"dti": "dti_flipped"}


def scan_kind(site: str, folder: str, file: str) -> Kind | None:
    """
    Kind of an image of a scan folder.

    Parameters
    ----------
    site : str
        Its site
    folder : str
        Scan folder (`rest_1`, `rest_645_1`)
    file : str
        Image name, without extension

    Returns
    -------
    Kind | None
        None for images that are not converted
    """
    if site == "MPG" and re.fullmatch(r"anat_\d+", folder):
        return MP2RAGE.get(file)
    if site == "MPG" and re.fullmatch(r"fieldmap_\d+", folder):
        return None  # (no echo times: not converted)
    if folder == "FieldMap":
        return FIELDMAP.get(file)
    if re.fullmatch(r"(asl|cbf)_\d+", folder) and file in PERF:
        return PERF[file]
    for folder_re, file_re, make in SCANS:
        folder_match = re.fullmatch(folder_re, folder)
        file_match = re.fullmatch(file_re, file)
        if folder_match and file_match:
            if make is None:  # (NKI_TRT)
                return rest(folder_match["tr"])
            return make(file_match)
    return None


def run_number(folder: str) -> int:
    """Number of a scan folder (`rest_2`: 2, `rest_645_2`: 2; else 1)."""
    match = re.search(r"_(\d+)$", folder)
    return int(match[1]) if match else 1


class Member(NamedTuple):
    """
    A file of a scan folder.

    Parameters
    ----------
    sub : str
        Subject label
    ses : str
        Session label
    folder : str
        Scan folder
    file : str
        File name
    """

    sub: str
    ses: str
    folder: str
    file: str


SESSION = re.compile(r"session_(\d+)")


def subject_label(value: str) -> str | None:
    """`0003001` -> `3001`; `A00055693` as it is; else None."""
    if value.isdigit():
        return str(int(value))
    return value if re.fullmatch(r"A\d{8}", value) else None


def parse_member(
    parts: tuple[str, ...], default_sub: str | None = None
) -> Member | None:
    """
    Parse a member of a tarball (or a file of a bucket folder).

    Parameters
    ----------
    parts : tuple[str]
        `[...]/<id>/session_<n>/<folder>/<file>`; Utah_2 has no subject
        folder (`session_<n>/<folder>/<file>`)
    default_sub : str, optional
        Subject of the tarball (its name, `Utah_2_0026017_part1`)

    Returns
    -------
    Member | None
        None for files outside a scan folder of a session
    """
    index = next(
        (i for i, p in enumerate(parts) if SESSION.fullmatch(p)), None
    )
    if index is None or len(parts) != index + 3:
        return None
    sub = subject_label(parts[index - 1]) if index > 0 else None
    sub = sub or default_sub
    if sub is None:
        return None
    ses = SESSION.fullmatch(parts[index])[1]
    return Member(sub, str(int(ses)), parts[index + 1], parts[index + 2])


def tarball_subject(path: Path) -> str | None:
    """The one subject that a tarball name gives (`Utah_2_0026017_part1`)."""
    ids = [
        t
        for t in path.name.split(".")[0].split("_")
        if len(t) == 7 and t.isdigit()
    ]
    return subject_label(ids[0]) if len(ids) == 1 else None


# ----------------------------------------------------------------------
#   Templates
# ----------------------------------------------------------------------

#: Acquisitions whose template has another name (NKI_2: CAP is 2500 ms)
ACQ_TEMPLATE = {"CAP": "2500"}


def template_names(kind: Kind, ses: str) -> list[str]:
    """Names of the templates of a scan, by priority."""
    names = []
    acq = kind.acq
    if acq is not None:
        tr = ACQ_TEMPLATE.get(acq, acq)
        names += [
            f"ses-{ses}_acq-{tr}_{kind.suffix}",
            f"acq-{tr}_{kind.suffix}",
            f"{kind.suffix}_TE={tr}",
        ]
    names += [f"ses-{ses}_{kind.suffix}", kind.suffix]
    return [f"{name}.json" for name in names]


def find_template(
    ctx: RoastContext, site: tuple[str, str], kind: Kind, ses: str
) -> Path | None:
    """The template of a scan (`<SITE>/<sample>/<name>`), or None."""
    for name in template_names(kind, ses):
        path = ctx.resource(f"{site[0]}/{site[1]}/{name}")
        if path is not None:
            return Path(path)
    return None


def template_config(ctx: RoastContext, path: Path) -> dict:
    """The templates of the site of an archive (in its shard's signature)."""
    site = parse_site(path.name) or ("", "")
    folder = Path(ctx.resource(f"{site[0]}/{site[1]}") or "")
    names = (
        sorted(p.name for p in folder.glob("*.json"))
        if folder.is_dir()
        else []
    )
    return {
        "site": "/".join(site),
        "templates": sidecars.template_config(
            lambda name: ctx.resource(f"{site[0]}/{site[1]}/{name}"), names
        ),
    }


# ----------------------------------------------------------------------
#   Roaster
# ----------------------------------------------------------------------


def roast_corr(ctx: RoastContext) -> Iterator:
    """
    Roast CoRR (the roaster of both sources).

    Parameters
    ----------
    ctx : RoastContext
        Context of the roast

    Yields
    ------
    Action | Shard
        Metadata actions, then one shard per archive
    """
    if ctx.wants("meta") or ctx.wants("pheno"):
        yield from roast_meta(ctx)
    if not ctx.wants_any(RAW_KEYS):
        return
    if ctx.wants("perf"):
        yield from derivative_description(ctx)
    archives.sweep_spools(ctx, SPOOL_NAME)
    found = source_archives(ctx.source)
    if not found:
        yield Fail(
            "no tarball (<SITE>_<sample>_<ids>.tar.gz) nor "
            f"{RAWDATA}/<SITE>_<sample>/ folder found",
            name="raw",
            tag="raw",
        )
        return
    yield from archive_shards(
        ctx,
        found,
        roast_archive,
        tag="raw",
        keys=RAW_KEYS,
        id=lambda path: f"roast/raw/{path.relative_to(ctx.source)}",
        inputs=lambda path: (
            sorted_paths(path.rglob("*")) if path.is_dir() else [path]
        ),
        config=partial(template_config, ctx),
    )


def derivative_description(ctx: RoastContext) -> Iterator[Action]:
    """The description of the images that the scanner computed."""
    drv = ctx.layout.derivative(DERIVATIVE)
    desc = drv.dataset_description()
    desc["Name"] = "CoRR - images computed by the scanner"
    desc["GeneratedBy"] = [
        {
            "Name": "scanner",
            "Description": "Perfusion images (3D ASL, CBF) computed by the "
            "scanner of HNU_1 (GE Discovery MR750)",
        }
    ]
    desc["DatasetLinks"] = {"raw": drv.source_url}
    yield WriteJSON(desc, drv.description, tag="perf")


def source_archives(source: Path) -> list[Path]:
    """Tarballs, then site folders of the bucket copy."""
    if not source.is_dir():
        return []
    out = [
        p
        for p in sorted_paths(source.iterdir())
        if p.is_file()
        and p.name.endswith((".tar.gz", ".tgz"))
        and parse_site(p.name) is not None
    ]
    rawdata = source / RAWDATA
    if rawdata.is_dir():
        out += [p for p in sorted_paths(rawdata.iterdir()) if p.is_dir()]
    return out


def iter_members(path: Path) -> Iterator[tuple[tuple, object]]:
    """
    Members of a tarball (lazily, in archive order) or files of a folder.

    Yields
    ------
    (parts, member)
        Normalised parts of its name, and an object with `open()` and
        `read()`
    """
    if path.is_dir():
        for file in sorted_paths(p for p in path.rglob("*") if p.is_file()):
            parts = file.relative_to(path).parts
            yield parts, _File(file, parts)
        return
    with archives.reading(path, opener=TarArchive) as archive:
        for member in archive:
            yield member.parts, member


@dataclass
class _File:
    """A file of a bucket folder, as an archive member."""

    path: Path
    parts: tuple = ()

    @property
    def name(self) -> str:
        """Its path."""
        return str(self.path)

    def open(self):
        """Open it."""
        return open(self.path, "rb")

    def read(self, n: int = -1) -> bytes:
        """Read it."""
        with open(self.path, "rb") as f:
            return f.read(n)


def roast_archive(ctx: RoastContext, path: Path) -> Iterator[Action]:
    """
    Convert the scans of one tarball or bucket folder (a shard).

    Parameters
    ----------
    ctx : RoastContext
        Context of the roast
    path : Path
        Tarball, or site folder of `RawData/`

    Yields
    ------
    Action
        Per session, once all its scans are read: per selected scan, its
        image, its sidecar, its gradient tables; a `Fail` if the archive
        cannot be read
    """
    site = parse_site(path.name)
    default_sub = tarball_subject(path)
    unknown: Counter = Counter()
    with tempfile.TemporaryDirectory(
        prefix=archives.spool_prefix(SPOOL_NAME),
        dir=archives.spool_folder(ctx),
    ) as tmp:
        session = None
        done: dict[tuple, dict[str, int]] = {}  # session -> member sizes
        repeated = 0
        try:
            for parts, member in iter_members(path):
                parsed = parse_member(parts, default_sub)
                if parsed is None:
                    continue
                key = (parsed.sub, parsed.ses)
                kept = ctx.keeps_subject(parsed.sub)
                if session is not None and session.key != key:
                    yield from session.actions(ctx, path)
                    session.close()
                    done[session.key] = session.sizes
                    session = None
                if not kept:
                    continue
                if key in done and done[key].get(
                    "/".join(parts)
                ) == member_size(member):
                    repeated += 1  # (XHCUMS: a copy of a subject)
                    continue
                if key in done:
                    yield Fail(
                        f"{path.name}: the folders of sub-{key[0]} "
                        f"ses-{key[1]} are not together: "
                        f"{'/'.join(parts)} skipped",
                        name=f"sub-{key[0]}_ses-{key[1]}",
                        tag="raw",
                    )
                    continue
                if session is None:
                    session = Session(key, site, Path(tmp))
                session.add(ctx, member, parsed, unknown)
            if session is not None:
                yield from session.actions(ctx, path)
                session.close()
        except archives.ArchiveError as e:
            lost = (
                ""
                if session is None
                else f"; sub-{session.key[0]} ses-{session.key[1]} not written"
            )
            yield e.fail(tag="raw", note=lost)
        finally:
            if repeated:
                lg.info(
                    f"{path.name}: {repeated} files listed twice, with "
                    f"the same size: the second copy skipped"
                )
            if unknown:
                files = ", ".join(
                    f"{k} ({n})" for k, n in sorted(unknown.items())
                )
                lg.info(f"{path.name}: not converted: {files}")


@dataclass
class Scan:
    """
    A scan of a session.

    Parameters
    ----------
    kind : Kind
        Its kind
    run : int
        The number of its folder
    name : str
        Member name of its image
    ext : str
        Extension of its image
    spool : Path | None
        Spooled image (None: not spooled, see `Session.add`)
    error : str | None
        Why it could not be spooled
    gradients : dict[str, bytes]
        Its gradient tables
    """

    kind: Kind
    run: int
    name: str
    ext: str
    spool: Path | None = None
    error: str | None = None
    gradients: dict = field(default_factory=dict)


class Session:
    """
    The scans of one session of a subject, as they are read.

    Parameters
    ----------
    key : (str, str)
        Subject and session labels
    site : (str, str)
        Site and sample
    tmp : Path
        Spool folder of the shard
    """

    def __init__(self, key: tuple[str, str], site, tmp: Path):
        self.key = key
        self.site = site
        self.tmp = tmp
        self.scans: dict[tuple[str, str], Scan] = {}  # (folder, image)
        self.tables: dict[str, dict[str, bytes]] = {}  # folder -> ext
        self.texts: dict[str, dict[str, bytes]] = {}  # folder -> name
        self.spooled: list[Path] = []
        self.sizes: dict[str, int] = {}  # member -> size (repeats)

    def add(
        self, ctx: RoastContext, member, parsed: Member, unknown: Counter
    ) -> None:
        """Read one member: spool an image, keep a gradient table."""
        self.sizes["/".join(member_parts(member))] = member_size(member)
        name = parsed.file
        if name.startswith("."):
            return
        lower = name.lower()
        table = next(
            (v for k, v in GRADIENTS.items() if lower.endswith(k)), None
        )
        if table is not None:
            self.tables.setdefault(parsed.folder, {}).setdefault(
                table, member.read()
            )
            return
        if lower == "behavior.txt":  # (IBA: events of MSIT)
            self.texts.setdefault(parsed.folder, {})[lower] = member.read()
            return
        ext = image_ext(name)
        kind = (
            scan_kind(
                self.site[0] if self.site else "",
                parsed.folder,
                name[: -len(ext)],
            )
            if ext
            else None
        )
        if kind is None:
            unknown[re.sub(r"_\d+$", "_<n>", parsed.folder) + "/" + name] += 1
            return
        stem = name[: -len(ext)]
        same = [
            k
            for k, s in self.scans.items()
            if k[0] == parsed.folder
            and s.kind.entities + s.kind.suffix == kind.entities + kind.suffix
        ]
        if same:
            old = same[0][1][: -len(self.scans[same[0]].ext)]
            if PREFERRED.get(old) != stem:
                lg.warning(
                    f"{member.name}: a second image of "
                    f"{parsed.folder}: skipped"
                )
                return
            lg.info(f"{member.name}: used, not {old}")
            del self.scans[same[0]]
        elif any(
            PREFERRED.get(stem) == k[1][: len(k[1]) - len(s.ext)]
            for k, s in self.scans.items()
            if k[0] == parsed.folder
        ):
            lg.info(f"{member.name}: not used ({PREFERRED[stem]} is)")
            return
        scan = Scan(kind, run_number(parsed.folder), member.name, ext)
        self.scans[parsed.folder, name] = scan
        if (
            not ctx.wants(kind.key)
            or not ctx.accepts("data")
            or self.present(ctx, kind, scan.run, ext)
        ):
            return
        scan.spool = self.tmp / f"{len(self.spooled)}{ext}"
        self.spooled.append(scan.spool)
        with member.open() as src:
            scan.error = spool(src, scan.spool)

    def present(
        self, ctx: RoastContext, kind: Kind, run: int, ext: str
    ) -> bool:
        """Whether an output is there under either name (skip mode)."""
        if ctx.ifexists != "skip":
            return False
        sub, ses = self.key
        folder = ctx.layout.raw / f"sub-{sub}" / f"ses-{ses}" / kind.datatype
        return any(
            (folder / f"{kind.name(sub, ses, r)}{ext}").exists()
            for r in (None, run)
        )

    def actions(self, ctx: RoastContext, path: Path) -> Iterator[Action]:
        """
        Convert the scans of the session (all of them have been read).

        Yields
        ------
        Action
            Per selected scan: the image, its sidecar, its gradient tables
        """
        sub, ses = self.key
        counts = Counter(
            s.kind.name(sub, ses, None) for s in self.scans.values()
        )
        for (folder, _), scan in sorted(
            self.scans.items(), key=lambda x: x[1].run
        ):
            kind = scan.kind
            if not ctx.wants(kind.key):
                continue
            several = counts[kind.name(sub, ses, None)] > 1
            root = (
                ctx.layout.raw
                if kind.key != "perf"
                else ctx.layout.derivative(DERIVATIVE).root
            )
            stem = (
                root
                / f"sub-{sub}"
                / f"ses-{ses}"
                / kind.datatype
                / kind.name(sub, ses, scan.run if several else None)
            )
            dst = Path(f"{stem}{scan.ext}")
            if scan.error is not None:
                yield Fail(
                    f"{scan.name}: cannot be spooled ({scan.error})",
                    name=dst.name,
                    tag=kind.key,
                )
                continue
            if scan.spool is None and ctx.accepts("data") and not dst.exists():
                yield Fail(
                    f"{scan.name}: not spooled (an earlier roast "
                    f"wrote it with or without `run-<n>`): roast "
                    f"again with --if-exists overwrite",
                    name=dst.name,
                    tag=kind.key,
                )
                continue
            if scan.spool is not None:
                yield Action(
                    path,
                    dst,
                    partial(place, scan.spool),
                    input="path",
                    kind="data",
                    tag=kind.key,
                )
            yield from self.sidecar(ctx, scan, stem, dst)
            if kind.datatype == "dwi":
                yield from self.gradients(ctx, scan, folder, stem, dst)
            behavior = self.texts.get(folder, {}).get("behavior.txt")
            if behavior is not None:
                yield Action(
                    [],
                    stem.with_name(stem.name[: -len("bold")] + "events.tsv"),
                    partial(write_events, behavior, dst),
                    mode="t",
                    kind="table",
                    tag=kind.key,
                )

    def bold_names(self) -> list[str]:
        """Names of the functional images of the session (`IntendedFor`)."""
        sub, ses = self.key
        counts = Counter(
            s.kind.name(sub, ses, None) for s in self.scans.values()
        )
        return sorted(
            f"bids::sub-{sub}/ses-{ses}/func/"
            + s.kind.name(
                sub,
                ses,
                s.run if counts[s.kind.name(sub, ses, None)] > 1 else None,
            )
            + s.ext
            for s in self.scans.values()
            if s.kind.suffix == "bold"
        )

    def sidecar(
        self, ctx: RoastContext, scan: Scan, stem: Path, dst: Path
    ) -> Iterator[Action]:
        """The sidecar of a scan (a template; bold: its REQUIRED fields)."""
        if not ctx.accepts("sidecar"):
            return
        kind = scan.kind
        template = (
            find_template(ctx, self.site, kind, self.key[1])
            if self.site
            else None
        )
        extra = {}
        if kind.key == "fmap":
            template = find_template(
                ctx,
                self.site,
                Kind("fmap", "fmap", "", "fieldmap"),
                self.key[1],
            )
            if kind.suffix == "phasediff":
                extra = {"IntendedFor": self.bold_names()}
        if kind.key == "mp2rage":
            template = find_template(ctx, self.site, T1W, self.key[1])
            extra = MP2RAGE_FIELDS.get(kind.entities[:6], {})
        if kind.key == "perf":
            extra = PERF_FIELDS[kind.suffix]
        if template is None:
            if kind.suffix != "bold" and not extra:
                return  # (no protocol: no sidecar)
            template = TEMPLATES / "_empty.json"
        if scan.spool is None and not dst.exists():
            # (`--sidecars only`: no image to check the template against)
            image = scan.spool if scan.spool is not None else dst
            yield from sidecars.template_sidecar(
                template,
                stem,
                kind.key,
                bold=kind.suffix == "bold",
                image=dst,
                open_image=partial(open, image, "rb"),
                image_name=PurePosixPath(scan.name).name,
            )
            return
        yield Action(
            [template],
            f"{stem}.json",
            partial(write_sidecar, template, dst, kind, extra),
            mode="t",
            kind="sidecar",
            tag=kind.key,
        )

    def gradients(
        self, ctx: RoastContext, scan: Scan, folder: str, stem: Path, dst: Path
    ) -> Iterator[Action]:
        """The gradient tables of a DWI (checked against its volumes)."""
        tables = self.tables.get(folder, {})
        if set(tables) != {".bval", ".bvec"}:
            lg.warning(f"{scan.name}: no gradient table (.bval, .bvec)")
            for ext, data in tables.items():
                yield Action(
                    [],
                    f"{stem}{ext}",
                    partial(write_bytes, data),
                    tag=scan.kind.key,
                )
            return
        yield Action(
            [],
            f"{stem}.bvec",
            partial(write_checked, tables, ".bvec", scan, dst),
            tag=scan.kind.key,
        )
        yield Action(
            [],
            f"{stem}.bval",
            partial(write_checked, tables, ".bval", scan, dst),
            tag=scan.kind.key,
        )

    def close(self) -> None:
        """Remove the spooled files that were not moved into place."""
        for spooled in self.spooled:
            try:
                spooled.unlink()
            except FileNotFoundError:
                pass
            except OSError as e:
                lg.debug(f"{spooled}: {e}")


#: Fields of the MP2RAGE of MPG by inversion (scan table: TI 900/2750 ms,
#: flip angles 3/5 degrees); the T1 map is in ms (as distributed)
MP2RAGE_FIELDS = {
    "inv-1_": {"InversionTime": 0.9, "FlipAngle": 3.0},
    "inv-2_": {"InversionTime": 2.75, "FlipAngle": 5.0},
    "": {"InversionTime": None, "FlipAngle": None},
}

#: Sidecars of the images that the scanner computed (HNU_1)
PERF_FIELDS = {
    "asl": {
        "Description": "The two volumes of the 3D ASL series exported "
        "by the scanner (GE): a perfusion-weighted and a "
        "proton-density image. Their order is not "
        "documented; the labeling parameters neither."
    },
    "cbf": {
        "Description": "Cerebral blood flow computed by the scanner "
        "(GE) from the ASL series",
        "Units": "mL/100g/min",
    },
}

#: Fields that describe the scanner, whatever the protocol
SCANNER = (
    "Manufacturer",
    "ManufacturersModelName",
    "MagneticFieldStrength",
    "SoftwareVersions",
    "ReceiveCoilName",
    "ReceiveCoilActiveElements",
)


def protocol_mismatch(meta: dict, header) -> str | None:
    """
    How a template differs from the image it describes.

    Parameters
    ----------
    meta : dict
        The template
    header : nibabel header
        That of the image

    Returns
    -------
    str | None
        What differs (None: nothing): the slice thickness (any axis of an
        anatomical or diffusion image), the repetition time and the slice
        timing (functional images)
    """
    shape, zooms = header.get_data_shape(), header.get_zooms()
    tr = header_seconds(header)
    # (slices with a gap: their spacing is the size of the voxels)
    spacing = meta.get("SpacingBetweenSlices", meta.get("SliceThickness"))
    if (
        isinstance(spacing, (int, float))
        and len(zooms) >= 3
        and min(abs(z - spacing) for z in zooms[:3]) > 0.06
    ):
        return (
            f"slices every {spacing} mm, voxels "
            f"{'x'.join(f'{z:g}' for z in zooms[:3])} mm"
        )
    expected = meta.get("RepetitionTime")
    if (
        meta.get("SliceTiming") is not None
        and len(shape) > 3
        and len(meta["SliceTiming"]) != shape[2]
    ):
        return f"{len(meta['SliceTiming'])} slice times, {shape[2]} slices"
    if (
        len(shape) > 3
        and tr
        and isinstance(expected, (int, float))
        and abs(tr - expected) > 0.01
    ):
        return f"repetition time {expected} s, {tr:g} s in the header"
    return None


def header_seconds(header) -> float | None:
    """Repetition time of a header, in seconds (None: none, or no unit)."""
    if len(header.get_data_shape()) < 4:
        return None
    scale = {"sec": 1.0, "msec": 1e-3, "usec": 1e-6}.get(
        header.get_xyzt_units()[1]
    )
    tr = float(header["pixdim"][4]) * (scale or 0)
    return float(f"{tr:.6g}") if tr > 0 else None


def write_sidecar(
    template: Path, image: Path, kind: Kind, extra: dict, file
) -> None:
    """
    Write the sidecar of an image from its template, if it fits the image.

    A template that does not (`protocol_mismatch`) is not that of this
    image: only its fields that describe the scanner are written (a note
    in the log). A functional image gets its task, and the repetition
    time of its header if its template has none (or does not fit it).

    Raises
    ------
    ValueError
        A functional image without a repetition time
    """
    import nibabel as nib  # noqa: PLC0415 (only when the action runs)

    from brainspresso.utils.io import read_json, write_json  # noqa: PLC0415

    meta = read_json(template)
    header = nib.load(image).header
    why = protocol_mismatch(meta, header) if meta else None
    if why is not None:
        name = "/".join(template.parts[-3:])
        lg.info(
            f"{image.name}: not the protocol of {name} ({why}): only "
            f"the scanner is described"
        )
        meta = {k: meta[k] for k in SCANNER if k in meta}
    meta = {**meta, **extra}
    if kind.key == "fmap":
        # (the template lists both echoes: one per magnitude image)
        echoes = meta.pop("EchoTime", None)
        if kind.suffix != "phasediff" and isinstance(echoes, list):
            meta["EchoTime"] = echoes[int(kind.suffix[-1]) - 1]
        if kind.suffix != "phasediff":
            meta.pop("EchoTime1", None)
            meta.pop("EchoTime2", None)
    meta = {k: v for k, v in meta.items() if v is not None}
    if kind.suffix == "bold":
        tr = header_seconds(header)
        if (
            why is not None
            and not tr
            and template.name != "_empty.json"
            and "repetition time" not in why
            and isinstance(
                read_json(template).get("RepetitionTime"), (int, float)
            )
        ):
            # (another geometry, and no TR in the header: that of the
            # template, which the header does not contradict)
            meta["RepetitionTime"] = read_json(template)["RepetitionTime"]
        label = re.search(r"task-([A-Za-z0-9]+)", kind.entities)[1]
        meta = {**meta, "TaskName": label}
        if "RepetitionTime" not in meta:
            if not tr:
                raise ValueError(
                    f"{image.name}: no repetition time (not in "
                    f"its template nor its header)"
                )
            meta["RepetitionTime"] = tr
    write_json(meta, file)


#: Conditions of the MSIT (IBA_TRT `behavior.txt`: 0 is fixation)
MSIT = {"1": "congruent", "2": "incongruent"}


def write_events(behavior: bytes, image: Path, file) -> None:
    """
    Write the events of an MSIT run from its `behavior.txt`.

    The file has one row per volume: volume, condition (0: fixation, 1:
    congruent, 2: incongruent), block, response time (ms; -1: none) and
    error (-1: no response, 0: correct, 1: error). Each volume of a
    condition is a trial, which lasts one repetition time.

    Raises
    ------
    ValueError
        If the image has no repetition time
    """
    import nibabel as nib  # noqa: PLC0415 (only when the action runs)

    tr = header_seconds(nib.load(image).header)
    if not tr:
        raise ValueError(f"{image.name}: no repetition time")
    lines = ["onset\tduration\ttrial_type\tblock\tresponse_time\tresponse"]
    for line in behavior.decode("latin-1").splitlines():
        cells = [c.strip() for c in line.split(",")]
        if (
            line.startswith("#")
            or len(cells) < 5
            or not cells[0].isdigit()
            or cells[1] not in MSIT
        ):
            continue
        volume, condition, block, rt, error = cells[:5]
        response = {"-1": "none", "0": "correct", "1": "error"}.get(
            error.split(".")[0], "n/a"
        )
        seconds = "n/a" if float(rt) < 0 else f"{float(rt) / 1000:.4f}"
        lines.append(
            f"{int(volume) * tr:.4f}\t{tr:g}\t{MSIT[condition]}\t"
            f"{block}\t{seconds}\t{response}"
        )
    file.write("\n".join(lines) + "\n")


def member_size(member) -> int | None:
    """Size of a tarball member, or of a file of a bucket folder."""
    info = getattr(member, "info", None)
    if info is not None:
        return info.size
    path = getattr(member, "path", None)
    return Path(path).stat().st_size if isinstance(path, Path) else None


def member_parts(member) -> tuple:
    """Normalised parts of a member's name (as `iter_members` gives)."""
    return getattr(member, "parts", None) or (str(member.name),)


def write_bytes(data: bytes, file) -> None:
    """Write bytes to an opened file."""
    file.write(data)


def write_checked(
    tables: dict[str, bytes], ext: str, scan: Scan, image: Path, file
) -> None:
    """
    Write a gradient table, if both have one entry per volume.

    Raises
    ------
    ValueError
        If a table does not match the image (the image is in place)
    """
    import nibabel as nib  # noqa: PLC0415 (only for DWI)

    shape = nib.load(image).shape
    volumes = shape[3] if len(shape) > 3 else 1
    for name, rows in ((".bval", 1), (".bvec", 3)):
        found = np.loadtxt(io.BytesIO(tables[name]), ndmin=2)
        if found.shape == (volumes, rows):  # (one row per volume)
            found = found.T
        if found.shape != (rows, volumes):
            raise ValueError(
                f"{name} table of {PurePosixPath(scan.name)}"
                f" has shape {found.shape}, expected "
                f"{(rows, volumes)}"
            )
    data = np.loadtxt(io.BytesIO(tables[ext]), ndmin=2)
    if data.shape[0] != (1 if ext == ".bval" else 3):
        data = data.T
    file.write(
        (
            "\n".join(" ".join(f"{x:.6g}" for x in row) for row in data) + "\n"
        ).encode()
    )


# ----------------------------------------------------------------------
#   Participants and visits
# ----------------------------------------------------------------------

#: Values that mean "missing"
MISSING = frozenset(NANS | {"#", "NoPhenotypicData"})

#: Codes of the phenotype files (checked against the BIDS copy of the
#: bucket, `RawDataBIDS/*/participants.tsv`)
CODES = {
    "sex": {"1": "F", "2": "M"},
    "handedness": {
        "R": "R",
        "L": "L",
        "A": "A",
        "Right": "R",
        "Left": "L",
        "Amb": "A",
        "N": "n/a",
    },
    "retest_design": {
        "1": "within session",
        "2": "between sessions",
        "3": "within and between sessions",
    },
    "preceding_condition": {
        "0": "no active task",
        "1": "active task",
        "4": "unknown",
    },
    "visual_stimulation": {
        "1": "fixation",
        "2": "blank screen",
        "3": "work",
        "4": "eyes closed",
    },
    "retest_units": {
        "d": "days",
        "m": "minutes",
        "h": "hours",
        "w": "weeks",
        "y": "years",
    },
}

VISITS = Table(
    {
        "participant_id": ("SUBID", "Subject ID"),
        "visit": "SESSION",
        "sample": "sample",  # (added: the file name)
        "age": ("AGE_AT_SCAN_1", "Age"),
        "sex": "SEX",
        "handedness": ("HANDEDNESS", "Dominant Hand"),
        "fiq": "FIQ",
        "viq": "VIQ",
        "piq": "PIQ",
        "bmi": "BMI",
        "dsm_iv_tr": "DSM_IV_TR",
        "retest_design": "RETEST_DESIGN",
        "retest_duration": "RETEST_DURATION",
        "retest_units": "RETEST_UNITS",
        "preceding_condition": "PRECEDING_CONDITION",
        "visual_stimulation": "VISUAL_STIMULATION_CONDITION",
        "resting_state_instruction": "RESTING_STATE_INSTRUCTION",
        "time_of_day": "TIME_OF_DAY",
        "season": "SEASON",
        "satiety": "SATIETY",
        "lmp": "LMP",
    },
    CODES,
    nans=MISSING,
    label=lambda v: subject_label(str(v).strip()) or "",
)

#: Columns of `participants.tsv` (those of the baseline visit)
PARTICIPANTS = (
    "participant_id",
    "sample",
    "age",
    "sex",
    "handedness",
    "fiq",
    "viq",
    "piq",
    "bmi",
    "dsm_iv_tr",
)


def phenotype_files(source: Path) -> list[Path]:
    """Phenotype files of the sites."""
    if not source.is_dir():
        return []
    return sorted_paths(
        p
        for p in source.iterdir()
        if p.is_file()
        and re.search(
            r"phenotypic_data\.csv$|_phenodata\.csv$", p.name, re.IGNORECASE
        )
    )


def sample_of(path: Path) -> str:
    """Sample of a phenotype file (`BMB_1`, `IBATRT`: `IBA_TRT`)."""
    stem = re.sub(
        r"_(phenotypic_data|corr_phenodata)$",
        "",
        path.stem,
        flags=re.IGNORECASE,
    )
    return {"IBATRT": "IBA_TRT", "nki_2": "NKI_2", "NKI_1": "NKI_TRT"}.get(
        stem, stem
    )


def visit_rows(paths: list[Path]) -> list[list[str]]:
    """
    Read every visit of every phenotype file.

    The visit of NKI_2 (one row per subject, no visit) is `Baseline`; its
    sex codes are not documented: `n/a`.

    Raises
    ------
    roast.tables.TableError
        If a file cannot be read
    """
    header = list(VISITS.columns)
    out = [header]
    for path in paths:
        sheet = read_csv(path)
        where = {c: sheet.find(VISITS.names(c)) for c in header}
        sample = sample_of(path)
        for _, cells in sheet.rows:
            label = VISITS.label(
                str(sheet.cell(cells, where["participant_id"]) or "")
            )
            if not label:
                continue
            row = [f"sub-{label}"]
            for column in header[1:]:
                if column == "sample":
                    row.append(sample)
                elif where[column] is None:
                    row.append("Baseline" if column == "visit" else "n/a")
                elif column == "sex" and sample == "NKI_2":
                    row.append("n/a")
                else:
                    row.append(
                        VISITS.convert(
                            column, sheet.cell(cells, where[column])
                        )
                    )
            row[1] = row[1].capitalize() if row[1] != "n/a" else "Baseline"
            out.append(row)
    return out


def participant_rows(paths: list[Path]) -> list[list[str]]:
    """The baseline visit of each subject (else its first)."""
    rows = visit_rows(paths)
    header, rows = rows[0], rows[1:]
    index = [header.index(c) for c in PARTICIPANTS]
    out: dict[str, list[str]] = {}
    for row in rows:
        if row[0] not in out or (
            row[1] == "Baseline" and out[row[0]][1] != "Baseline"
        ):
            out[row[0]] = row
    return [
        list(PARTICIPANTS),
        *([out[k][i] for i in index] for k in sorted(out)),
    ]


def roast_meta(ctx: RoastContext) -> Iterator[Action]:
    """Write the dataset files, participants and visits tables."""
    paths = phenotype_files(ctx.source)
    raw = ctx.layout.raw
    if ctx.wants("meta"):
        yield from copy_templates(
            ctx, ["README", "dataset_description.json", "participants.json"]
        )
        if paths:
            yield table_action(
                ctx,
                raw / "participants.tsv",
                partial(participant_rows, paths),
                paths,
            )
        else:
            yield Fail(
                "no phenotype file found (harvest `--keys meta`)",
                name="participants.tsv",
                tag="meta",
            )
    if ctx.wants("pheno") and paths:
        folder = ctx.layout.phenotype
        yield table_action(
            ctx,
            folder / "visits.tsv",
            partial(visit_rows, paths),
            paths,
            tag="pheno",
        )
        yield from copy_templates(
            ctx, {"phenotype/visits.json": folder / "visits.json"}, tag="pheno"
        )


# ----------------------------------------------------------------------
#   Python API
# ----------------------------------------------------------------------

#: Roast `<root>` (the `CoRR` folder): `roast(root, keys=..., sub=...)`
roast = python_api(roast_corr, KEYS, folder="CoRR", width=0, example=3001)
