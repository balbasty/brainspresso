"""
GSP: convert the Dataverse tarballs to BIDS.

Expected input
--------------
GSP/sourcedata/
    GSP_list_140630.csv             (every subject, its first session)
    GSP_retest_140630.csv           (69 subjects, both sessions)
    GSP_part{1..10}_140630.tar      (SubNNNN_Ses1/SubNNNN_Ses1_Scan_NN_
                                     {ANAT1,BOLD1,BOLD2}.nii.gz)
    GSP_retest_140630.tar           (SubNNNN_Ses{1,2}/...)

Output (study layout)
---------------------
GSP/rawbids/
    README, dataset_description.json, participants.{tsv,json},
    sessions.json, scans.json
    phenotype/{flanker,mental_rotation,morphometry[_retest]}.{tsv,json}
    sub-{04d}/
        sub-{04d}_sessions.tsv
        ses-{1,2}/
            sub-{04d}_ses-{n}_scans.tsv
            anat/sub-{04d}_ses-{n}_T1w.{nii.gz,json}
            func/sub-{04d}_ses-{n}_task-rest_run-{1,2}_bold.{nii.gz,json}

With `--layout flat`, the content of `rawbids/` is in `GSP/` itself.

Sessions: `ses-1` is the scan of the main release (every subject),
`ses-2` the retest scan of the 69 test-retest subjects (`Subject_Rescan_ID`
of the list: `Sub<N>_Ses2`, the same subject). The `Ses1` images of the
retest tarball are those of the main release (GSP README): only its
`Ses2` images are extracted.

Tables (written complete to `.brainspresso/orig/`, trimmed to what is on
disk): participants (demographics of the first session), sessions (age
bin, scanner, console, days since `ses-1`), scans (the quality measures
of the rest runs), and three phenotype tables (`pheno`): the flanker and
mental rotation tasks (subjects with behavioural data) and the
FreeSurfer 4.5 morphometrics of each session (computed by the GSP before
defacing).

Each tarball (uncompressed) is read once, member by member, by its own
shard (`roast/parts/<name>`). A missing tarball is skipped with a
warning (the release is often harvested in part).
"""

from __future__ import annotations

import re
from logging import WARNING, getLogger
from pathlib import Path
from typing import Iterator

from brainspresso.actions import Action, Fail
from brainspresso.actions.archive import ExtractMember
from brainspresso.bids.keys import KeyAliases
from brainspresso.roast import RoastContext, archives, copy_templates
from brainspresso.roast.helpers import (
    archive_shards,
    attempt,
    missing_input,
)
from brainspresso.roast.run import python_api
from brainspresso.roast.sidecars import template_config, template_sidecar
from brainspresso.roast.tables import Sheet, TableError, read_csv, table_action
from brainspresso.utils.archive import TarArchive

lg = getLogger(__name__)

__all__ = ["KEYS", "roast", "roast_gsp"]

TEMPLATES = Path(__file__).parent / "templates"
WIDTH = 4  # subject labels: `sub-0001`

LIST = "GSP_list_140630.csv"
RETEST = "GSP_retest_140630.csv"
PARTS = tuple(f"GSP_part{n}_140630.tar" for n in range(1, 11))
RETEST_TAR = "GSP_retest_140630.tar"

KEYS = KeyAliases(
    {"all": {"meta": {"meta", "pheno"}, "raw": {"T1w", "rest"}}},
    bids={
        "T1w": {"datatype": ["anat"], "suffix": ["T1w"]},
        "rest": {"datatype": ["func"], "suffix": ["bold"], "task": ["rest"]},
    },
    folders={"pheno": ["phenotype"]},
)
IMAGE_KEYS = ("T1w", "rest")

#: Members: `[<dir>/]Sub<N>_Ses<n>_Scan_<NN>_{ANAT,BOLD}<k>.nii.gz`
MEMBER = re.compile(
    r"(?:.*/)?Sub(\d+)_Ses(\d+)_Scan_\d+_(ANAT|BOLD)(\d+)"
    r"\.nii\.gz"
)

#: Subject and session of a `Subject_ID` (`Sub0001_Ses1`)
SUBJECT_ID = re.compile(r"Sub(\d+)_Ses(\d+)")


def roast_gsp(ctx: RoastContext) -> Iterator:
    """
    Roast GSP: metadata, then one shard per tarball.

    Parameters
    ----------
    ctx : RoastContext
        Context of the roast

    Yields
    ------
    Action | Shard
        Metadata actions, then the shards of the tarballs
    """
    if ctx.wants("meta") or ctx.wants("pheno"):
        yield from roast_meta(ctx)
    if not ctx.wants_any(IMAGE_KEYS):
        return
    found = []
    for name in (*PARTS, RETEST_TAR):
        path = ctx.source / name
        if not path.exists():
            yield from missing_input(
                f"{name} not found",
                name=name,
                tag="parts",
                required=False,
                level=WARNING,
                logger=lg,
            )
            continue
        found.append(path)
    if not found:
        yield Fail(
            "no tarball found (harvest `--keys raw` first)",
            name="raw",
            tag="parts",
        )
        return
    config = template_config(ctx.resource, ["T1w.json", "bold.json"])
    yield from archive_shards(
        ctx,
        found,
        roast_tar,
        tag="parts",
        keys=IMAGE_KEYS,
        config=lambda path: config,
    )


# ----------------------------------------------------------------------
#   Images
# ----------------------------------------------------------------------


def parse_member(name: str) -> tuple[str, str, str, int] | None:
    """
    Parse a member of a tarball.

    Parameters
    ----------
    name : str
        `Sub0001_Ses1/Sub0001_Ses1_Scan_02_BOLD1.nii.gz`

    Returns
    -------
    (str, str, str, int) | None
        Subject label (`0001`), session (`1`), key (`T1w`, `rest`) and
        run; None for other members
    """
    match = MEMBER.fullmatch(name)
    if not match:
        return None
    sub, ses, kind, run = match.groups()
    key = "T1w" if kind == "ANAT" else "rest"
    return f"{int(sub):0{WIDTH}d}", str(int(ses)), key, int(run)


def image_stem(
    ctx: RoastContext, sub: str, ses: str, key: str, run: int
) -> Path:
    """Output path of an image, without extension."""
    folder = ctx.layout.raw / f"sub-{sub}" / f"ses-{ses}"
    if key == "T1w":
        # (one anatomical scan per session; a second one: `run-<k>`)
        entities = f"run-{run}_" if run > 1 else ""
        return folder / "anat" / f"sub-{sub}_ses-{ses}_{entities}T1w"
    return folder / "func" / f"sub-{sub}_ses-{ses}_task-rest_run-{run}_bold"


def roast_tar(ctx: RoastContext, path: Path) -> Iterator[Action]:
    """
    Extract the images of the selected subjects of a tarball (a shard).

    Parameters
    ----------
    ctx : RoastContext
        Context of the roast
    path : Path
        The tarball

    Yields
    ------
    Action
        Per image: the image, then its sidecar (a template); a `Fail` if
        the tarball cannot be read
    """
    retest = path.name == RETEST_TAR
    sessions = ctx.selection.base.ses
    try:
        with archives.reading(path, opener=TarArchive) as tar:
            for member in tar:
                parsed = parse_member(member.path)
                if parsed is None:
                    continue
                sub, ses, key, run = parsed
                # (every subject is reported, before the key prunes it)
                if not ctx.keeps_subject(sub):
                    continue
                if retest and ses == "1":
                    continue  # (the images of the main release)
                if sessions and ses not in sessions:
                    continue
                if not ctx.wants(key):
                    continue
                stem = image_stem(ctx, sub, ses, key, run)
                image = Path(f"{stem}.nii.gz")
                yield ExtractMember(tar.archive, member.info, image, tag=key)
                yield from sidecar_actions(ctx, stem, key, image, member)
    except archives.ArchiveError as e:
        yield e.fail(tag="parts")


def sidecar_actions(
    ctx: RoastContext, stem: Path, key: str, image: Path, member
) -> Iterator[Action]:
    """The sidecar of an image: its template (`T1w.json`, `bold.json`)."""
    if not ctx.accepts("sidecar"):
        return
    name = "T1w.json" if key == "T1w" else "bold.json"
    template = ctx.resource(name)
    if template is None:
        yield Fail(f"{name} not found", name=f"{stem.name}.json", tag=key)
        return
    yield from template_sidecar(
        Path(template),
        stem,
        key,
        bold=key == "rest",
        image=image,
        open_image=member.open,
        image_name=Path(member.name).name,
    )


# ----------------------------------------------------------------------
#   Tables
# ----------------------------------------------------------------------

HANDEDNESS = {"RHT": "R", "LFT": "L", "AMB": "A"}

#: participants.tsv: BIDS column -> CSV column (of the list)
PARTICIPANTS = {
    "sex": "Sex",
    "age": "Age_Bin",
    "handedness": "Hand",
    "education": "Educ",
    "race_ethnicity": "Race_Ethn",
}

#: <sub>_sessions.tsv (after `session_id`)
SESSIONS = {
    "age": "Age_Bin",
    "scanner": "Scanner_Bin",
    "console": "Console",
    "delay": "Delay",
}

#: <sub>_<ses>_scans.tsv (after `filename`), of a rest run `BOLD<run>`
SCANS = {
    "ssnr": "_sSNR",
    "motion_micro": "_MotMicro",
    "motion_max": "_MotAbsMax",
}

#: phenotype/<name>.tsv: BIDS column -> CSV column
FLANKER = {
    "switch_correct": "Flank_S_CORRpc",
    "switch_rt_mean": "Flank_S_meanRTcorr",
    "switch_rt_median": "Flank_S_medRTcorr",
    "switch_score": "Flank_S_score",
    "nonswitch_correct": "Flank_NS_CORRpc",
    "nonswitch_rt_mean": "Flank_NS_meanRTcorr",
    "nonswitch_rt_median": "Flank_NS_medRTcorr",
    "nonswitch_score": "Flank_NS_score",
    "total_correct": "Flank_CORRpc",
    "total_rt_mean": "Flank_meanRTcorr",
    "total_rt_median": "Flank_medRTcorr",
    "total_score": "Flank_TOT_score",
}
MENTAL_ROTATION = {
    f"{name}_{measure}": f"MenRot_{angle}_{column}"
    for angle, name in (
        ("0", "rot0"),
        ("80", "rot80"),
        ("120", "rot120"),
        ("160", "rot160"),
        ("TOT", "total"),
    )
    for measure, column in (
        ("correct", "CORRpc"),
        ("rt_mean", "meanRTcorr"),
        ("rt_median", "medRTcorr"),
    )
}
#: FreeSurfer regions of the thickness columns (Desikan-Killiany names)
REGIONS = {
    "rACC": "rostralanteriorcingulate",
    "cMF": "caudalmiddlefrontal",
    "lOcc": "lateraloccipital",
    "lingual": "lingual",
    "cACC": "caudalanteriorcingulate",
    "PCC": "posteriorcingulate",
    "isthmusACC": "isthmuscingulate",
    "Parahipp": "parahippocampal",
    "Fform": "fusiform",
    "supF": "superiorfrontal",
    "iPar": "inferiorparietal",
    "Ins": "insula",
}
MORPHOMETRY = {
    "icv": "ICV",
    "brainseg_vol": "BrainSegVol",
    "brainseg_vol_nonvent": "BrainSegVolNonVent",
    "cc_posterior_vol": "postCorCall_Vol",
    "cc_midposterior_vol": "midpostCorCall_Vol",
    "cc_central_vol": "centCorCall_Vol",
    "cc_midanterior_vol": "midantCorCall_Vol",
    "cc_anterior_vol": "antCorCall_Vol",
    **{
        f"{h}_{name}": f"{s}_{column}"
        for name, column in (
            ("thickness_mean", "AvgCortThick"),
            ("area_total", "TotCortSurfArea"),
            ("amygdala_vol", "Amy_Vol"),
            ("hippocampus_vol", "Hipp_Vol"),
        )
        for h, s in (("lh", "L"), ("rh", "R"))
    },
    **{
        f"{h}_{region}_thickness": f"{s}_{code}_Thick"
        for code, region in REGIONS.items()
        for h, s in (("lh", "L"), ("rh", "R"))
    },
}
#: phenotype/<name>.tsv: (BIDS column -> CSV column, session of the
#: rows, `session_id` column). One row per participant (the index of a
#: phenotype table): the morphometry of the retest scans has its own
#: table, as in the release (`GSP_retest_140630.csv`)
PHENOTYPES = {
    "flanker": (FLANKER, "1", False),
    "mental_rotation": (MENTAL_ROTATION, "1", False),
    "morphometry": (MORPHOMETRY, "1", True),
    "morphometry_retest": (MORPHOMETRY, "2", True),
}


def read_sessions(
    path_list: Path, path_retest: Path | None
) -> dict[tuple[str, str], dict[str, str]]:
    """
    Read the rows of the CSV files, by subject and session.

    Parameters
    ----------
    path_list : Path
        `GSP_list_140630.csv` (CR line endings: read as any CSV)
    path_retest : Path | None
        `GSP_retest_140630.csv` (None: not harvested)

    Returns
    -------
    dict[(str, str), dict[str, str]]
        `{(sub, ses): {column: cell}}`: the rows of the list (`ses-1`),
        then the rows of the retest file that the list lacks (`ses-2`;
        its `Ses1` rows are those of the list, which wins); `Delay` is
        0 in the `ses-1` rows that have none

    Raises
    ------
    TableError
        If a file cannot be read or has no `Subject_ID` column
    """
    out: dict[tuple[str, str], dict[str, str]] = {}
    for path in filter(None, (path_list, path_retest)):
        sheet = read_csv(path)
        for key, row in sheet_rows(sheet):
            if key in out:
                continue
            out[key] = row
    for (sub, ses), row in out.items():
        if ses == "1" and not row.get("Delay", "").strip():
            row["Delay"] = "0"
    return out


def sheet_rows(sheet: Sheet) -> Iterator[tuple[tuple[str, str], dict]]:
    """Rows of a CSV file of GSP: `((sub, ses), {column: cell})`."""
    if sheet.find("Subject_ID") is None:
        raise TableError(f"{sheet.name}: no column Subject_ID")
    header = [str(h).strip() for h in sheet.header]
    for line, cells in sheet.rows:
        row = dict(zip(header, (str(c).strip() for c in cells)))
        match = SUBJECT_ID.fullmatch(row.get("Subject_ID", ""))
        if not match:
            lg.warning(
                f"{sheet.name}, line {line}: subject "
                f"{row.get('Subject_ID')!r} (skipped)"
            )
            continue
        yield (f"{int(match[1]):0{WIDTH}d}", str(int(match[2]))), row


def cell(row: dict, column: str) -> str:
    """A cell of a CSV row (`n/a` if empty or missing)."""
    return row.get(column, "").strip() or "n/a"


def participant_rows(rows: dict) -> list[list[str]]:
    """participants.tsv: header, then one row per subject (`ses-1`)."""
    out = [["participant_id", *PARTICIPANTS]]
    for (sub, ses), row in sorted(rows.items()):
        if ses != "1":
            continue
        cells = [cell(row, column) for column in PARTICIPANTS.values()]
        cells[2] = HANDEDNESS.get(cells[2], cells[2])
        out.append([f"sub-{sub}", *cells])
    return out


def session_rows(rows: dict) -> dict[str, list[list[str]]]:
    """`{sub: <sub>_sessions.tsv}`: header, then one row per session."""
    out: dict[str, list[list[str]]] = {}
    for (sub, ses), row in sorted(rows.items()):
        table = out.setdefault(sub, [["session_id", *SESSIONS]])
        table.append(
            [
                f"ses-{ses}",
                *(cell(row, column) for column in SESSIONS.values()),
            ]
        )
    return out


def scan_rows(sub: str, ses: str, row: dict) -> list[list[str]]:
    """`<sub>_<ses>_scans.tsv`: the T1w, then the rest runs it lists."""
    out = [["filename", *SCANS]]
    prefix = f"sub-{sub}_ses-{ses}"
    out.append([f"anat/{prefix}_T1w.nii.gz", *["n/a"] * len(SCANS)])
    for run in (1, 2):
        if not row.get(f"BOLD{run}", "").strip():
            continue
        out.append(
            [
                f"func/{prefix}_task-rest_run-{run}_bold.nii.gz",
                *(
                    cell(row, f"BOLD{run}{suffix}")
                    for suffix in SCANS.values()
                ),
            ]
        )
    return out


def phenotype_rows(
    rows: dict, columns: dict, session: str = "1", with_session: bool = False
) -> list[list[str]]:
    """
    A phenotype table: header, then the rows that have a value.

    Parameters
    ----------
    rows : dict
        `read_sessions`
    columns : dict[str, str]
        BIDS column -> CSV column
    session : str
        Session of the rows (one row per participant)
    with_session : bool
        Add a `session_id` column (the scan that the measures are of)
    """
    out = [
        ["participant_id", *(["session_id"] if with_session else []), *columns]
    ]
    for (sub, ses), row in sorted(rows.items()):
        if ses != session:
            continue
        cells = [cell(row, column) for column in columns.values()]
        if all(c == "n/a" for c in cells):
            continue
        out.append(
            [f"sub-{sub}", *([f"ses-{ses}"] if with_session else []), *cells]
        )
    return out


def roast_meta(ctx: RoastContext) -> Iterator[Action]:
    """
    Write the dataset files and the tables.

    Parameters
    ----------
    ctx : RoastContext
        Context of the roast

    Yields
    ------
    Action
        Copies of the templates, then the tables (pristine)
    """
    raw = ctx.layout.raw
    if ctx.wants("meta"):
        yield from copy_templates(
            ctx,
            [
                "README",
                "dataset_description.json",
                "participants.json",
                "sessions.json",
                "scans.json",
            ],
        )
    if ctx.wants("pheno"):
        yield from copy_templates(
            ctx, [f"phenotype/{name}.json" for name in PHENOTYPES]
        )
    path_list = ctx.source / LIST
    if not path_list.exists():
        yield Fail(
            f"{LIST} not found (harvest `--keys meta`)",
            name="participants.tsv",
            tag="meta",
        )
        return
    path_retest = ctx.source / RETEST
    if not path_retest.exists():
        lg.info(f"{RETEST} not found: no ses-2 in the tables")
        path_retest = None
    sources = [p for p in (path_list, path_retest) if p]
    rows, error = attempt(
        read_sessions,
        path_list,
        path_retest,
        fail_name="participants.tsv",
        fail_tag="meta",
        fail_errors=(OSError, ValueError, TableError),
    )
    if error:
        yield error
        return
    if ctx.wants("meta"):
        yield table_action(
            ctx, raw / "participants.tsv", participant_rows(rows), sources
        )
        for sub, table in session_rows(rows).items():
            yield table_action(
                ctx,
                raw / f"sub-{sub}" / f"sub-{sub}_sessions.tsv",
                table,
                sources,
            )
        for (sub, ses), row in sorted(rows.items()):
            folder = raw / f"sub-{sub}" / f"ses-{ses}"
            yield table_action(
                ctx,
                folder / f"sub-{sub}_ses-{ses}_scans.tsv",
                scan_rows(sub, ses, row),
                sources,
            )
    if ctx.wants("pheno"):
        for name, (columns, session, with_session) in PHENOTYPES.items():
            yield table_action(
                ctx,
                raw / "phenotype" / f"{name}.tsv",
                phenotype_rows(rows, columns, session, with_session),
                sources,
                tag="pheno",
            )


# ----------------------------------------------------------------------
#   Python API
# ----------------------------------------------------------------------

#: Roast `<root>` (the `GSP` folder): `roast(root, keys=..., sub=...)`
roast = python_api(roast_gsp, KEYS, folder="GSP", width=WIDTH, example=1)
