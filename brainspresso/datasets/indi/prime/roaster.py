"""
PRIME-DE: convert the archives of a collection to BIDS (one roaster).

The roaster of every collection (`collections.COLLECTIONS`); the one it
roasts is `ctx.options["collection"]` (its site, set by
`PrimeDataset.roast_options` and by `python_roast`).

Expected input
--------------
PRIME-DE/<site>/sourcedata/
    <archive>                     (`Collection.archives`, e.g. ecnu.tar.gz:
                                   site-ecnu/sub-<6d>/ses-<3d>/<datatype>/...,
                                   site-ecnu/dataset_description.json)
    phenotype/<table>.csv         (the tables of the INDI page, if any)

Output (study layout)
---------------------
PRIME-DE/<site>/
    dataset_description.json      (DatasetType "study")
    rawbids/
        README, dataset_description.json (licence, authors, citations)
        participants.{tsv,json}   (species, sex, age, weight, ...)
        sub-<label>/[sub-<label>_sessions.tsv]
        sub-<label>/ses-<label>/<datatype>/<repaired BIDS names>

With `--layout flat`, the content of `rawbids/` is in `PRIME-DE/<site>/`.

A collection of derivatives (`kind="derivative"`, georgetown): the raw
dataset has its README and description only; the shard of its archive
is `afni.roast_afni` (AFNI datasets to NIfTI in
`derivatives/<derivative>/`, with its README, description and
`.bidsignore`), and the participants table is that of the derivative
dataset. An encrypted collection (`access="encrypted"`): the shard reads
the copy that the user decrypted (`decrypted_archive`: `--decrypted`, or
`Collection.decrypted_name` in `sourcedata/`, a gzip file), under the
task of the encrypted archive; without it, one `Fail` that says how to
get the password and decrypt it. The encrypted archive is never read.

Members
-------
Each member goes through `Collection.remap`: junk (`._*`, `.DS_Store`,
`__MACOSX`) dropped, the wrapper folder stripped, the rename rules
(regexes), `bids.repair.repair_name` (`run_1` -> `run-1`), the named
rules (`drop_entities`, `entity_map`, `default_task`) and the entity
order applied. Members below a subject folder are written at that path
(images and bval/bvec copied as they are); two members of one output
are an error (both named). The top-level files of the archive are not
copied: the curated ones replace them, except, with `participants =
"archive"`, its `participants.tsv`/`.json` and `phenotype/` tables,
which are staged (`sourcedata/archive-tables/<archive>/`) and win.
Other members (outside the subject folders, labels that are not BIDS
labels, in its folders or its file name, unsafe names, links) are
skipped, with one note per archive.

Sidecars are the archive's own, repaired (`bids.repair.rename_keys`,
`repair_sidecar`, `task_name`: `TaskName` from the task entity; keys
whose value is not finite, `NaN`/`Infinity`, dropped with a note) and
written after their image (a sidecar stored before its image waits for
it). Values that the roaster adds (`TaskName`; a bold `RepetitionTime`
from the NIfTI header) are only added where the collection's sidecar
templates (`Collection.sidecars`, top-level sidecars: BIDS inheritance)
do not give them; a bold image whose sidecar and templates have no
`RepetitionTime`, and whose header has none, is an error of its
sidecar. A bold image without a sidecar gets one if something is
missing; a sidecar without an image is not written (a note).

Each archive is read once, forward only, by one shard (`archive_shards`:
its scope is the BIDS keys of the collection and the subjects it holds).
The participants (and sessions) tables are written by the `finalize`
hook, once the images are on disk (`phenotype`: the archive's tables,
the page tables, else the bundled ones; every subject on disk has a
row). What the user should know (a table missing or changed, members
skipped) is a `Note`: a row of the display, logged as a warning, and
printed after the display by `bx` (`PrimeDataset.roast`, from
`Report.notes`: those of the shards run in workers, and of the shards
skipped as unchanged, kept in their task records, included).

Subject labels that hold a species (`Collection.label_species`,
Utrecht's `sub-032224PanTroglodytesTroglodytes`) are written with their
BIDS label (`sub-032224`); the shard stages the map of the labels of
its archive and their species (`sourcedata/archive-tables/<archive>/
labels.tsv`), which `finalize` reads into the `species` column. The
labels are decided once from the whole listing of the archive
(`Collection.labels`: its bundled index, else a listing pass before the
extraction): a label whose BIDS label another subject of the archive has
keeps the archive's label (BIDS labels stay unique; a note).

Derivatives (`Collection.derivatives`, the key `derivatives`, off by
default): the members below `derivatives/<folder>/` of the archive are
copied to `derivatives/<name>/` (renamed by the rules of the
derivative); their sidecars are read and completed (`fields`, the
`SpatialReference` of non-standard spaces, `bids:` URIs pointed at the
renamed files); an image of a non-standard space without sidecar gets
one. Each derivative has a curated description (`DatasetLinks` to the
raw dataset and the other derivatives), README and `.bidsignore`.

A `--sub` that no archive holds (nothing on disk, no shard saw it) is a
`UsageError` after the roast (`check_subjects`), from `bx` and from the
Python API (`python_roast`).
"""

from __future__ import annotations

import functools
import json
import math
import os
import re
from logging import getLogger
from pathlib import Path, PurePosixPath
from typing import Iterator

from brainspresso.actions import Action, CopyJSON, Fail, WriteJSON
from brainspresso.actions import Note as _Note
from brainspresso.actions.archive import ExtractMember
from brainspresso.actions.state import read_task_states
from brainspresso.actions.writers import WriteBytes, WriteText
from brainspresso.bids.harvest import check_selected_subjects
from brainspresso.bids.layout import resolve_layout
from brainspresso.bids.repair import (
    TASK_SUFFIXES,
    loads,
    rename_keys,
    repair_sidecar,
    repair_table,
    task_name,
    unquote,
)
from brainspresso.bids.select import Selection
from brainspresso.convert.nifti import header_tr
from brainspresso.datasets.base import KeySpec
from brainspresso.datasets.indi.prime import afni
from brainspresso.datasets.indi.prime.collection import (
    ANY,
    DERIVATIVES,
    LABEL,
    Collection,
    Derivative,
)
from brainspresso.datasets.indi.prime.collections import COLLECTIONS
from brainspresso.datasets.indi.prime.phenotype import (
    STANDARD,
    apply_defaults,
    archive_participants,
    complete,
    header,
    page_tables,
    participants_json,
    render,
    session_header,
    sessions_json,
)
from brainspresso.errors import UsageError
from brainspresso.roast import RoastContext, archives
from brainspresso.roast.context import as_list
from brainspresso.roast.helpers import archive_shards, skipped_by_harvest
from brainspresso.roast.run import python_api
from brainspresso.roast.sidecars import repetition_time, template_config
from brainspresso.roast.tables import TableError, table_action
from brainspresso.sources.base import subject_labels
from brainspresso.utils.archive import TarArchive, is_unsafe
from brainspresso.utils.io import write_json

lg = getLogger(__name__)

__all__ = [
    "RULES",
    "MemberSidecar",
    "Note",
    "check_subjects",
    "python_roast",
    "roast_prime",
    "roasted_subjects",
]

#: Version of the member rules of the roaster (renames, repairs): in the
#: signature of the archive shards, so that a change re-reads them
#: (3: file name labels checked, non-finite sidecar values dropped,
#: notes kept in the task records)
RULES = 3
#: Extensions of images
IMAGES = (".nii.gz", ".nii")
#: Top-level tables of an archive that win with `participants="archive"`
ARCHIVE_TABLES = ("participants.tsv", "participants.json")
#: Folder of the staged tables of the archives (in `sourcedata/`)
STAGED = "archive-tables"
#: Staged map of the subject labels of an archive (`label_species`)
LABELS = "labels.tsv"
#: Top-level files of a derivative of the archive that are not copied
#: (the curated ones replace them)
DERIVATIVE_TOP = (
    "dataset_description.json",
    "README",
    "README.md",
    "README.txt",
    ".bidsignore",
)
#: Progress group of the notes
NOTES = "notes"
#: First bytes of a gzip file (a decrypted archive)
GZIP_MAGIC = b"\x1f\x8b"
#: First bytes of an archive encrypted by `openssl enc -a` (base64 of
#: `Salted__`)
SALTED = b"U2FsdGVkX1"
#: Extension of a file name (BIDS: `.nii.gz`, `.json`; not `.5mm`)
EXTENSION = re.compile(r"(\.[A-Za-z][A-Za-z0-9]*)+$")


class Note(_Note):
    """
    Something the user should know, that is not an error.

    A row of the display (tag `notes`, counted as done), logged as a
    warning (`actions.Note`): the summary `bx` prints after the display
    (`PrimeDataset.roast`) collects these.

    Parameters
    ----------
    message : str
        The note
    name : str
        Name shown in the display
    tag : str
        Progress group (default: `notes`)
    """

    def __init__(self, message: str, *, name: str = "", tag: str = NOTES):
        super().__init__(message, name=name, tag=tag, logger=lg)


def collection_of(ctx: RoastContext) -> Collection:
    """The collection of a roast (`ctx.options["collection"]`)."""
    return COLLECTIONS[ctx.options["collection"]]


def templates_of(ctx: RoastContext, collection: Collection) -> Path:
    """Folder of the templates of a roast (`templates/<site>/`)."""
    return Path(ctx.templates) if ctx.templates else collection.templates


def roast_prime(ctx: RoastContext) -> Iterator:
    """
    Roast a PRIME-DE collection (the roaster of its `s3` source).

    Parameters
    ----------
    ctx : RoastContext
        Context of the roast (`options["collection"]`: its site)

    Yields
    ------
    Action | Shard
        README and description, the top-level sidecar templates, then
        one shard per archive (the tables: `finalize_prime`)
    """
    collection = collection_of(ctx)
    raw = Path(ctx.layout.raw)
    derivative = collection.kind == "derivative"
    if ctx.wants("meta"):
        yield WriteText(collection.readme(), raw / "README", tag="meta")
        yield WriteJSON(
            collection.description(),
            raw / "dataset_description.json",
            tag="meta",
        )
        if derivative:
            root = afni.afni_root(ctx, collection)
            yield WriteText(
                collection.afni_readme(), root / "README", tag="meta"
            )
            yield WriteJSON(
                collection.afni_description(),
                root / "dataset_description.json",
                tag="meta",
            )
            yield WriteText(afni.BIDSIGNORE, root / ".bidsignore", tag="meta")
    templates = templates_of(ctx, collection)
    for name in collection.sidecars:
        dst = raw / name
        if ctx.keeps(dst):
            yield CopyJSON(
                templates / name, dst, tag=ctx.selection.key_of(name) or "meta"
            )
    staging = stages_tables(ctx, collection)
    derivatives = wants_derivatives(ctx, collection)
    if derivatives:
        yield from derivative_files(ctx, collection)
    if not (
        staging or derivatives or any(ctx.wants(k) for k in collection.keys)
    ):
        return
    found, names = [], {}
    for key in collection.archives:
        path = ctx.source / key
        if collection.encrypted:
            # (the copy that the user decrypted; never the ciphertext)
            path, fail = decrypted_archive(ctx, collection, key)
            if fail is not None:
                yield fail
                continue
            found.append(path)
            names[path] = PurePosixPath(key).name
        elif path.exists():
            found.append(path)
        elif skipped_by_harvest(ctx, path.name):
            lg.info(
                f"{path.name}: not harvested (its index holds no "
                f"selected subject)"
            )
        else:
            yield Fail(
                f"{key} not found in {ctx.source} (harvest it first)",
                name=path.name,
                tag="raw",
            )
    yield from archive_shards(
        ctx,
        found,
        afni.roast_afni if derivative else roast_archive,
        tag="raw",
        keys=(
            *collection.keys,
            *(("meta",) if staging else ()),
            *((DERIVATIVES,) if derivatives else ()),
        ),
        # (an encrypted collection: the task of its archive, whatever the
        # name of the decrypted copy)
        id=(lambda path: f"roast/raw/{names[path]}") if names else None,
        config=lambda path: shard_config(ctx, collection),
    )


def decrypted_archive(
    ctx: RoastContext, collection: Collection, key: str
) -> tuple[Path | None, Fail | None]:
    """
    The decrypted copy of an encrypted archive (the user's).

    `--decrypted PATH` (`ctx.options["decrypted"]`), else
    `Collection.decrypted_name` next to the encrypted archive in
    `sourcedata/`. It must be a gzip file: the ciphertext (base64 of
    `Salted__`, as INDI encrypts) or any other file is refused. The
    encrypted archive itself is never read.

    Returns
    -------
    path : Path | None
        The decrypted archive (None: refused)
    fail : Fail | None
        Why it is refused, with how to get the password and decrypt the
        archive (`Collection.access_guidance`)
    """
    given = ctx.options.get("decrypted")
    source = Path(ctx.source)
    if given and len(collection.archives) > 1:
        return None, Fail(
            f"{collection.name}: --decrypted names one archive, and the "
            f"collection has {len(collection.archives)}: put the decrypted "
            f"copy of each next to its encrypted archive in {source} "
            f"(its name without `_encrypted`) instead",
            name=PurePosixPath(key).name,
            tag="raw",
        )
    path = (
        Path(given)
        if given
        else source
        / PurePosixPath(key).with_name(collection.decrypted_name(key))
    )
    guidance = "\n".join(collection.access_guidance(source))
    name = PurePosixPath(key).name
    if not path.is_file():
        harvested = (source / key).is_file()
        why = (
            f"{path} not found: roast reads the copy of {name} that you "
            f"decrypted"
            + (
                ""
                if harvested
                else f" ({name} is not in {source} either: harvest it first)"
            )
        )
        return None, Fail(
            f"{collection.name}: {why}.\n{guidance}", name=path.name, tag="raw"
        )
    try:
        with open(path, "rb") as f:
            magic = f.read(16)
    except OSError as e:
        return None, Fail(
            f"{collection.name}: {path} cannot be read ({e})",
            name=path.name,
            tag="raw",
        )
    if magic[:2] != GZIP_MAGIC:
        what = (
            "is still encrypted (the base64 ciphertext of openssl)"
            if magic.startswith(SALTED)
            else "is not a gzip archive"
        )
        return None, Fail(
            f"{collection.name}: {path} {what}: roast reads "
            f"the copy of {name} that you decrypted.\n"
            f"{guidance}",
            name=path.name,
            tag="raw",
        )
    return path, None


def stages_tables(ctx: RoastContext, collection: Collection) -> bool:
    """
    Whether the shards stage tables of the archive (`meta` wanted).

    Its top-level tables (`participants="archive"`), or the map of its
    subject labels (`label_species`).
    """
    return (
        collection.participants == "archive" or bool(collection.label_species)
    ) and ctx.wants("meta")


def wants_derivatives(ctx: RoastContext, collection: Collection) -> bool:
    """Whether the roast writes the derivatives of the archive."""
    return bool(collection.derivatives) and ctx.wants(DERIVATIVES)


def derivative_root(ctx: RoastContext, derivative: Derivative) -> Path:
    """Folder of a derivative dataset (`derivatives/<name>/`)."""
    return Path(ctx.layout.derivative(derivative.output).root)


def derivative_links(
    ctx: RoastContext, collection: Collection, derivative: Derivative
) -> dict[str, str]:
    """`DatasetLinks` of a derivative: the raw dataset, the others."""
    root = derivative_root(ctx, derivative)

    def rel(path):
        return Path(os.path.relpath(path, root)).as_posix()

    links = {"raw": rel(ctx.layout.raw)}
    for other in collection.derivatives:
        if other is not derivative:
            links[other.output] = rel(derivative_root(ctx, other))
    return links


def derivative_files(
    ctx: RoastContext, collection: Collection
) -> Iterator[Action]:
    """Description, README and `.bidsignore` of each derivative."""
    for derivative in collection.derivatives:
        root = derivative_root(ctx, derivative)
        yield WriteJSON(
            collection.derivative_description(
                derivative, derivative_links(ctx, collection, derivative)
            ),
            root / "dataset_description.json",
            tag=DERIVATIVES,
        )
        yield WriteText(
            collection.derivative_readme(derivative),
            root / "README",
            tag=DERIVATIVES,
        )
        if derivative.bidsignore:
            yield WriteText(
                "".join(f"{p}\n" for p in derivative.bidsignore),
                root / ".bidsignore",
                tag=DERIVATIVES,
            )


def shard_config(ctx: RoastContext, collection: Collection) -> dict:
    """What else than its archive decides what a shard writes."""
    templates = templates_of(ctx, collection)
    config = {
        "collection": collection.site,
        "wrapper": collection.wrapper,
        "renames": [list(r) for r in collection.renames],
        "drop_entities": list(collection.drop_entities),
        "entity_map": dict(collection.entity_map),
        "default_task": collection.default_task,
        "participants": collection.participants,
        "templates": template_config(
            lambda n: templates / n if (templates / n).is_file() else None,
            collection.sidecars,
        ),
        "rules": RULES,
    }
    # (only where set: the signatures of the other collections unchanged)
    if collection.label_species:
        config["label_species"] = collection.label_species
    if collection.derivatives:
        config["derivatives"] = [
            {
                "folder": d.folder,
                "name": d.output,
                "link": d.dataset_link,
                "renames": [list(r) for r in d.renames],
                "fields": [[p, dict(f)] for p, f in d.fields],
            }
            for d in collection.derivatives
        ]
        config["spaces"] = dict(collection.spaces)
    return config


# ----------------------------------------------------------------------
#   Tables (the finalize hook)
# ----------------------------------------------------------------------


def subjects_on_disk(raw: Path) -> list[str]:
    """Labels of the subject folders of the raw dataset."""
    if not raw.is_dir():
        return []
    return sorted(
        p.name[4:]
        for p in raw.glob("sub-*")
        if p.is_dir() and LABEL.fullmatch(p.name[4:])
    )


def staged_folder(ctx: RoastContext, archive: str) -> Path:
    """Folder of the staged top-level tables of an archive."""
    return Path(ctx.source) / STAGED / Path(archive).name


def archive_tables(
    ctx: RoastContext, collection: Collection
) -> tuple[list[dict] | None, dict, dict, list]:
    """
    The staged tables of the archives (`participants="archive"`).

    Returns
    -------
    rows : list[dict] | None
        Rows of their `participants.tsv` (None: none was staged)
    sidecar : dict
        Their `participants.json`, merged
    phenotypes : dict[str, Path]
        Their `phenotype/` files, by path below `phenotype/`
    inputs : list[Path]
        The staged files read
    """
    rows, sidecar, phenotypes, inputs = None, {}, {}, []
    for key in collection.archives:
        folder = staged_folder(ctx, key)
        table = folder / "participants.tsv"
        if table.is_file():
            inputs.append(table)
            text = table.read_text(encoding="utf-8", errors="replace")
            rows = (rows or []) + archive_participants(text, collection)
        meta = folder / "participants.json"
        if meta.is_file():
            inputs.append(meta)
            content = loads(
                meta.read_text(encoding="utf-8-sig", errors="replace")
            )
            if isinstance(content, dict):
                sidecar.update(content)
        for path in sorted((folder / "phenotype").rglob("*")):
            if path.is_file():
                phenotypes.setdefault(
                    path.relative_to(folder / "phenotype").as_posix(), path
                )
    return rows, sidecar, phenotypes, inputs


def some(names: list[str], shown: int = 3) -> str:
    """
    Names of archives in a note: the first ones of many (parts).

    ```python
    some(["p1", "p2", "p3", "p4"])          # "p1, p2, p3, p4"
    some(["p1", "p2", "p3", "p4", "p5"])    # "p1, p2, p3 and 2 others"
    ```
    """
    if len(names) <= shown + 1:
        return ", ".join(names)
    rest = len(names) - shown
    return f"{', '.join(names[:shown])} and {rest} others"


def unstaged_note(ctx: RoastContext, collection: Collection) -> str:
    """
    The note of a roast that found no staged `participants.tsv`.

    An archive that harvest skipped (`harvest --sub --keys raw`: an
    archive of the tables only holds no selected subject) is named, with
    how to get it; else its images were never roasted. Where the bundled
    indexes say which archives hold the tables
    (`PrimeDataset.table_archives`), only those are named, and `harvest
    --keys meta` fetches them; else every archive that is not on disk
    may hold them, and only a harvest of `raw` and `meta` gets them.
    """
    # (imported here: the dataset imports this module)
    from brainspresso.datasets.indi.prime.dataset import (  # noqa: PLC0415
        dataset,
    )

    known = dataset(collection.name).table_archives()
    missing = [
        Path(key).name
        for key in collection.archives
        if not (Path(ctx.source) / key).exists()
    ]
    if known:
        missing = [name for name in missing if name in known]
    skipped = [name for name in missing if skipped_by_harvest(ctx, name)]
    missing = [name for name in missing if name not in skipped]
    hold = "hold" if known else "may hold"
    if known and len(missing or skipped) == 1:
        hold = "holds"
    how = (
        "harvest with `--keys meta` (or no `--keys`) and the same --sub"
        if known
        else "harvest with `--keys raw meta` (or no `--keys`) "
        "and the same --sub"
    )
    if missing:
        return (
            f"{collection.name}: no participants.tsv staged from the "
            f"archives: {some(missing)} not found in sourcedata/, "
            f"and {hold} the tables of the collection; {how}, then "
            f"roast again"
        )
    if skipped:
        return (
            f"{collection.name}: no participants.tsv staged from the "
            f"archives: not harvested, {some(skipped)} {hold} the "
            f"tables of the collection (`harvest --sub` skips an "
            f"archive of no selected subject unless `meta` is "
            f"wanted); {how}, then roast again"
        )
    return (
        f"{collection.name}: no participants.tsv staged from the "
        f"archive (roast its images once)"
    )


def finalize_prime(ctx: RoastContext) -> Iterator[Action]:
    """
    Write the participants and sessions tables (after the images).

    Parameters
    ----------
    ctx : RoastContext

    Yields
    ------
    Action
        Notes, the pristine participants table and its dictionary, the
        sessions tables (and the archive's phenotype tables)
    """
    if not ctx.wants("meta"):
        return
    collection = collection_of(ctx)
    # (a derivatives collection: the tables of its derivative dataset, its
    # raw dataset has no subject)
    raw = (
        afni.afni_root(ctx, collection)
        if collection.kind == "derivative"
        else Path(ctx.layout.raw)
    )
    subjects = subjects_on_disk(raw)
    try:
        tables = page_tables(collection, ctx.source)
    except TableError as e:
        yield Fail(str(e), name="participants.tsv", tag="meta")
        return
    rows, sidecar, columns = (
        tables.participants,
        participants_json(collection),
        header(collection),
    )
    inputs = list(tables.inputs)
    notes = list(tables.notes)
    if collection.participants == "archive":
        try:
            found, extra, phenotypes, staged = archive_tables(ctx, collection)
        except (OSError, ValueError, TableError) as e:
            found, extra, phenotypes, staged = None, {}, {}, []
            notes.append(
                f"{collection.name}: the participants table of "
                f"the archive cannot be read ({e})"
            )
        if found is not None:
            rows, inputs, notes = found, staged, []
            columns = ["participant_id", "species"]
            sidecar = {**{"species": STANDARD["species"]}, **extra}
        else:
            notes.append(unstaged_note(ctx, collection))
        yield from archive_phenotypes(ctx, phenotypes)
    held = archive_subjects(ctx.layout, collection)
    if held is not None and collection.participants != "archive":
        rows, absent = held_rows(rows, held | set(subjects))
        if absent:
            notes.append(
                f"{collection.name}: phenotype rows for subjects "
                f"not in the archive, not written: "
                f"{', '.join(absent)}"
            )
        tables.sessions, _ = held_rows(tables.sessions, held | set(subjects))
    rows = apply_defaults(complete(rows, subjects, collection), collection)
    if collection.label_species:
        found, staged_maps = staged_labels(ctx, collection)
        inputs += staged_maps
        rows = label_species(rows, found)
        # (of the subjects of this roast: on disk)
        odd = sorted(
            {found.get(f"sub-{s}", "n/a") for s in subjects}
            - {"n/a", *collection.species_names}
        )
        if odd:
            notes.append(
                f"{collection.name}: species of subject labels "
                f"that the collection does not list, kept as "
                f"they are: {', '.join(odd)}"
            )
    unknown = sum(r.get("species", "n/a") == "n/a" for r in rows)
    if collection.mixed and unknown:
        notes.append(
            f"{collection.name}: species unknown for {unknown} subject"
            f"{'s' if unknown > 1 else ''} of a mixed-species collection "
            f"({', '.join(collection.species_names)}): `n/a` in "
            f"participants.tsv"
        )
    for note in notes:
        yield Note(note, name="participants.tsv")
    yield WriteJSON(sidecar, raw / "participants.json", tag="meta")
    yield table_action(
        ctx,
        raw / "participants.tsv",
        render(rows, columns),
        inputs,
        sidecar=sidecar,
    )
    if tables.sessions:
        yield from sessions_tables(
            ctx, collection, tables.sessions, tables.inputs, subjects
        )


def staged_labels(
    ctx: RoastContext, collection: Collection
) -> tuple[dict[str, str], list[Path]]:
    """
    The species of the subject labels of the archives (`label_species`).

    Returns
    -------
    species : dict[str, str]
        `sub-<label>` (BIDS label) -> species (`n/a`: its label holds
        none), from the staged maps of the archives (`LABELS`)
    inputs : list[Path]
        The staged maps read
    """
    found: dict[str, str] = {}
    inputs = []
    for key in collection.archives:
        path = staged_folder(ctx, key) / LABELS
        if not path.is_file():
            continue
        inputs.append(path)
        lines = path.read_text(encoding="utf-8").splitlines()
        for line in lines[1:]:
            cells = line.split("\t")
            if len(cells) == 3:
                found.setdefault(cells[1], cells[2])
    return found, inputs


def label_species(rows: list[dict], found: dict[str, str]) -> list[dict]:
    """
    The species of the subject labels of the archive.

    A subject of the map (`n/a`: its label holds none) takes its species
    from it: the labels of the archive are the evidence of each subject,
    over a table (the bundled one is made from the same labels, of a
    listing that may be older); the others keep theirs.
    """
    for row in rows:
        if row["participant_id"] in found:
            row["species"] = found[row["participant_id"]]
    return rows


def archive_subjects(layout, collection: Collection) -> set[str] | None:
    """
    The subjects of every archive of a collection (None: not known).

    Known once a shard of each of its archives has run (this roast or an
    earlier one: their task records hold the subjects they saw, selected
    or not); None while an archive (a part not harvested yet) was never
    read, as a subject of the page table may be in it.
    """
    states = read_task_states(layout.state)
    found: set[str] = set()
    for archive in collection.archives:
        record = states.get(f"roast/raw/{PurePosixPath(archive).name}")
        if record is None:
            return None
        found |= set((record.get("seen") or {}).get("sub") or ())
    return found


def held_rows(
    rows: list[dict], held: set[str]
) -> tuple[list[dict], list[str]]:
    """
    The rows of a page table whose subject the archive holds.

    Parameters
    ----------
    rows : list[dict]
        Rows with a `participant_id`
    held : set[str]
        Labels of the subjects of the archive (seen by its shards, or on
        disk)

    Returns
    -------
    rows : list[dict]
        The rows of those subjects
    absent : list[str]
        The other subjects (`sub-<label>`), in table order
    """
    kept = [r for r in rows if r["participant_id"][4:] in held]
    absent = [
        r["participant_id"]
        for r in rows
        if r["participant_id"][4:] not in held
    ]
    return kept, list(dict.fromkeys(absent))


def sessions_tables(
    ctx: RoastContext,
    collection: Collection,
    rows: list[dict],
    inputs: list,
    subjects: list[str],
) -> Iterator[Action]:
    """
    The sessions table (and dictionary) of each subject on disk.

    Only the rows of its session folders on disk (a subject of the page
    table not on disk gets no folder, a session not on disk no row).
    """
    raw = Path(ctx.layout.raw)
    columns = session_header(collection)
    sidecar = sessions_json(collection)
    by_subject: dict[str, list[dict]] = {}
    for row in rows:
        by_subject.setdefault(row["participant_id"], []).append(row)
    for sub, sub_rows in sorted(by_subject.items()):
        if sub[4:] not in subjects:
            continue
        on_disk = {p.name for p in (raw / sub).glob("ses-*") if p.is_dir()}
        sub_rows = [r for r in sub_rows if r["session_id"] in on_disk]
        if not sub_rows:
            continue
        dst = raw / sub / f"{sub}_sessions.tsv"
        yield table_action(
            ctx,
            dst,
            render(
                [
                    {k: v for k, v in r.items() if k != "participant_id"}
                    for r in sub_rows
                ],
                columns,
            ),
            inputs,
            sidecar=sidecar,
        )
        yield WriteJSON(sidecar, dst.with_suffix(".json"), tag="meta")


def participant_ids(rows: list[list[str]]) -> list[list[str]]:
    """
    Add `sub-` to the `participant_id` of the rows of a phenotype table.

    The repair of `participants.tsv` (`bids.repair.repair_table`): a
    row without it would be dropped from the visible table (which keeps
    the subjects on disk), while its pristine copy keeps it.
    """
    if not rows or "participant_id" not in rows[0]:
        return rows
    i = rows[0].index("participant_id")
    for row in rows[1:]:
        if i >= len(row):
            continue
        value = row[i].strip()
        if not value or value == "n/a":
            row[i] = "n/a"
        elif not value.startswith("sub-"):
            row[i] = "sub-" + value
        else:
            row[i] = value
    return rows


def archive_phenotypes(
    ctx: RoastContext, phenotypes: dict
) -> Iterator[Action]:
    """The `phenotype/` tables of the archive (pristine, repaired)."""
    raw = Path(ctx.layout.raw)
    for rel, path in phenotypes.items():
        dst = raw / "phenotype" / rel
        if rel.endswith(".tsv"):
            text = path.read_text(encoding="utf-8-sig", errors="replace")
            text = "\n".join(
                "\t".join(unquote(c) for c in line.split("\t"))
                for line in text.splitlines()
            )
            fixed = repair_table(text, dst.name)
            if fixed:
                yield table_action(
                    ctx,
                    dst,
                    participant_ids(
                        [r.split("\t") for r in fixed.splitlines()]
                    ),
                    [path],
                    sidecar=None,
                )
        elif rel.endswith(".json"):
            content = loads(
                path.read_text(encoding="utf-8-sig", errors="replace")
            )
            if isinstance(content, dict):
                yield WriteJSON(content, dst, src=path, tag="meta")


roast_prime.finalize = finalize_prime


# ----------------------------------------------------------------------
#   Archives
# ----------------------------------------------------------------------


def split_name(path: Path) -> tuple[Path, str]:
    """`(stem, extension)` of an output (`.nii.gz` is one extension)."""
    name = path.name
    for ext in (*IMAGES, ".json"):
        if name.endswith(ext):
            return path.with_name(name[: -len(ext)]), ext
    return path.with_name(path.stem), path.suffix


def suffix_of(stem: Path) -> str:
    """BIDS suffix of an output (`..._bold`)."""
    return stem.name.rsplit("_", 1)[-1]


def inherited(templates: dict[str, dict], rel: str) -> dict:
    """
    The fields that sidecar templates give to an output (inheritance).

    Parameters
    ----------
    templates : dict[str, dict]
        Top-level sidecar templates: name -> content
    rel : str
        The output, relative to the raw dataset

    Returns
    -------
    dict
        The templates that apply, the most specific last (more entities
        win)
    """
    from brainfilter import PureBidsPath  # noqa: PLC0415 (startup time of bx --help)

    target = PureBidsPath(rel)
    found = [
        (name.count("_"), content)
        for name, content in templates.items()
        if PureBidsPath(name).applies_to(target)
    ]
    out = {}
    for _, content in sorted(found, key=lambda x: x[0]):
        out.update(content)
    return out


class MemberSidecar(WriteJSON):
    """
    The sidecar of an image: an archive's (repaired), or generated.

    A bold sidecar without `RepetitionTime` (REQUIRED), whose templates
    give none, takes that of the NIfTI header
    (`roast.sidecars.repetition_time`) of the image written next to it,
    else of the member (`--sidecars only`: read when it was reached);
    none is an error of this sidecar.

    Parameters
    ----------
    meta : dict
        Its content (repaired)
    dst : path
        The sidecar
    image : Path
        The image it describes
    image_name : str
        Name of the image member
    inherited : dict
        What the sidecar templates give it
    tr : float | None
        TR of the header of the image member (no image written)
    **kwargs
        Options of `WriteJSON`
    """

    def __init__(
        self,
        meta: dict,
        dst,
        image: Path,
        image_name: str,
        inherited: dict | None = None,
        tr: float | None = None,
        **kwargs,
    ):
        super().__init__(meta, dst, **kwargs)
        self.image = Path(image)
        self.image_name = image_name
        self.inherited = dict(inherited or {})
        self.tr = tr

    def header_tr(self) -> float | None:
        """TR of the NIfTI header (None if it cannot be read)."""
        try:
            if self.image.is_file():
                with open(self.image, "rb") as f:
                    return header_tr(f, self.image.name)
        except Exception as e:  # (a missing TR is the error)
            lg.debug(f"{self.image_name}: {e}")
        return self.tr

    def action(self, file):
        """Write the sidecar (with the header's TR if nothing gives one)."""
        meta = self.json
        if suffix_of(split_name(self.image)[0]) in TASK_SUFFIXES:
            given = {**self.inherited, **meta}
            tr, source = repetition_time(given, self.header_tr)
            if tr is None:
                raise ValueError(
                    f"{self.declared[0].name}: no RepetitionTime "
                    f"(REQUIRED) in the sidecar of the archive or in the "
                    f"sidecar templates, and the NIfTI header of "
                    f"{self.image_name} gives none"
                )
            if source != "template":
                meta = {**meta, "RepetitionTime": tr}
        return write_json(meta, file, **self.json_opt)


def needs_sidecar(meta: dict, given: dict, stem: Path) -> bool:
    """Whether a bold image without sidecar needs one (REQUIRED fields)."""
    if suffix_of(stem) not in TASK_SUFFIXES:
        return False
    return bool(meta) or "RepetitionTime" not in given


def read_sidecar(
    member, dst: Path, tag: str, inherit: dict
) -> tuple[dict | None, Action | None]:
    """
    Read and repair the sidecar of an archive.

    Parameters
    ----------
    member : Member
        The sidecar
    dst : Path
        Its output
    tag : str
        Progress group
    inherit : dict
        What the sidecar templates give it (`TaskName` is not added
        where they give one)

    Returns
    -------
    meta : dict | None
        Its repaired content (`rename_keys`, `repair_sidecar`,
        `task_name`)
    action : Action | None
        A `Fail` of the sidecar if it is not a JSON object; a `Note` if
        it is empty (written as `{}`), or if keys whose value is not
        finite (`NaN`, `Infinity`: invalid JSON) are dropped
    """
    data = member.read()
    note = None
    if not data.strip():
        meta = {}
        note = Note(
            f"{member.name}: empty sidecar, read as {{}}", name=dst.name
        )
    else:
        try:
            text = data.decode("utf-8-sig")
        except UnicodeDecodeError:
            text = data.decode("latin-1")
        try:
            meta = loads(text)
        except ValueError as e:
            return None, Fail(
                f"{member.name}: invalid JSON ({e})", name=dst.name, tag=tag
            )
        if not isinstance(meta, dict):
            return None, Fail(
                f"{member.name}: not a JSON object", name=dst.name, tag=tag
            )
    meta = repair_sidecar(rename_keys(meta), dst.name)
    # (after the repairs, which turn numbers stored as text to numbers)
    dropped = [k for k, v in meta.items() if not finite(v)]
    if dropped:
        meta = {k: v for k, v in meta.items() if k not in dropped}
        note = Note(
            f"{member.name}: {', '.join(dropped)} not a finite "
            f"number (NaN or Infinity, not JSON), dropped",
            name=dst.name,
        )
    if "TaskName" not in inherit:
        meta = task_name(meta, dst.name)
    return meta, note


def finite(value) -> bool:
    """
    Whether a JSON value holds no `NaN` or `Infinity` (at any depth).

    Numbers, and text that only holds one (`"NaN"`, `"inf"`: what
    `bids.repair.to_number` leaves as text).
    """
    if isinstance(value, float):
        return math.isfinite(value)
    if isinstance(value, str):
        try:
            return math.isfinite(float(value.strip()))
        except ValueError:
            return True
    if isinstance(value, dict):
        return all(finite(v) for v in value.values())
    if isinstance(value, list):
        return all(finite(v) for v in value)
    return True


def member_tr(member) -> float | None:
    """TR of the NIfTI header of an image member (None: none)."""
    try:
        with member.open() as f:
            return header_tr(f, member.name)
    except Exception as e:  # (a missing TR is the sidecar's error)
        lg.debug(f"{member.name}: {e}")
        return None


def bids_labels(rel: str) -> bool:
    """
    Whether the labels of a path are BIDS labels.

    Those of its `sub-`/`ses-` folders, and every `key-value` entity of
    its file name, which starts with `sub-<label>` (`anat/ .nii.gz` has
    none); only a last part without `-` (the suffix) is not one. The
    extension is that of BIDS: from the left-most period that precedes
    only letters-first parts (`a.5mm_T1w.nii.gz`: `.nii.gz`).
    """
    parts = rel.split("/")
    if not parts[0].startswith("sub-") or not LABEL.fullmatch(parts[0][4:]):
        return False
    if (
        len(parts) >= 3
        and parts[1].startswith("ses-")
        and not LABEL.fullmatch(parts[1][4:])
    ):
        return False
    name = parts[-1]
    if not name.startswith("sub-"):
        return False
    stem = EXTENSION.sub("", name)
    entities = stem.split("_")
    if len(entities) > 1 and "-" not in entities[-1]:
        entities = entities[:-1]  # (the suffix)
    for entity in entities:
        key, dash, value = entity.partition("-")
        if not dash or not LABEL.fullmatch(key) or not LABEL.fullmatch(value):
            return False
    return True


def read_templates(ctx: RoastContext, collection: Collection) -> dict:
    """The sidecar templates of a collection: name -> content."""
    templates = templates_of(ctx, collection)
    out = {}
    for name in collection.sidecars:
        content = json.loads((templates / name).read_text(encoding="utf-8"))
        if isinstance(content, dict):
            out[name] = content
    return out


def roast_archive(ctx: RoastContext, path: Path) -> Iterator[Action]:
    """
    Extract the members of an archive of a collection (a shard).

    Parameters
    ----------
    ctx : RoastContext
        Context of the roast
    path : Path
        The archive

    Yields
    ------
    Action
        Images and their companions, then their sidecars (see the
        module); staged tables; notes; a `Fail` if the archive cannot be
        read, or for two members of one output
    """
    collection = collection_of(ctx)
    raw = Path(ctx.layout.raw)
    try:
        templates = read_templates(ctx, collection)
    except (OSError, ValueError) as e:
        yield Fail(
            f"sidecar templates of {collection.name}: cannot be read ({e})",
            name=path.name,
            tag="raw",
        )
        return
    staging = collection.participants == "archive" and ctx.wants("meta")
    staged = staged_folder(ctx, path.name)
    labels = None
    if collection.label_species:
        try:
            labels = Labels(collection, archive_labels(collection, path))
        except archives.ArchiveError as e:
            yield e.fail(tag="raw")
            return
    derivatives = Derivatives(
        ctx, collection, path, labels.map if labels else None
    )
    # stem -> (image, member name, TR of the member if no image is written)
    images: dict[Path, tuple[Path, str, float | None]] = {}
    pending: dict[Path, dict] = {}  # stem -> sidecar
    described: set[Path] = set()
    sources: dict[str, str] = {}  # output -> member
    skipped, unsafe = [], []
    reader = None
    # (`wrapper=ANY`: the first wrapper folder that a member shows)
    wrapper = None
    try:
        with archives.reading(path, opener=TarArchive) as tar:
            reader = tar
            for member in tar:
                if is_unsafe(member.name):
                    unsafe.append(member.name)
                    continue
                found = collection.remap_derivative(member.parts)
                if found is not None:
                    yield from derivatives.member(tar, member, *found, sources)
                    continue
                if collection.wrapper == ANY and wrapper is None:
                    wrapper = collection.detect_wrapper(member.parts)
                rel = collection.remap(
                    member.parts,
                    labels=labels.map if labels else None,
                    wrapper=wrapper,
                )
                if rel is None:
                    continue  # junk, outside the wrapper
                if "/" not in rel or rel.startswith("phenotype/"):
                    # top-level files: the archive's tables (staged)
                    if staging and (
                        rel in ARCHIVE_TABLES
                        or (
                            rel.startswith("phenotype/")
                            and rel.endswith((".tsv", ".json"))
                        )
                    ):
                        yield WriteBytes(
                            member.read(),
                            staged / rel,
                            src=path,
                            staging=True,
                            tag="meta",
                        )
                    continue
                if not bids_labels(rel):
                    skipped.append(member.path)
                    continue
                first = rel.split("/", 1)[0]
                if not ctx.keeps_subject(first[4:]):
                    continue
                if rel in sources:
                    yield Fail(
                        f"{sources[rel]} and {member.path} are both "
                        f"{rel}: the second is not written",
                        name=PurePosixPath(rel).name,
                        tag="raw",
                    )
                    continue
                sources[rel] = member.path
                dst = raw / rel
                if not ctx.keeps(dst):
                    continue
                tag = ctx.selection.key_of(rel) or "raw"
                stem, ext = split_name(dst)
                given = inherited(templates, rel)
                if ext == ".json":
                    if not ctx.accepts("sidecar"):
                        continue
                    meta, extra = read_sidecar(member, dst, tag, given)
                    if extra is not None:
                        yield extra
                    if meta is None:
                        continue
                    if labels and "IntendedFor" in meta:
                        meta["IntendedFor"] = collection.rewrite_uri(
                            meta["IntendedFor"], labels=labels.map
                        )
                    if stem in images:
                        described.add(stem)
                        image, name, tr = images[stem]
                        yield MemberSidecar(
                            meta,
                            dst,
                            image,
                            name,
                            given,
                            tr,
                            src=path,
                            tag=tag,
                        )
                    else:
                        pending[stem] = meta
                    continue
                yield ExtractMember(tar.archive, member.info, dst, tag=tag)
                if ext not in IMAGES:
                    continue
                tr = None
                if suffix_of(stem) in TASK_SUFFIXES and not ctx.accepts(
                    "data"
                ):
                    tr = member_tr(member)
                images[stem] = (dst, member.name, tr)
                if stem in pending:
                    described.add(stem)
                    yield MemberSidecar(
                        pending.pop(stem),
                        f"{stem}.json",
                        dst,
                        member.name,
                        given,
                        tr,
                        src=path,
                        tag=tag,
                    )
    except archives.ArchiveError as e:
        yield e.fail(tag="raw")
        if getattr(getattr(ctx.selection, "base", None), "sub", None):
            # (`check_subjects` skips it: in the summary of the roast)
            yield Note(
                f"{path.name} cannot be read: --sub is not checked "
                f"against its subjects",
                name=path.name,
            )
        return
    if ctx.accepts("sidecar"):
        for stem, (image, name, tr) in images.items():
            if stem in described:
                continue
            rel = image.relative_to(raw).as_posix()
            given = inherited(templates, rel)
            meta = (
                {}
                if "TaskName" in given
                else task_name({}, f"{stem.name}.json")
            )
            if needs_sidecar(meta, given, stem):
                yield MemberSidecar(
                    meta,
                    f"{stem}.json",
                    image,
                    name,
                    given,
                    tr,
                    src=path,
                    tag=ctx.selection.key_of(rel) or "raw",
                )
    yield from derivatives.finish()
    if labels and stages_tables(ctx, collection):
        yield WriteBytes(
            labels.table().encode("utf-8"),
            staged / LABELS,
            src=path,
            staging=True,
            tag="meta",
        )
    if labels and labels.kept:
        yield Note(
            f"{collection.name}: {len(labels.kept)} subject(s) of "
            f"{path.name} whose BIDS label another subject of the "
            f"archive has keep the archive's label, e.g. "
            f"sub-{labels.kept[0]}",
            name=path.name,
        )
    yield from archive_notes(
        collection, path, pending, skipped, unsafe, reader
    )


def archive_labels(
    collection: Collection, path: Path
) -> dict[str, tuple[str, str | None]]:
    """
    The labels of the subjects of an archive (`Collection.labels`).

    From the whole listing of the archive, so that labels are unique
    whatever the order of its members: that of its bundled index if one
    matches the file (name and size), else a listing pass (one more read
    of the archive, before the shard extracts its members).

    Raises
    ------
    ArchiveError
        If the archive cannot be listed
    """
    # (imported here: the dataset imports this module)
    from brainspresso.datasets.indi.prime.dataset import (  # noqa: PLC0415
        dataset,
    )

    index = dataset(collection.name).archive_indexes().for_file(path)
    if index is not None:
        names = [m.parts for m in index.members if m.parts]
    else:
        names = archives.names(path, opener=TarArchive)
    return collection.labels(names)


class Labels:
    """
    The subject labels of an archive (`Collection.label_species`).

    `map` (`Collection.labels`, from the whole listing): each subject
    takes its BIDS label unless another subject of the archive has it,
    and then keeps the archive's label (listed in `kept`).
    """

    def __init__(
        self, collection: Collection, labels: dict[str, tuple[str, str | None]]
    ):
        self.collection = collection
        self.map = labels
        self.kept = sorted(
            label
            for label, (bids, _) in labels.items()
            if bids == label and collection.split_label(label)[0] != label
        )

    def remap(self, parts: tuple[str, ...]) -> str | None:
        """The BIDS path of a member (`Collection.remap`)."""
        return self.collection.remap(parts, labels=self.map)

    def table(self) -> str:
        """The staged map: archive's label, `participant_id`, species."""
        lines = ["label\tparticipant_id\tspecies"]
        lines += [
            f"{label}\tsub-{bids}\t{species or 'n/a'}"
            for label, (bids, species) in self.map.items()
        ]
        return "\n".join(lines) + "\n"


class Derivatives:
    """
    The members of an archive's derivatives (`Collection.derivatives`).

    `member` yields the actions of a member below `derivatives/<folder>/`
    (none if the key `derivatives` is not wanted); `finish` the sidecars
    of the images of a non-standard space that had none.
    """

    def __init__(
        self,
        ctx: RoastContext,
        collection: Collection,
        path: Path,
        labels: dict | None = None,
    ):
        self.ctx = ctx
        self.collection = collection
        self.path = path
        self.labels = labels
        self.wanted = wants_derivatives(ctx, collection)
        self.images: dict[Path, tuple[Derivative, str]] = {}
        self.described: set[Path] = set()

    def extra(self, derivative: Derivative, rel: str, meta: dict) -> dict:
        """Fields that a sidecar lacks (`fields`, `SpatialReference`)."""
        out = {
            k: v
            for k, v in derivative.extra_fields(rel).items()
            if k not in meta
        }
        reference = self.collection.spatial_reference(rel)
        if reference and "SpatialReference" not in meta:
            out["SpatialReference"] = reference
        return out

    def member(
        self, tar, member, derivative: Derivative, rel: str, sources: dict
    ) -> Iterator[Action]:
        """The actions of a member of a derivative."""
        if not self.wanted or not rel or rel in DERIVATIVE_TOP:
            return
        ctx = self.ctx
        rel = self.collection.relabel(rel, self.labels)
        first = rel.split("/", 1)[0]
        root = derivative_root(ctx, derivative)
        dst = root / rel
        if first.startswith("sub-") and "/" in rel:
            if not ctx.keeps_subject(first[4:]) or not ctx.keeps(dst):
                return
        # (files of no subject, a template's `tpl-<label>/`: kept, which
        # `Selection` would skip as a folder it does not know)
        out = dst.relative_to(ctx.layout.root).as_posix()
        if out in sources:
            yield Fail(
                f"{sources[out]} and {member.path} are both {out}: "
                f"the second is not written",
                name=dst.name,
                tag=DERIVATIVES,
            )
            return
        sources[out] = member.path
        stem, ext = split_name(dst)
        if ext == ".json":
            if not ctx.accepts("sidecar"):
                return
            meta, note = self.read(member, dst)
            if note is not None:
                yield note
            if meta is None:
                return
            self.described.add(stem)
            meta = {
                k: self.collection.rewrite_uri(v, derivative, self.labels)
                if k
                in ("Sources", "RawSources", "SpatialReference", "IntendedFor")
                else v
                for k, v in meta.items()
            }
            meta.update(self.extra(derivative, rel, meta))
            yield WriteJSON(meta, dst, src=self.path, tag=DERIVATIVES)
            return
        yield ExtractMember(tar.archive, member.info, dst, tag=DERIVATIVES)
        if ext in IMAGES:
            self.images[stem] = (derivative, rel)

    def read(self, member, dst: Path) -> tuple[dict | None, Action | None]:
        """A sidecar of a derivative (None and a `Fail`: not an object)."""
        data = member.read()
        if not data.strip():
            return {}, None
        try:
            text = data.decode("utf-8-sig")
        except UnicodeDecodeError:
            text = data.decode("latin-1")
        try:
            meta = loads(text)
        except ValueError as e:
            return None, Fail(
                f"{member.name}: invalid JSON ({e})",
                name=dst.name,
                tag=DERIVATIVES,
            )
        if not isinstance(meta, dict):
            return None, Fail(
                f"{member.name}: not a JSON object",
                name=dst.name,
                tag=DERIVATIVES,
            )
        return meta, None

    def finish(self) -> Iterator[Action]:
        """The sidecars of the images that need one and had none."""
        if not self.ctx.accepts("sidecar"):
            return
        for stem, (derivative, rel) in self.images.items():
            if stem in self.described:
                continue
            extra = self.extra(derivative, rel, {})
            if extra:
                yield WriteJSON(
                    extra, f"{stem}.json", src=self.path, tag=DERIVATIVES
                )


def archive_notes(
    collection: Collection,
    path: Path,
    pending: dict,
    skipped: list,
    unsafe: list,
    reader,
) -> Iterator[Note]:
    """The notes of an archive (members not written)."""
    name = path.name
    if pending:
        yield Note(
            f"{collection.name}: {len(pending)} sidecar(s) of {name} "
            f"without an image, not written, e.g. "
            f"{sorted(pending)[0].name}.json",
            name=name,
        )
    if skipped:
        yield Note(
            f"{collection.name}: {len(skipped)} member(s) of {name} "
            f"outside the subject folders (or without BIDS labels), "
            f"skipped, e.g. {skipped[0]}",
            name=name,
        )
    outside = (getattr(reader, "outside", None) or []) + unsafe
    if outside:
        yield Note(
            f"{collection.name}: {len(outside)} member(s) of {name} "
            f"with an unsafe name, skipped, e.g. {outside[0]}",
            name=name,
        )
    links = getattr(reader, "links", None) or []
    if links:
        yield Note(
            f"{collection.name}: {len(links)} link(s) of {name} "
            f"(symbolic or hard), skipped, e.g. {links[0]}",
            name=name,
        )


# ----------------------------------------------------------------------
#   Subjects
# ----------------------------------------------------------------------


def roasted_subjects(layout) -> set[str] | None:
    """
    Subjects seen by the archive shards, or on disk.

    None: no archive shard ever ran (no task record of one) and no
    subject is on disk, e.g. a first `--keys meta` roast, or an archive
    could not be read (`unreadable_archives`): nothing tells which
    subjects the archives hold.
    """
    if unreadable_archives(layout):
        return None
    raw = Path(layout.raw)
    found = {p.name[4:] for p in raw.glob("sub-*")} if raw.is_dir() else set()
    shards = False
    for task, record in read_task_states(layout.state).items():
        if task.startswith("roast/raw/"):
            shards = True
            found |= set((record.get("seen") or {}).get("sub") or ())
    return found if found or shards else None


def unreadable_archives(layout) -> list[str]:
    """
    Archives whose last shard found them unreadable (corrupt, truncated).

    Task records `roast/raw/<name>` whose `marks` hold
    `archives.UNREADABLE` (the `Fail` of `ArchiveError`): such a shard
    records no subjects (`seen`), what its archive holds is unknown.
    Other failures of a shard (a member that cannot be written, two
    members of one output) do not count: the archive was read.
    """
    return sorted(
        task.removeprefix("roast/raw/")
        for task, record in read_task_states(layout.state).items()
        if task.startswith("roast/raw/")
        and archives.UNREADABLE in (record.get("marks") or ())
    )


def check_labels(collection: Collection, labels) -> None:
    """
    Refuse numbers as subject labels of a collection whose labels are not
    numbers (`Collection.width` None).

    Raises
    ------
    UsageError
        Naming a label of the collection (its bundled table) as example
    """
    if collection.width is not None:
        return
    numbers = sorted(label for label in labels if label.isdigit())
    if not numbers:
        return
    example = ""
    fallback = collection.fallback
    try:
        if fallback is not None and fallback.is_file():
            lines = fallback.read_text(encoding="utf-8").splitlines()
            example = lines[1].split("\t", 1)[0] if len(lines) > 1 else ""
    except OSError:
        pass
    raise UsageError(
        f"--sub {' '.join(numbers)}: the subject labels of "
        f"{collection.name} are not numbers"
        + (f" (they are like {example})" if example else "")
        + ": give them as the archive writes them"
    )


def check_subjects(layout, sub, collection: Collection) -> None:
    """
    Check `--sub` after a roast (`bids.harvest.check_selected_subjects`).

    Only once an archive shard has run (this roast or an earlier one: a
    task record), or subjects are on disk (`roasted_subjects`): a first
    roast of the metadata only reads no archive. Not if an archive of the
    collection could not be read (`unreadable_archives`: its error is in
    the report of the roast, and a `Note` of its shard says that `--sub`
    is not checked; it may hold the subjects).

    Parameters
    ----------
    layout : Layout
        The roasted dataset
    sub : iterable of str
        The selected labels (without `sub-`)
    collection : Collection

    Raises
    ------
    UsageError
        If no archive holds any selected subject (nothing on disk, no
        shard saw it); some of them: a warning
    """
    sub = list(sub)
    if not sub:
        return
    names = {PurePosixPath(key).name for key in collection.archives}
    unreadable = [a for a in unreadable_archives(layout) if a in names]
    if unreadable:
        lg.warning(
            f"{collection.name}: --sub is not checked: "
            f"{', '.join(unreadable)} cannot be read"
        )
        return
    found = roasted_subjects(layout)
    if found is None:
        return
    check_selected_subjects(
        Selection(sub=sub),
        (),
        found=found,
        place=f"the archives of {collection.name}",
    )


# ----------------------------------------------------------------------
#   Python API
# ----------------------------------------------------------------------


def roast_spec(collection: Collection) -> KeySpec:
    """
    The keys of the roast of a collection (`bx` and the Python API).

    `meta` and its BIDS keys, the default; `derivatives` too if its
    archives hold derivatives, off by default.
    """
    keys = ("meta", *collection.keys)
    if collection.derivatives:
        return KeySpec(
            collection.key_aliases(),
            (*keys, DERIVATIVES),
            keys,
            off=(DERIVATIVES,),
        )
    return KeySpec(collection.key_aliases(), keys, keys)


def python_roast(site: str):
    """
    The `roast()` of a collection (its Python API).

    ```python
    roast = python_roast("ecnu")
    roast("/data/PRIME-DE/ecnu", keys=["T1w", "meta"], sub=[32209])
    ```

    Parameters
    ----------
    site : str
        The collection (`collections.COLLECTIONS`)

    Returns
    -------
    callable
        `roast(root, keys=..., sub=..., ...) -> RoastReport`
        (`roast.run.python_api`); a `sub` that no archive holds is a
        `UsageError` after the roast (`check_subjects`), as on the
        command line
    """
    collection = COLLECTIONS[site]

    def options(keys):
        return {"collection": site}

    api = python_api(
        roast_prime,
        collection.key_aliases(),
        spec=roast_spec(collection),
        folder=collection.folder,
        templates=collection.templates,
        width=collection.width,
        example=1,
        options=options,
        module=__name__,
    )

    @functools.wraps(api)
    def roast(root, **kwargs):
        labels = subject_labels(
            as_list(kwargs.get("sub", ())), collection.width
        )
        check_labels(collection, labels)
        report = api(root, **kwargs)
        check_subjects(
            resolve_layout(root, kwargs.get("layout")), labels, collection
        )
        return report

    return roast
