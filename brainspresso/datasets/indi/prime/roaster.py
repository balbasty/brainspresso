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
labels, unsafe names, links) are skipped, with one note per archive.

Sidecars are the archive's own, repaired (`bids.repair.rename_keys`,
`repair_sidecar`, `task_name`: `TaskName` from the task entity) and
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
printed after the display by `bx` (`PrimeDataset.roast`).
"""
from __future__ import annotations

import json
from logging import getLogger
from pathlib import Path, PurePosixPath
from typing import Iterator

from brainspresso.actions import Action, CopyJSON, Fail, WriteJSON
from brainspresso.actions.archive import ExtractMember
from brainspresso.actions.writers import WriteBytes, WriteText
from brainspresso.bids.repair import (
    TASK_SUFFIXES,
    loads,
    rename_keys,
    repair_sidecar,
    repair_table,
    task_name,
    unquote,
)
from brainspresso.bids.select import applies
from brainspresso.convert.nifti import header_tr
from brainspresso.datasets.indi.prime.collection import LABEL, Collection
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
from brainspresso.roast import RoastContext, archives
from brainspresso.roast.helpers import archive_shards, skipped_by_harvest
from brainspresso.roast.run import python_api
from brainspresso.roast.sidecars import repetition_time, template_config
from brainspresso.roast.tables import TableError, table_action
from brainspresso.utils.archive import TarArchive, is_unsafe
from brainspresso.utils.io import write_json

lg = getLogger(__name__)

__all__ = ["RULES", "MemberSidecar", "Note", "python_roast", "roast_prime"]

#: Version of the member rules of the roaster (renames, repairs): in the
#: signature of the archive shards, so that a change re-reads them
RULES = 2
#: Extensions of images
IMAGES = (".nii.gz", ".nii")
#: Top-level tables of an archive that win with `participants="archive"`
ARCHIVE_TABLES = ("participants.tsv", "participants.json")
#: Folder of the staged tables of the archives (in `sourcedata/`)
STAGED = "archive-tables"
#: Progress group of the notes
NOTES = "notes"


class Note(Fail):
    """
    Something the user should know, that is not an error.

    A row of the display (tag `notes`, counted as done), logged as a
    warning: the summary `bx` prints after the display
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
        super().__init__(message, name=name, tag=tag)

    def __iter__(self) -> Iterator[dict]:
        """Report the note."""
        lg.warning(self.message)
        self.outputs = []
        yield {"status": "done", "message": self.message}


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
    if ctx.wants("meta"):
        yield WriteText(collection.readme(), raw / "README", tag="meta")
        yield WriteJSON(collection.description(),
                        raw / "dataset_description.json", tag="meta")
    templates = templates_of(ctx, collection)
    for name in collection.sidecars:
        dst = raw / name
        if ctx.keeps(dst):
            yield CopyJSON(templates / name, dst,
                           tag=ctx.selection.key_of(name) or "meta")
    staging = collection.participants == "archive" and ctx.wants("meta")
    if not (staging or any(ctx.wants(k) for k in collection.keys)):
        return
    found = []
    for key in collection.archives:
        path = ctx.source / key
        if path.exists():
            found.append(path)
        elif skipped_by_harvest(ctx, path.name):
            lg.info(f"{path.name}: not harvested (its index holds no "
                    f"selected subject)")
        else:
            yield Fail(f"{key} not found in {ctx.source} (harvest it "
                       f"first)", name=path.name, tag="raw")
    yield from archive_shards(
        ctx, found, roast_archive, tag="raw",
        keys=(*collection.keys, *(("meta",) if staging else ())),
        config=lambda path: shard_config(ctx, collection))


def shard_config(ctx: RoastContext, collection: Collection) -> dict:
    """What else than its archive decides what a shard writes."""
    templates = templates_of(ctx, collection)
    return {
        "collection": collection.site, "wrapper": collection.wrapper,
        "renames": [list(r) for r in collection.renames],
        "drop_entities": list(collection.drop_entities),
        "entity_map": dict(collection.entity_map),
        "default_task": collection.default_task,
        "participants": collection.participants,
        "templates": template_config(
            lambda n: templates / n if (templates / n).is_file() else None,
            collection.sidecars),
        "rules": RULES,
    }


# ----------------------------------------------------------------------
#   Tables (the finalize hook)
# ----------------------------------------------------------------------

def subjects_on_disk(raw: Path) -> list[str]:
    """Labels of the subject folders of the raw dataset."""
    if not raw.is_dir():
        return []
    return sorted(p.name[4:] for p in raw.glob("sub-*")
                  if p.is_dir() and LABEL.fullmatch(p.name[4:]))


def staged_folder(ctx: RoastContext, archive: str) -> Path:
    """Folder of the staged top-level tables of an archive."""
    return Path(ctx.source) / STAGED / Path(archive).name


def archive_tables(ctx: RoastContext, collection: Collection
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
            content = loads(meta.read_text(encoding="utf-8-sig",
                                           errors="replace"))
            if isinstance(content, dict):
                sidecar.update(content)
        for path in sorted((folder / "phenotype").rglob("*")):
            if path.is_file():
                phenotypes.setdefault(
                    path.relative_to(folder / "phenotype").as_posix(), path)
    return rows, sidecar, phenotypes, inputs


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
    raw = Path(ctx.layout.raw)
    subjects = subjects_on_disk(raw)
    try:
        tables = page_tables(collection, ctx.source)
    except TableError as e:
        yield Fail(str(e), name="participants.tsv", tag="meta")
        return
    rows, sidecar, columns = tables.participants, \
        participants_json(collection), header(collection)
    inputs = list(tables.inputs)
    notes = list(tables.notes)
    if collection.participants == "archive":
        try:
            found, extra, phenotypes, staged = archive_tables(
                ctx, collection)
        except (OSError, ValueError, TableError) as e:
            found, extra, phenotypes, staged = None, {}, {}, []
            notes.append(f"{collection.name}: the participants table of "
                         f"the archive cannot be read ({e})")
        if found is not None:
            rows, inputs, notes = found, staged, []
            columns = ["participant_id", "species"]
            sidecar = {**{"species": STANDARD["species"]}, **extra}
        else:
            notes.append(f"{collection.name}: no participants.tsv staged "
                         f"from the archive (roast its images once)")
        yield from archive_phenotypes(ctx, phenotypes)
    for note in notes:
        yield Note(note, name="participants.tsv")
    rows = apply_defaults(complete(rows, subjects, collection), collection)
    yield WriteJSON(sidecar, raw / "participants.json", tag="meta")
    yield table_action(ctx, raw / "participants.tsv",
                       render(rows, columns), inputs, sidecar=sidecar)
    if tables.sessions:
        yield from sessions_tables(ctx, collection, tables.sessions,
                                   tables.inputs, subjects)


def sessions_tables(ctx: RoastContext, collection: Collection,
                    rows: list[dict], inputs: list,
                    subjects: list[str]) -> Iterator[Action]:
    """The sessions table (and dictionary) of each subject."""
    raw = Path(ctx.layout.raw)
    columns = session_header(collection)
    sidecar = sessions_json(collection)
    by_subject: dict[str, list[dict]] = {}
    for row in rows:
        by_subject.setdefault(row["participant_id"], []).append(row)
    for sub, sub_rows in sorted(by_subject.items()):
        dst = raw / sub / f"{sub}_sessions.tsv"
        yield table_action(
            ctx, dst, render([{k: v for k, v in r.items()
                               if k != "participant_id"}
                              for r in sub_rows], columns),
            inputs, sidecar=sidecar)
        if sub[4:] in subjects:
            yield WriteJSON(sidecar, dst.with_suffix(".json"), tag="meta")


def archive_phenotypes(ctx: RoastContext,
                       phenotypes: dict) -> Iterator[Action]:
    """The `phenotype/` tables of the archive (pristine, repaired)."""
    raw = Path(ctx.layout.raw)
    for rel, path in phenotypes.items():
        dst = raw / "phenotype" / rel
        if rel.endswith(".tsv"):
            text = path.read_text(encoding="utf-8-sig", errors="replace")
            text = "\n".join("\t".join(unquote(c) for c in line.split("\t"))
                             for line in text.splitlines())
            fixed = repair_table(text, dst.name)
            if fixed:
                yield table_action(
                    ctx, dst, [r.split("\t") for r in fixed.splitlines()],
                    [path], sidecar=None)
        elif rel.endswith(".json"):
            content = loads(path.read_text(encoding="utf-8-sig",
                                           errors="replace"))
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
            return path.with_name(name[:-len(ext)]), ext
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
    found = [(name.count("_"), content) for name, content in
             templates.items() if applies(name, rel)]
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

    def __init__(self, meta: dict, dst, image: Path, image_name: str,
                 inherited: dict | None = None, tr: float | None = None,
                 **kwargs):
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
        except Exception as e:      # (a missing TR is the error)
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
                    f"{self.image_name} gives none")
            if source != "template":
                meta = {**meta, "RepetitionTime": tr}
        return write_json(meta, file, **self.json_opt)


def needs_sidecar(meta: dict, given: dict, stem: Path) -> bool:
    """Whether a bold image without sidecar needs one (REQUIRED fields)."""
    if suffix_of(stem) not in TASK_SUFFIXES:
        return False
    return bool(meta) or "RepetitionTime" not in given


def read_sidecar(member, dst: Path, tag: str, inherit: dict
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
        it is empty (written as `{}`)
    """
    data = member.read()
    note = None
    if not data.strip():
        meta = {}
        note = Note(f"{member.name}: empty sidecar, read as {{}}",
                    name=dst.name)
    else:
        try:
            text = data.decode("utf-8-sig")
        except UnicodeDecodeError:
            text = data.decode("latin-1")
        try:
            meta = loads(text)
        except ValueError as e:
            return None, Fail(f"{member.name}: invalid JSON ({e})",
                              name=dst.name, tag=tag)
        if not isinstance(meta, dict):
            return None, Fail(f"{member.name}: not a JSON object",
                              name=dst.name, tag=tag)
    meta = repair_sidecar(rename_keys(meta), dst.name)
    if "TaskName" not in inherit:
        meta = task_name(meta, dst.name)
    return meta, note


def member_tr(member) -> float | None:
    """TR of the NIfTI header of an image member (None: none)."""
    try:
        with member.open() as f:
            return header_tr(f, member.name)
    except Exception as e:          # (a missing TR is the sidecar's error)
        lg.debug(f"{member.name}: {e}")
        return None


def bids_labels(rel: str) -> bool:
    """Whether the `sub-`/`ses-` folders of a path have BIDS labels."""
    parts = rel.split("/")
    if not parts[0].startswith("sub-") or not LABEL.fullmatch(parts[0][4:]):
        return False
    return len(parts) < 3 or not parts[1].startswith("ses-") or \
        bool(LABEL.fullmatch(parts[1][4:]))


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
        yield Fail(f"sidecar templates of {collection.name}: cannot be "
                   f"read ({e})", name=path.name, tag="raw")
        return
    staging = collection.participants == "archive" and ctx.wants("meta")
    staged = staged_folder(ctx, path.name)
    # stem -> (image, member name, TR of the member if no image is written)
    images: dict[Path, tuple[Path, str, float | None]] = {}
    pending: dict[Path, dict] = {}              # stem -> sidecar
    described: set[Path] = set()
    sources: dict[str, str] = {}                # output -> member
    skipped, unsafe = [], []
    reader = None
    try:
        with archives.reading(path, opener=TarArchive) as tar:
            reader = tar
            for member in tar:
                if is_unsafe(member.name):
                    unsafe.append(member.name)
                    continue
                rel = collection.remap(member.parts)
                if rel is None:
                    continue            # junk, outside the wrapper
                if "/" not in rel or rel.startswith("phenotype/"):
                    # top-level files: the archive's tables (staged)
                    if staging and (rel in ARCHIVE_TABLES or (
                            rel.startswith("phenotype/") and
                            rel.endswith((".tsv", ".json")))):
                        yield WriteBytes(member.read(), staged / rel,
                                         src=path, staging=True, tag="meta")
                    continue
                if not bids_labels(rel):
                    skipped.append(member.path)
                    continue
                first = rel.split("/", 1)[0]
                if not ctx.keeps_subject(first[4:]):
                    continue
                if rel in sources:
                    yield Fail(f"{sources[rel]} and {member.path} are both "
                               f"{rel}: the second is not written",
                               name=PurePosixPath(rel).name, tag="raw")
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
                    if stem in images:
                        described.add(stem)
                        image, name, tr = images[stem]
                        yield MemberSidecar(meta, dst, image, name, given,
                                            tr, src=path, tag=tag)
                    else:
                        pending[stem] = meta
                    continue
                yield ExtractMember(tar.archive, member.info, dst, tag=tag)
                if ext not in IMAGES:
                    continue
                tr = None
                if suffix_of(stem) in TASK_SUFFIXES and \
                        not ctx.accepts("data"):
                    tr = member_tr(member)
                images[stem] = (dst, member.name, tr)
                if stem in pending:
                    described.add(stem)
                    yield MemberSidecar(
                        pending.pop(stem), f"{stem}.json", dst, member.name,
                        given, tr, src=path, tag=tag)
    except archives.ArchiveError as e:
        yield e.fail(tag="raw")
        return
    if ctx.accepts("sidecar"):
        for stem, (image, name, tr) in images.items():
            if stem in described:
                continue
            rel = image.relative_to(raw).as_posix()
            given = inherited(templates, rel)
            meta = {} if "TaskName" in given else \
                task_name({}, f"{stem.name}.json")
            if needs_sidecar(meta, given, stem):
                yield MemberSidecar(meta, f"{stem}.json", image, name, given,
                                    tr, src=path,
                                    tag=ctx.selection.key_of(rel) or "raw")
    yield from archive_notes(collection, path, pending, skipped, unsafe,
                             reader)


def archive_notes(collection: Collection, path: Path, pending: dict,
                  skipped: list, unsafe: list, reader) -> Iterator[Note]:
    """The notes of an archive (members not written)."""
    name = path.name
    if pending:
        yield Note(f"{collection.name}: {len(pending)} sidecar(s) of {name} "
                   f"without an image, not written, e.g. "
                   f"{sorted(pending)[0].name}.json", name=name)
    if skipped:
        yield Note(f"{collection.name}: {len(skipped)} member(s) of {name} "
                   f"outside the subject folders (or without BIDS labels), "
                   f"skipped, e.g. {skipped[0]}", name=name)
    outside = (getattr(reader, "outside", None) or []) + unsafe
    if outside:
        yield Note(f"{collection.name}: {len(outside)} member(s) of {name} "
                   f"with an unsafe name, skipped, e.g. {outside[0]}",
                   name=name)
    links = getattr(reader, "links", None) or []
    if links:
        yield Note(f"{collection.name}: {len(links)} link(s) of {name} "
                   f"(symbolic or hard), skipped, e.g. {links[0]}",
                   name=name)


# ----------------------------------------------------------------------
#   Python API
# ----------------------------------------------------------------------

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
        (`roast.run.python_api`)
    """
    collection = COLLECTIONS[site]

    def options(keys):
        return {"collection": site}

    return python_api(roast_prime, collection.key_aliases(),
                      folder=collection.folder,
                      templates=collection.templates,
                      width=collection.width, example=1,
                      options=options, module=__name__)
