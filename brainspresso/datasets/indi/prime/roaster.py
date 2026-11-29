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
    phenotype/<table>.csv         (the table of the INDI page, if any)

Output (study layout)
---------------------
PRIME-DE/<site>/
    dataset_description.json      (DatasetType "study")
    rawbids/
        README, dataset_description.json (licence, authors, citations)
        participants.{tsv,json}   (species, sex, age, weight, ...)
        sub-<label>/ses-<label>/<datatype>/<repaired BIDS names>

With `--layout flat`, the content of `rawbids/` is in `PRIME-DE/<site>/`.

Members
-------
Each member goes through `Collection.remap`: the wrapper folder is
stripped, junk (`._*`, `.DS_Store`, `__MACOSX`) dropped, the collection's
rename rules then `bids.repair.repair_name` applied (`run_1` ->
`run-1`, entity order). Members below a subject folder are written at
that path (images and bval/bvec copied as they are); the top-level files
of the archive (its minimal description) are not: the curated ones
replace them. Other members are skipped (one warning per archive).

Sidecars are the archive's own, repaired (`bids.repair.repair_sidecar`:
numbers stored as text, misspelt keys; `task_name`: `TaskName` from the
task entity) and written after their image (a sidecar stored before its
image waits for it), so that a bold sidecar without `RepetitionTime`
takes that of the image's NIfTI header. A bold image without a sidecar
gets one with these REQUIRED fields; a sidecar without an image is not
written (one warning per archive). The collection's sidecar templates
(`Collection.sidecars`) are top-level sidecars (BIDS inheritance: the
archive's win).

Each archive is read once, forward only, by one shard (`archive_shards`:
its scope is the BIDS keys of the collection and the subjects it holds).
The participants table is complete in `.brainspresso/orig/` and trimmed
to the subjects on disk (`phenotype.participant_rows`: the page table,
else the bundled copy).
"""
from __future__ import annotations

import os
from functools import partial
from logging import getLogger
from pathlib import Path
from typing import Iterator

from brainspresso.actions import Action, CopyJSON, Fail, WriteJSON
from brainspresso.actions.archive import ExtractMember
from brainspresso.actions.writers import WriteText
from brainspresso.bids.repair import (
    TASK_SUFFIXES,
    loads,
    repair_sidecar,
    task_name,
)
from brainspresso.convert.nifti import header_tr
from brainspresso.datasets.indi.prime.collection import Collection
from brainspresso.datasets.indi.prime.collections import COLLECTIONS
from brainspresso.datasets.indi.prime.phenotype import (
    participant_rows,
    participants_json,
    phenotype_path,
)
from brainspresso.roast import RoastContext, archives
from brainspresso.roast.helpers import archive_shards
from brainspresso.roast.run import python_api
from brainspresso.roast.sidecars import repetition_time
from brainspresso.roast.tables import table_action
from brainspresso.utils.archive import TarArchive
from brainspresso.utils.io import write_json

lg = getLogger(__name__)

__all__ = ["RULES", "MemberSidecar", "python_roast", "roast_prime"]

#: Version of the member rules of the roaster (renames, repairs): in the
#: signature of the archive shards, so that a change re-reads them
RULES = 1
#: Extensions of images
IMAGES = (".nii.gz", ".nii")


def collection_of(ctx: RoastContext) -> Collection:
    """The collection of a roast (`ctx.options["collection"]`)."""
    return COLLECTIONS[ctx.options["collection"]]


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
        Metadata actions, the top-level sidecar templates, then one
        shard per archive
    """
    collection = collection_of(ctx)
    if ctx.wants("meta"):
        yield from roast_meta(ctx, collection)
    raw = Path(ctx.layout.raw)
    for name in collection.sidecars:
        dst = raw / name
        if ctx.keeps(dst):
            yield CopyJSON(collection.templates / name, dst,
                           tag=ctx.selection.key_of(name) or "meta")
    if not any(ctx.wants(k) for k in collection.keys):
        return
    found = []
    for key in collection.archives:
        path = ctx.source / key
        if path.exists():
            found.append(path)
        else:
            yield Fail(f"{key} not found in {ctx.source} (harvest it "
                       f"first)", name=Path(key).name, tag="raw")
    yield from archive_shards(
        ctx, found, roast_archive, tag="raw", keys=collection.keys,
        config=lambda path: shard_config(collection))


def shard_config(collection: Collection) -> dict:
    """What else than its archive decides what a shard writes."""
    return {"collection": collection.site, "wrapper": collection.wrapper,
            "renames": [list(r) for r in collection.renames],
            "rules": RULES}


# ----------------------------------------------------------------------
#   Metadata
# ----------------------------------------------------------------------

def roast_meta(ctx: RoastContext,
               collection: Collection) -> Iterator[Action]:
    """
    Write the README, the description and the participants table.

    Parameters
    ----------
    ctx : RoastContext
    collection : Collection

    Yields
    ------
    Action
        README, `dataset_description.json`, `participants.json`, then
        the pristine participants table
    """
    raw = Path(ctx.layout.raw)
    yield WriteText(collection.readme(), raw / "README", tag="meta")
    yield WriteJSON(collection.description(),
                    raw / "dataset_description.json", tag="meta")
    sidecar = participants_json(collection)
    yield WriteJSON(sidecar, raw / "participants.json", tag="meta")
    page = phenotype_path(ctx.source, collection)
    page = page if page is not None and page.is_file() else None
    templates = Path(ctx.templates or collection.templates)
    fallback = templates / "participants.tsv"
    inputs = [p for p in (page, fallback) if p is not None and p.exists()]
    yield table_action(
        ctx, raw / "participants.tsv",
        partial(participant_rows, collection.site,
                None if page is None else os.fspath(page),
                os.fspath(fallback)),
        inputs, sidecar=sidecar)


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


class MemberSidecar(WriteJSON):
    """
    The sidecar of an image: an archive's (repaired), or generated.

    A bold sidecar without `RepetitionTime` (REQUIRED) takes that of the
    NIfTI header (`roast.sidecars.repetition_time`) of the image written
    next to it, else of the member (`--sidecars only`: the member being
    read); none is an error of this sidecar.

    Parameters
    ----------
    meta : dict
        Its content (repaired)
    dst : path
        The sidecar
    image : Path
        The image it describes
    open_image : callable() -> file | None
        Opens the image member (None: the image is not being read)
    image_name : str
        Name of the image member
    tr : float | None
        TR of the header of the image member, read when it was reached
        (`--sidecars only`: no image is written)
    **kwargs
        Options of `WriteJSON`
    """

    def __init__(self, meta: dict, dst, image: Path, open_image,
                 image_name: str, tr: float | None = None, **kwargs):
        super().__init__(meta, dst, **kwargs)
        self.image = Path(image)
        self.open_image = open_image
        self.image_name = image_name
        self.tr = tr

    def header_tr(self) -> float | None:
        """TR of the NIfTI header (None if it cannot be read)."""
        try:
            if self.image.is_file():
                with open(self.image, "rb") as f:
                    return header_tr(f, self.image.name)
            if self.open_image is not None:
                with self.open_image() as f:
                    return header_tr(f, self.image_name)
        except Exception as e:      # (a missing TR is the error)
            lg.debug(f"{self.image_name}: {e}")
        return self.tr

    def action(self, file):
        """Write the sidecar (with the header's TR if it has none)."""
        meta = self.json
        if suffix_of(split_name(self.image)[0]) in TASK_SUFFIXES:
            tr, source = repetition_time(meta, self.header_tr)
            if tr is None:
                raise ValueError(
                    f"{self.declared[0].name}: no RepetitionTime "
                    f"(REQUIRED) in the sidecar of the archive, and the "
                    f"NIfTI header of {self.image_name} gives none")
            if source != "template":
                meta = {**meta, "RepetitionTime": tr}
        return write_json(meta, file, **self.json_opt)


def read_sidecar(member, dst: Path,
                 tag: str) -> tuple[dict | None, Fail | None]:
    """
    Read and repair the sidecar of an archive.

    Returns
    -------
    meta : dict | None
        Its repaired content (`repair_sidecar`, `task_name`)
    error : Fail | None
        A `Fail` of the sidecar if it is not a JSON object
    """
    data = member.read()
    try:
        text = data.decode("utf-8")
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
    return task_name(repair_sidecar(meta, dst.name), dst.name), None


def member_tr(member) -> float | None:
    """TR of the NIfTI header of an image member (None: none)."""
    try:
        with member.open() as f:
            return header_tr(f, member.name)
    except Exception as e:          # (a missing TR is the sidecar's error)
        lg.debug(f"{member.name}: {e}")
        return None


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
        module); a `Fail` if the archive cannot be read
    """
    collection = collection_of(ctx)
    raw = Path(ctx.layout.raw)
    # stem -> (image, member name, TR of the member if no image is written)
    images: dict[Path, tuple[Path, str, float | None]] = {}
    pending: dict[Path, dict] = {}              # stem -> sidecar
    described: set[Path] = set()
    skipped: list[str] = []
    try:
        with archives.reading(path, opener=TarArchive) as tar:
            for member in tar:
                rel = collection.remap(member.parts)
                if rel is None or "/" not in rel:
                    continue            # junk, outside, top-level files
                first = rel.split("/", 1)[0]
                if not first.startswith("sub-") or first == "sub-":
                    skipped.append(member.path)
                    continue
                if not ctx.keeps_subject(first[4:]):
                    continue
                dst = raw / rel
                if not ctx.keeps(dst):
                    continue
                tag = ctx.selection.key_of(rel) or "raw"
                stem, ext = split_name(dst)
                if ext == ".json":
                    if not ctx.accepts("sidecar"):
                        continue
                    meta, error = read_sidecar(member, dst, tag)
                    if error is not None:
                        yield error
                    elif stem in images:
                        described.add(stem)
                        image, name, tr = images[stem]
                        yield MemberSidecar(meta, dst, image, None, name,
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
                        pending.pop(stem), f"{stem}.json", dst, member.open,
                        member.name, src=path, tag=tag)
    except archives.ArchiveError as e:
        yield e.fail(tag="raw")
        return
    if ctx.accepts("sidecar"):
        for stem, (image, name, tr) in images.items():
            if stem in described or suffix_of(stem) not in TASK_SUFFIXES:
                continue
            meta = task_name({}, f"{stem.name}.json")
            yield MemberSidecar(meta, f"{stem}.json", image, None, name, tr,
                                src=path,
                                tag=ctx.selection.key_of(
                                    image.relative_to(raw).as_posix())
                                or "raw")
    if pending:
        lg.warning(f"{collection.name}: {len(pending)} sidecar(s) of "
                   f"{path.name} without an image, not written, e.g. "
                   f"{sorted(pending)[0].name}.json")
    if skipped:
        lg.warning(f"{collection.name}: {len(skipped)} member(s) of "
                   f"{path.name} outside the subject folders, skipped, "
                   f"e.g. {skipped[0]}")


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
