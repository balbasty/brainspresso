"""
PRIME-DE: a collection of derivatives (AFNI datasets) to BIDS derivatives.

Not the derivatives that the archive of a raw collection holds
(`Collection.derivatives`, `Derivative`: copied by `roaster` with the key
`derivatives`): a collection of `kind="derivative"` has no raw data, its
archive holds AFNI datasets (`Collection.afni`), converted here into the
derivative dataset `derivatives/<afni_name>/`.

The shard of the archive of a collection of `kind="derivative"`
(`Collection.afni`, `prime-georgetown`): its raw images are not shared,
its archive holds AFNI datasets of each subject. Output (study layout)::

    PRIME-DE/<site>/
        rawbids/                    (README and description only)
        derivatives/<derivative>/
            README, dataset_description.json (DatasetType "derivative")
            .bidsignore             (`*_stats.*`: not a BIDS suffix)
            participants.{tsv,json} (`roaster.finalize_prime`)
            sub-<label>/<datatype>/sub-<label>_<entities>_<suffix>.nii.gz
                                    (and .json; a segmentation, .tsv)

Members: `<wrapper>/<label>/<label>_<dataset>+<view>.HEAD` and `.BRIK`
(or `.BRIK.gz`), in any order (`Collection.afni_member`). Each member of
a declared dataset is read into memory when it is reached (the archive
is read forward, once); once the HEAD and the BRIK of a dataset are
read, its NIfTI image (`convert.afni`), its sidecar and its labels are
written, and the two are dropped. The readme of the archive is skipped
(the figures it names are in the declaration, `AfniOutput.figures`);
other members (datasets that are not declared) too, with one note.

Sidecars (`afni_sidecar`): `Description` (`AfniOutput.description`),
`SpatialReference` (the underlay of the subject: the image whose grid
is the native space, `space-orig`; the validator requires it of a space
that is not a standard template), its other fields
(`AfniOutput.sidecar`), and for a dataset of several sub-bricks
`VolumeLabels` (`BRICK_LABS`), `Statistics` (one entry per sub-brick:
its statistic and parameters, `BRICK_STATAUX`; `null` for a sub-brick
that is not a statistic) and `Figures`. A segmentation (`AfniOutput.
atlas`) has a `.tsv` of its labels (`index`, `name`, from
`ATLAS_LABEL_TABLE`) and `Atlas` in its sidecar.
"""

from __future__ import annotations

import io
from logging import getLogger
from pathlib import Path
from typing import Iterator

from brainspresso.actions import Action, Fail, WriteJSON
from brainspresso.actions.writers import WriteText
from brainspresso.convert.afni import (
    afni_image,
    label_table,
    parse_head,
    statistics,
    to_nifti,
    volume_labels,
)
from brainspresso.convert.base import ConvertError
from brainspresso.datasets.indi.prime.collection import (
    AFNI_MEMBER,
    JUNK,
    AfniOutput,
    Collection,
)
from brainspresso.roast import RoastContext, archives
from brainspresso.utils.archive import TarArchive, is_unsafe
from brainspresso.utils.log import LoggingOutputSuppressor

lg = getLogger(__name__)

__all__ = [
    "BIDSIGNORE",
    "afni_root",
    "afni_sidecar",
    "dseg_table",
    "roast_afni",
    "underlay_of",
]

#: `.bidsignore` of a derivative dataset (`_stats` is not a BIDS suffix)
BIDSIGNORE = (
    "# Statistical maps: not a BIDS suffix yet (BEP041)\n"
    "*_stats.nii.gz\n*_stats.json\n"
)


def view_of(member: str) -> str:
    """The AFNI view of a member (`orig` of `Do_Stats+orig.BRIK`)."""
    found = AFNI_MEMBER.fullmatch(member.rsplit("/", 1)[-1])
    return found["view"] if found else "orig"


def junk(parts: tuple[str, ...]) -> bool:
    """Whether a member is macOS metadata (`JUNK`, `._*`)."""
    return any(p in JUNK or p.startswith("._") for p in parts)


def readme(parts: tuple[str, ...]) -> bool:
    """
    Whether a member is the readme of the archive (a text file whose name
    says so, at most one folder deep: its content is in the README of the
    derivative dataset, `AfniOutput.figures`).
    """
    return (
        len(parts) <= 2
        and "readme" in parts[-1].lower()
        and parts[-1].lower().endswith(".txt")
    )


def afni_root(ctx: RoastContext, collection: Collection) -> Path:
    """Folder of the derivative dataset of a derivatives collection."""
    return Path(ctx.layout.derivative(collection.afni_name).root)


def underlay_of(collection: Collection, label: str) -> str:
    """
    `SpatialReference` of the files of a subject: its underlay.

    The first anatomical output of the collection (`anat/`, not a
    segmentation), relative to the derivative dataset; "" if none.
    """
    for output in collection.afni:
        if output.path.startswith("anat/") and not output.atlas:
            return output.bids_path(label)
    return ""


def afni_sidecar(
    collection: Collection,
    output: AfniOutput,
    label: str,
    info: dict,
    name: str = "<AFNI>",
) -> dict:
    """
    The sidecar of the NIfTI image of an AFNI dataset.

    Parameters
    ----------
    collection : Collection
    output : AfniOutput
        The dataset
    label : str
        Its subject
    info : dict
        Its HEAD (`convert.afni.parse_head`)
    name : str
        The HEAD in messages

    Returns
    -------
    dict
        See the module

    Raises
    ------
    ConvertError
        If the header is malformed (`<name>: ...`)
    """
    out: dict = {"Description": output.description}
    reference = collection.spatial_reference(
        output.bids_path(label)
    ) or underlay_of(collection, label)
    if reference:
        out["SpatialReference"] = reference
    out.update(output.sidecar)
    if output.atlas:
        out["Atlas"] = output.atlas
    labels = volume_labels(info, name)
    if len(labels) > 1:
        out["VolumeLabels"] = labels
        stats = statistics(info, name)
        if any(stats):
            out["Statistics"] = [
                None
                if s is None
                else {
                    "Type": s["statistic"],
                    "Parameters": s["parameters"],
                    **(
                        {"ParameterNames": s["parameter_names"]}
                        if "parameter_names" in s
                        else {}
                    ),
                }
                for s in stats
            ]
        figures = {k: v for k, v in output.figures.items() if k in labels}
        if figures:
            out["Figures"] = figures
    return out


def dseg_table(info: dict, name: str = "<AFNI>") -> str:
    """The `.tsv` of the labels of a segmentation (`index`, `name`)."""
    rows = ["index\tname"] + [
        f"{value}\t{struct}" for value, struct in label_table(info, name)
    ]
    return "\n".join(rows) + "\n"


class AfniConvert(Action):
    """
    Write the NIfTI image of an AFNI dataset read from an archive.

    Parameters
    ----------
    head, brik : bytes
        The HEAD and the BRIK (or BRIK.gz) of the dataset
    name : str
        Its name in messages (the HEAD member)
    src : path
        The archive (the source of the action)
    dst : path
        The image
    tag : str
        Progress group
    """

    def __init__(
        self, head: bytes, brik: bytes, name: str, src, dst, tag: str
    ):
        self.head, self.brik, self.name = head, brik, name
        super().__init__(src, Path(dst), self.convert, input="path", tag=tag)

    def convert(self, path) -> None:
        """Read the dataset and write its image."""
        image = to_nifti(
            afni_image(io.BytesIO(self.head), io.BytesIO(self.brik), self.name)
        )
        with LoggingOutputSuppressor("nibabel.global"):
            image.to_filename(str(path))


def roast_afni(ctx: RoastContext, path: Path) -> Iterator[Action]:
    """
    Convert the AFNI datasets of the archive of a collection (a shard).

    Parameters
    ----------
    ctx : RoastContext
        Context of the roast (`options["collection"]`)
    path : Path
        The archive

    Yields
    ------
    Action
        Each dataset's image, sidecar and labels; a `Fail` for a dataset
        that cannot be read (or a HEAD or BRIK missing at the end), or if
        the archive cannot be read; notes of the members skipped
    """
    # (imported here: the roaster imports this module)
    from brainspresso.datasets.indi.prime.roaster import (  # noqa: PLC0415
        Note,
        collection_of,
    )

    collection = collection_of(ctx)
    root = afni_root(ctx, collection)
    pending: dict[tuple[str, str], dict[str, bytes]] = {}
    outputs: dict[tuple[str, str], AfniOutput] = {}
    skipped, unsafe = [], []
    try:
        with archives.reading(path, opener=TarArchive) as tar:
            for member in tar:
                if is_unsafe(member.name):
                    unsafe.append(member.name)
                    continue
                found = collection.afni_member(member.parts)
                if found is None:
                    if not (junk(member.parts) or readme(member.parts)):
                        skipped.append(member.path)
                    continue
                label, output, ext = found
                if not ctx.keeps_subject(label) or not ctx.wants(output.key):
                    continue
                dst = root / output.bids_path(label)
                if not ctx.keeps(dst):
                    continue
                key = (label, output.dataset)
                outputs[key] = output
                part = "head" if ext == ".HEAD" else "brik"
                pending.setdefault(key, {})[part] = member.read()
                if set(pending[key]) == {"head", "brik"}:
                    yield from afni_actions(
                        ctx,
                        collection,
                        output,
                        label,
                        pending.pop(key),
                        path,
                        member.path,
                    )
    except archives.ArchiveError as e:
        yield e.fail(tag="raw")
        return
    for (label, dataset), parts in sorted(pending.items()):
        missing = "BRIK" if "head" in parts else "HEAD"
        yield Fail(
            f"{path.name}: {label}_{dataset} has no {missing} in "
            f"the archive (not converted)",
            name=Path(outputs[(label, dataset)].bids_path(label)).name,
            tag=outputs[(label, dataset)].key,
        )
    if skipped:
        yield Note(
            f"{collection.name}: {len(skipped)} member(s) of "
            f"{path.name} that are not AFNI datasets of the "
            f"collection, skipped, e.g. {skipped[0]}",
            name=path.name,
        )
    if unsafe:
        yield Note(
            f"{collection.name}: {len(unsafe)} member(s) of "
            f"{path.name} with an unsafe name, skipped, e.g. "
            f"{unsafe[0]}",
            name=path.name,
        )


def afni_actions(
    ctx: RoastContext,
    collection: Collection,
    output: AfniOutput,
    label: str,
    parts: dict,
    src: Path,
    member: str,
) -> Iterator[Action]:
    """The image, sidecar and labels of one AFNI dataset of a subject."""
    root = afni_root(ctx, collection)
    dst = root / output.bids_path(label)
    tag = output.key
    try:
        head = f"{label}_{output.dataset}+{view_of(member)}.HEAD"
        info = parse_head(parts["head"], head)
        sidecar = afni_sidecar(collection, output, label, info, head)
        table = dseg_table(info, head) if output.atlas else None
    except ConvertError as e:
        yield Fail(f"{src.name}: {e}", name=dst.name, tag=tag)
        return
    if ctx.accepts("data"):
        yield AfniConvert(
            parts["head"],
            parts["brik"],
            f"{label}_{output.dataset}",
            src,
            dst,
            tag=tag,
        )
    if ctx.accepts("sidecar"):
        yield WriteJSON(
            sidecar, root / output.bids_path(label, ".json"), src=src, tag=tag
        )
    if table is not None:
        yield WriteText(
            table, root / output.bids_path(label, ".tsv"), src=src, tag=tag
        )
