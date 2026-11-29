"""
`bx prime-<site>`: one dataset per PRIME-DE collection.

One class (`PrimeDataset`), one instance per collection
(`collections.COLLECTIONS`): the catalog entry of every collection is
`dataset(name)`, whose `catalog_names` lists them for
`scripts/make_catalog.py`. A collection is single-site; its dataset is
`PRIME-DE/<site>/`, listed in the "PRIME-DE collections" panel of
`bx --help`.
"""
from logging import getLogger
from pathlib import PurePosixPath

from brainspresso.datasets.base import Dataset, KeySpec
from brainspresso.datasets.indi.prime.collection import (
    DATA_PACKAGE,
    DERIVATIVES,
    Collection,
)
from brainspresso.datasets.indi.prime.collections import COLLECTIONS
from brainspresso.datasets.indi.prime.harvest import DEFAULTS, sources
from brainspresso.datasets.indi.prime.roaster import (
    ARCHIVE_TABLES,
    check_labels,
    check_subjects,
    roast_spec,
    roasted_subjects,
)
from brainspresso.errors import UsageError
from brainspresso.sources.base import Wants
from brainspresso.sources.index import trusted

__all__ = ["HELP_GROUP", "PrimeDataset", "dataset"]

lg = getLogger(__name__)

#: Panel of `bx --help` of the collections
HELP_GROUP = "PRIME-DE collections"

#: Keys of the harvest
KEYS = ("raw", "meta")

HELP = """
PRIME-DE: {title}

* **Project**       PRIMatE Data Exchange (PRIME-DE), INDI
* **Species**       {species}
* **Sample**        {sample}
* **Modalities**    {keys}
* **License**       {licence}
* **URL**           {url}

Harvest: the archive{s} of the collection from s3://fcp-indi (no
login), downloaded whole to `sourcedata/`, and the participants table
of its INDI page (`--keys meta`). Roast: BIDS, with repaired file names
and sidecars, and a participants table with the species of each
subject (see `datasets/indi/prime/roaster.py`).
"""


class PrimeDataset(Dataset):
    """
    A PRIME-DE collection.

    Parameters
    ----------
    collection : Collection
        Its declaration
    """

    help_group = HELP_GROUP
    keys = KeySpec(None, KEYS, KEYS)
    has_sessions = True
    harvest_jobs = 2
    defaults = DEFAULTS

    def __init__(self, collection: Collection, **arguments):
        super().__init__(**arguments)
        self.collection = collection
        #: archive -> its labels (`Collection.labels`, from its index)
        self._labels: dict[str, dict] = {}

    @property
    def name(self):
        """`prime-<site>`."""
        return self.collection.name

    @property
    def folder(self):
        """`PRIME-DE/<site>`."""
        return self.collection.folder

    @property
    def title(self):
        """Title of the collection."""
        return f"PRIME-DE {self.collection.title}"

    @property
    def help(self):
        """Help of the collection."""
        c = self.collection
        return HELP.format(
            title=c.title, species=", ".join(c.species_names),
            sample=c.sample or "-",
            keys=", ".join(c.keys), licence=c.licence_info()[0],
            url=c.url, s="s" if len(c.archives) > 1 else "")

    @property
    def harvest_subjects(self):
        """
        Whether harvest takes `--sub` without archive indexes.

        `Collection.harvest_subjects` (default False); with bundled
        indexes it does anyway (`Dataset.harvest_takes_subjects`), and
        the archives that hold no selected subject are skipped.
        """
        return self.collection.harvest_subjects

    @property
    def subject_width(self):
        """Digits of the subject labels of the collection."""
        return self.collection.width

    @property
    def template_dir(self):
        """`templates/<site>/` (None: the collection has no templates)."""
        folder = self.collection.templates
        return folder if folder.is_dir() else None

    def keys_for(self, command):
        """
        Roast keys: `meta` and the BIDS keys of the collection, and
        `derivatives` (off by default) if its archives hold derivatives.
        """
        if command == "roast":
            return roast_spec(self.collection)
        return self.keys

    def groups(self, command):
        """Harvest: whole archives (no `--ses`)."""
        groups = super().groups(command)
        if command == "harvest":
            groups = tuple(g for g in groups if g != "sessions")
        return groups

    def labels(self, values):
        """
        Subject labels of `--sub` values; a number is an error for a
        collection whose labels are not numbers (`width` None: MADI@700's
        `sub-m01`).
        """
        labels = super().labels(values)
        check_labels(self.collection, labels)
        return labels

    def index_subject(self, parts, archive):
        """
        Subject of an archive member (`Collection.subject_of`; members
        of its derivatives included), with the labels of the whole
        archive (`Collection.labels`, from its index) where subject
        labels hold a species.
        """
        labels = None
        if self.collection.label_species:
            labels = self._labels.get(archive)
            if labels is None:
                index = self.archive_indexes().get(archive)
                labels = self.collection.labels(
                    [m.parts for m in index.members if m.parts]
                    if index is not None else ())
                self._labels[archive] = labels
        return self.collection.subject_of(parts, labels)

    def index_needs(self, parts, archive, wants):
        """
        Whether the roaster reads a member of no subject.

        The archive's top-level tables, with `participants = "archive"`
        and `meta` wanted by the harvest, and the files of no subject of
        its derivatives (templates, descriptions: `raw` wanted, the
        archives that a roast of `derivatives` reads); the other
        top-level files, junk and members outside the subject folders are
        never read. `meta` is a key of the page tables' source: the archives'
        source asks with the keys of its own group (`raw`), so the keys
        of the whole harvest are read (`Wants.unrestricted`).
        """
        unrestricted = getattr(wants, "unrestricted", None)
        if callable(unrestricted):
            wants = unrestricted()
        found = self.collection.remap_derivative(tuple(parts))
        if found is not None:
            # (a file of no subject of a derivative, a template: in the
            # archives of `raw`, for a roast of `derivatives`)
            return wants("raw") or wants(DERIVATIVES)
        if self.collection.participants != "archive" or not wants("meta"):
            return False
        rel = self.collection.remap(tuple(parts))
        return rel is not None and (rel in ARCHIVE_TABLES or
                                    rel.startswith("phenotype/"))

    def table_archives(self) -> list[str] | None:
        """
        The archives whose bundled index holds the archive's tables.

        With `participants="archive"`: the file names of the archives
        whose index has a top-level table (`index_needs` with `meta`),
        in the order of the collection (UW-Madison: its part 1).

        Returns
        -------
        list[str] | None
            None if the collection does not read the archive's tables,
            or no archive of it has an index (which one holds them is
            then not known)
        """
        c = self.collection
        indexes = self.archive_indexes()
        if c.participants != "archive" or not indexes:
            return None
        names = [PurePosixPath(a).name for a in c.archives]
        if not any(name in indexes for name in names):
            return None
        wants = Wants(["meta"])
        out = []
        for name in names:
            index = indexes.get(name) if name in indexes else None
            if index is not None and any(
                    self.index_needs(m.parts or (), name, wants)
                    for m in indexes.subjects_of(index).get(None, ())):
                out.append(name)
        return out

    def harvest(self, layout, args):
        """
        Harvest; with `--keys meta` alone, also the archive of the tables.

        A collection that reads the archive's own tables
        (`participants="archive"`) has them in an archive of `raw`,
        which a harvest of `meta` alone would not fetch (the s3 source
        has the keys of `raw`): the archives whose trusted bundled index
        holds them (`table_archives`) are fetched too. Without indexes,
        which archive holds them is not known: a warning says to harvest
        `raw` too.
        """
        out = super().harvest(layout, args)
        c = self.collection
        wants = self.wants("harvest", args.keys.keys, args.keys.exclude_keys)
        override = list(args.source.source)
        if c.participants != "archive" or not wants("meta") or \
                wants("raw") or (override and "s3" not in override):
            return out
        how = ("harvest with `--keys raw meta` (or no `--keys`) and the "
               "same --sub")
        names = self.table_archives()
        if not names:
            lg.warning(f"{self.name}: the participants table is in one of "
                       f"the archives, which no archive index names: not "
                       f"harvested by `--keys meta` alone ({how})")
            return out
        options = args.harvest.runtime(**self.download)
        s3 = self.configured_sources(args)["s3"]
        entries = [e for e in s3.attach_indexes(
                       s3.list(), options, layout=layout,
                       keys=Wants(["meta"]))
                   if e.name in names and trusted(e)]
        if not entries:
            lg.warning(f"{self.name}: the archive indexes of "
                       f"{', '.join(names)} (the tables) do not match the "
                       f"host copies: not harvested ({how})")
            return out
        if not options.dry_run:
            s3.record_skipped(layout, entries, [])
        s3.fetch(entries, layout, options)
        return out

    def sources(self, args=None):
        """The archives on s3://fcp-indi, the table of the INDI page."""
        return sources(self.collection)

    def roast_options(self, args):
        """The collection that the roaster roasts."""
        return {"collection": self.collection.site}

    def describe(self, command):
        """Help of roast."""
        if command == "roast":
            c = self.collection
            first = "the archive's own `participants.tsv`, else from " \
                if c.participants == "archive" else ""
            return (
                f"Convert the archive{'s' if len(c.archives) > 1 else ''} "
                f"of {self.title} to BIDS.\n\n"
                "Images are copied as they are, their file names and "
                "sidecars repaired (`run_1` and entity order; misspelt "
                "keys, `TaskName`). `participants.tsv` (species, sex, age, "
                f"weight) comes from {first}the table of the INDI page in "
                "`sourcedata/phenotype/`, else from the curated copy of "
                f"{DATA_PACKAGE}; it lists the subjects whose folder is on "
                "disk (all of them are in the pristine copy, "
                "`.brainspresso/orig/`)."
                + (f"\n\nThe derivatives of the archive (`--keys "
                   f"{DERIVATIVES}`, not roasted by default) are copied to "
                   f"`derivatives/`: "
                   + ", ".join(f"`{d.output}`" for d in c.derivatives)
                   + "." if c.derivatives else "")
            )
        return super().describe(command)

    def roast(self, layout, args):
        """
        Roast, then print the notes of the roast and check `--sub`.

        The notes (`roaster.Note`: tables missing or changed, members
        skipped) are logged while the display hides the console log:
        they are printed again once it is closed (sorted), from the report
        (`Report.notes`: those of shards run in worker processes, and
        of shards skipped as unchanged, included). A `--sub` that no
        archive holds (nothing on disk, no shard saw it) is an error
        (`roaster.check_subjects`).
        """
        report = super().roast(layout, args)
        # (sorted: shards in worker processes end in any order)
        notes = sorted(set(m for _, _, m in report.notes))
        if notes:
            print(f"Notes ({len(notes)}):")
            for message in notes:
                print(f"  * {message}")
        check_subjects(layout, self.labels(args.subjects.sub),
                       self.collection)
        return report

    def roasted_subjects(self, layout) -> set[str] | None:
        """Subjects seen by the archive shards, or on disk (or None)."""
        return roasted_subjects(layout)

    def info(self, layout=None, args=None):
        """What the collection is (licence, species, archives), then keys."""
        super().info(layout, args)
        c = self.collection
        print(f"  species: {', '.join(c.species_names)}")
        if c.sample:
            print(f"  sample: {c.sample}")
        print(f"  license: {c.licence}")
        print(f"  access: {c.access}" + (" (a password from INDI, after a "
                                         "data use agreement)"
                                         if c.access == "encrypted" else ""))
        if c.kind != "raw":
            print(f"  kind: {c.kind}")
        print(f"  archives: {c.archive_summary()}")
        if c.derivatives:
            print(f"  derivatives (--keys {DERIVATIVES}): "
                  + ", ".join(d.output for d in c.derivatives))
        pages = ", ".join(p.url for p in c.phenotypes)
        print("  participants: " + (
            "the archive's own table" + (f" (else {pages})" if pages
                                         else "")
            if c.participants == "archive"
            else pages or f"curated table of {DATA_PACKAGE}"))
        print(f"  INDI page: {c.url}")


def dataset(name: str) -> PrimeDataset:
    """
    The dataset of a collection (the catalog entry of every collection).

    Parameters
    ----------
    name : str
        `prime-<site>`

    Returns
    -------
    PrimeDataset
    """
    site = name.removeprefix("prime-")
    if site not in COLLECTIONS:
        raise UsageError(f"Unknown PRIME-DE collection {name!r}")
    return PrimeDataset(COLLECTIONS[site])


#: Catalog names of the collections (`scripts/make_catalog.py`)
dataset.catalog_names = tuple(c.name for c in COLLECTIONS.values())
