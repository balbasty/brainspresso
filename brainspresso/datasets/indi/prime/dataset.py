"""
`bx prime-<site>`: one dataset per PRIME-DE collection.

One class (`PrimeDataset`), one instance per collection
(`collections.COLLECTIONS`): the catalog entry of every collection is
`dataset(name)`, whose `catalog_names` lists them for
`scripts/make_catalog.py`. A collection is single-site; its dataset is
`PRIME-DE/<site>/`, listed in the "PRIME-DE collections" panel of
`bx --help`.
"""
import logging
from pathlib import Path

from brainspresso.actions.state import read_task_states
from brainspresso.bids.harvest import check_selected_subjects
from brainspresso.bids.select import Selection
from brainspresso.datasets.base import Dataset, KeySpec
from brainspresso.datasets.indi.prime.collection import LICENCES, Collection
from brainspresso.datasets.indi.prime.collections import COLLECTIONS
from brainspresso.datasets.indi.prime.harvest import DEFAULTS, sources
from brainspresso.datasets.indi.prime.roaster import ARCHIVE_TABLES
from brainspresso.errors import UsageError

__all__ = ["HELP_GROUP", "PrimeDataset", "dataset"]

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


class _Notes(logging.Handler):
    """The notes of a roast (`roaster.Note`: warnings of the roaster)."""

    def __init__(self):
        super().__init__(logging.WARNING)
        self.messages: list[str] = []

    def emit(self, record):
        message = record.getMessage()
        if record.name.endswith(".roaster") and \
                message not in self.messages:
            self.messages.append(message)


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
            title=c.title, species=c.species, sample=c.sample or "-",
            keys=", ".join(c.keys), licence=LICENCES[c.licence][0],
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
        """Roast keys: `meta` and the BIDS keys of the collection."""
        if command == "roast":
            keys = ("meta", *self.collection.keys)
            return KeySpec(self.collection.key_aliases(), keys, keys)
        return self.keys

    def groups(self, command):
        """Harvest: whole archives (no `--ses`)."""
        groups = super().groups(command)
        if command == "harvest":
            groups = tuple(g for g in groups if g != "sessions")
        return groups

    def index_subject(self, parts, archive):
        """Subject of an archive member (`Collection.subject_of`)."""
        return self.collection.subject_of(parts)

    def index_needs(self, parts, archive, wants):
        """
        Whether the roaster reads a member of no subject.

        Only the archive's top-level tables, with `participants =
        "archive"` and `meta` wanted (the other top-level files, junk
        and members outside the subject folders are never read).
        """
        if self.collection.participants != "archive" or not wants("meta"):
            return False
        rel = self.collection.remap(tuple(parts))
        return rel is not None and (rel in ARCHIVE_TABLES or
                                    rel.startswith("phenotype/"))

    def sources(self, args=None):
        """The archives on s3://fcp-indi, the table of the INDI page."""
        return sources(self.collection)

    def roast_options(self, args):
        """The collection that the roaster roasts."""
        return {"collection": self.collection.site}

    def describe(self, command):
        """Help of roast."""
        if command == "roast":
            return (
                f"Convert the archive of {self.title} to BIDS.\n\n"
                "Images are copied as they are, their file names and "
                "sidecars repaired (`run_1` and entity order; misspelt "
                "keys, `TaskName`). `participants.tsv` (species, sex, age, "
                "weight) comes from the table of the INDI page in "
                "`sourcedata/phenotype/`, else from the copy shipped with "
                "brainspresso; it lists the subjects whose folder is on "
                "disk (all of them are in the pristine copy, "
                "`.brainspresso/orig/`)."
            )
        return super().describe(command)

    def roast(self, layout, args):
        """
        Roast, then print the notes of the roast and check `--sub`.

        The notes (`roaster.Note`: tables missing or changed, members
        skipped) are logged while the display hides the console log:
        they are printed again once it is closed. A `--sub` that no
        archive holds (nothing on disk, no shard saw it) is an error.
        """
        notes = _Notes()
        logger = logging.getLogger("brainspresso.datasets.indi.prime")
        logger.addHandler(notes)
        try:
            report = super().roast(layout, args)
        finally:
            logger.removeHandler(notes)
        if notes.messages:
            print(f"Notes ({len(notes.messages)}):")
            for message in notes.messages:
                print(f"  * {message}")
        check_selected_subjects(
            Selection(sub=self.labels(args.subjects.sub)), (),
            found=self.roasted_subjects(layout),
            place=f"the archives of {self.name}")
        return report

    def roasted_subjects(self, layout) -> set[str]:
        """Subjects seen by the archive shards, or on disk."""
        raw = Path(layout.raw)
        found = {p.name[4:] for p in raw.glob("sub-*")} if raw.is_dir() \
            else set()
        for task, record in read_task_states(layout.state).items():
            if task.startswith("roast/raw/"):
                found |= set((record.get("seen") or {}).get("sub") or ())
        return found

    def info(self, layout=None, args=None):
        """What the collection is (licence, species, archives), then keys."""
        super().info(layout, args)
        c = self.collection
        print(f"  species: {c.species}")
        if c.sample:
            print(f"  sample: {c.sample}")
        print(f"  license: {c.licence}")
        print(f"  access: {c.access}" + (" (a password from INDI, after a "
                                         "data use agreement)"
                                         if c.access == "encrypted" else ""))
        if c.kind != "raw":
            print(f"  kind: {c.kind}")
        print(f"  archives: {', '.join(c.archives)}")
        print("  participants: " + (
            "the archive's own table" if c.participants == "archive"
            else ", ".join(p.url for p in c.phenotypes)
            or "table shipped with brainspresso (the prime-data extra)"))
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
