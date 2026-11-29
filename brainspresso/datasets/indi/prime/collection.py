"""
A PRIME-DE collection: what one dataset `bx prime-<site>` is made of.

A `Collection` is data only: where its archives are (keys of
`s3://fcp-indi/data/Projects/INDI/PRIME/`), what it is (title, species,
licence, investigators, citations), how its archive members map to
BIDS paths (the wrapper folder, rename rules), and how its participants
table is read (the column map of its INDI page table, `Phenotype`).
Every collection is served by one dataset class (`dataset.PrimeDataset`)
and one roaster (`roaster.roast_prime`); the declarations are in
`collections.py`, the sidecar templates a collection ships in
`templates/<site>/`, its curated participants (and sessions) table in
the brainspresso-prime-data package (`prime-data` extra, `data_tables`).

```python
ECNU = Collection(
    site="ecnu", title="East China Normal University (Kwok)",
    page="ecnu.html", archives=("ecnu.tar.gz",), wrapper="site-ecnu",
    species="Macaca mulatta", licence="CC-BY-NC-SA-4.0",
    keys=("T1w", "T2w", "bold", "dwi"), ...)
ECNU.remap(("site-ecnu", "sub-032209", "ses-001", "anat",
            "sub-032209_ses-001_run-1_T1w.nii.gz"))
# "sub-032209/ses-001/anat/sub-032209_ses-001_run-1_T1w.nii.gz"
```
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Mapping

from brainspresso.bids.keys import KeyAliases
from brainspresso.bids.layout import BIDS_VERSION
from brainspresso.bids.repair import (
    ENTITY_ORDER,
    reorder_entities,
    repair_name,
)

__all__ = [
    "ACCESS", "BUCKET_PREFIX", "Citation", "Collection", "DERIVATIVES",
    "Derivative", "FILES",
    "INDI_PAGES", "JUNK", "KINDS", "LABEL", "LEVELS", "LICENCES",
    "PARTICIPANTS", "PRIME_DE", "Phenotype", "SUFFIX_KEYS", "TEMPLATES",
    "UNITS", "DATA_EXTRA", "DATA_INSTALL", "DATA_PACKAGE", "DATA_VERSION",
    "data_tables", "data_version", "missing_table",
]

#: Folder of the collections in `s3://fcp-indi/data/Projects/`
BUCKET_PREFIX = "INDI/PRIME"
#: Pages of the collections on the INDI website
INDI_PAGES = "https://fcon_1000.projects.nitrc.org/indi/PRIME"
#: Tables of the INDI pages (`<INDI_PAGES>/files/<name>.csv`)
FILES = f"{INDI_PAGES}/files"
#: Templates of the collections (`templates/<site>/`)
TEMPLATES = Path(__file__).parent / "templates"

#: Members that are never data (macOS metadata)
JUNK = frozenset({".DS_Store", "__MACOSX", "Thumbs.db"})

#: BIDS keys of the roast -> their predicate (`bids.keys.KeyAliases`);
#: a collection may declare more (`Collection.extra_keys`)
SUFFIX_KEYS: Mapping[str, dict] = {
    "T1w": {"datatype": ["anat"], "suffix": ["T1w"]},
    "T2w": {"datatype": ["anat"], "suffix": ["T2w"]},
    "FLAIR": {"datatype": ["anat"], "suffix": ["FLAIR"]},
    "PDw": {"datatype": ["anat"], "suffix": ["PDw"]},
    "T2star": {"datatype": ["anat"], "suffix": ["T2starw", "T2star"]},
    "MP2RAGE": {"datatype": ["anat"], "suffix": ["MP2RAGE", "UNIT1"]},
    "bold": {"datatype": ["func"], "suffix": ["bold"]},
    "dwi": {"datatype": ["dwi"], "suffix": ["dwi"]},
    "fmap": {"datatype": ["fmap"]},
}

#: Values of `Collection.access` and `Collection.kind`
ACCESS = ("public", "encrypted")
KINDS = ("raw", "derivative")
#: Values of `Collection.participants`
PARTICIPANTS = ("page", "archive")
#: Values of `Phenotype.level`
LEVELS = ("participants", "sessions")
#: Units of `Phenotype.units` -> factor to the standard unit (years, kg)
UNITS = {
    "age": {"years": 1.0, "months": 1 / 12, "weeks": 7 / 365.25,
            "days": 1 / 365.25},
    "weight": {"kg": 1.0, "g": 0.001, "lb": 0.45359237},
}
#: An SPDX identifier (or a `LicenseRef-<name>` of a custom licence)
_SPDX = re.compile(r"(LicenseRef-)?[A-Za-z0-9][A-Za-z0-9.+-]*")
#: A BIDS label
LABEL = re.compile(r"[A-Za-z0-9]+")
#: Key of the derivatives of a collection's archives (`Derivative`)
DERIVATIVES = "derivatives"
#: A folder name of a derivative dataset
_FOLDER = re.compile(r"[A-Za-z0-9][A-Za-z0-9._@-]*")
#: A subject entity in a path (`sub-<label>`, in a folder or a file name)
_SUBJECT = re.compile(r"(?<![A-Za-z0-9])sub-([A-Za-z0-9]+)")
#: A BIDS URI (`bids:<dataset>:<path>`)
_URI = re.compile(r"bids:([^:]*):(.*)")

#: SPDX licence -> (short name, URL, terms of the INDI page)
LICENCES: Mapping[str, tuple[str, str, str]] = {
    "CC-BY-NC-SA-4.0": (
        "CC BY-NC-SA 4.0",
        "https://creativecommons.org/licenses/by-nc-sa/4.0/",
        "Creative Commons Attribution-NonCommercial-ShareAlike 4.0: the "
        "standard INDI data sharing policy, which prohibits the use of "
        "the data for commercial purposes",
    ),
    "CC-BY-4.0": (
        "CC BY 4.0",
        "https://creativecommons.org/licenses/by/4.0/",
        "Creative Commons Attribution 4.0",
    ),
}


#: pip extra that installs the bundled tables (`brainspresso_prime_data`)
DATA_EXTRA = "prime-data"
#: How to install them
DATA_INSTALL = ('pip install "brainspresso[prime-data]" (from a checkout: '
                'pip install ./packages/brainspresso-prime-data)')
#: What they are, in messages and help
DATA_PACKAGE = f"the brainspresso-prime-data package (`{DATA_EXTRA}` extra)"
#: Version of the data package with a table for every declared collection
#: (that of the `prime-data` extra, `setup.cfg`)
DATA_VERSION = "0.4.0"


def data_version() -> str | None:
    """Version of the installed data package (None: not installed)."""
    if data_tables() is None:
        return None
    import brainspresso_prime_data  # noqa: PLC0415 (optional data)
    # (0.1.0 had no `__version__`)
    return getattr(brainspresso_prime_data, "__version__", "0.1.0")


def missing_table(site: str, name: str = "participants") -> str:
    """
    Why a bundled table is missing, and what to do (`page_tables` notes).

    Parameters
    ----------
    site : str
        The collection
    name : str
        The table (`participants`, `sessions`)

    Returns
    -------
    str
        "install it" without the data package; "upgrade it" when the
        package installed has no such table
    """
    version = data_version()
    if version is None:
        return (f"no {name} table from {DATA_PACKAGE} (install it with: "
                f"{DATA_INSTALL})")
    older = _version(version) < _version(DATA_VERSION)
    return (f"brainspresso-prime-data {version} has no {name} table for "
            f"{site}: upgrade it"
            + (f" (brainspresso needs {DATA_VERSION} or later)" if older
               else "")
            + f" with: {DATA_INSTALL}")


def _version(text: str) -> tuple[int, ...]:
    """A version as numbers (`0.2.0` -> (0, 2, 0); others parts 0)."""
    return tuple(int(p) if p.isdigit() else 0 for p in text.split(".")[:3])


def data_tables() -> Path | None:
    """
    Folder of the bundled tables (the `brainspresso_prime_data` package).

    The curated tables are under the licence of their collections
    (CC BY-NC-SA 4.0), not under that of brainspresso: they are a
    package of their own, the `prime-data` extra.

    Returns
    -------
    Path | None
        `brainspresso_prime_data/tables/`; None if it is not installed
    """
    try:
        import brainspresso_prime_data  # noqa: PLC0415 (optional data)
    except ImportError:
        return None
    return Path(str(brainspresso_prime_data.TABLES))


@dataclass(frozen=True)
class Citation:
    """
    A publication to cite.

    Parameters
    ----------
    text : str
        The reference ("Authors. Title. Journal volume(issue):pages,
        year.")
    doi : str
        Its DOI (without `https://doi.org/`)
    """

    text: str
    doi: str = ""

    @property
    def url(self) -> str:
        """`https://doi.org/<doi>` ("" without a DOI)."""
        return f"https://doi.org/{self.doi}" if self.doi else ""


#: The PRIME-DE data descriptor (asked for by every collection page)
PRIME_DE = Citation(
    "Milham MP, Ai L, Koo B, Xu T, Amiez C, Balezeau F, et al. An Open "
    "Resource for Non-human Primate Imaging. Neuron 100(1):61-74.e2, 2018.",
    "10.1016/j.neuron.2018.08.039",
)


@dataclass(frozen=True)
class Phenotype:
    """
    A table of an INDI page (a CSV file) and how to read it.

    Parameters
    ----------
    file : str
        Its name in `FILES` (`ecnu-kwok.csv`); saved by harvest in
        `sourcedata/phenotype/`
    sha256 : str
        Digest of the file the map was written for (a changed file is
        read if the map still reads it, with a warning)
    id : str
        Column of the subject identifiers (numbers: zero-padded to the
        width of the collection)
    level : {"participants", "sessions"}
        A row per subject (`participants.tsv`), or per session
        (`sub-<label>/sub-<label>_sessions.tsv`, its `session` column)
    session : str
        Column of the session labels (`level="sessions"`; numbers
        zero-padded to `Collection.session_width`)
    columns : dict[str, str]
        Standard column (`species`, `sex`, `age`, `weight`; see
        `phenotype.STANDARD`) -> its column in the file
    extra : dict[str, tuple[str, str]]
        Other columns: output column -> (its column in the file,
        description), kept as they are
    values : dict[str, dict[str, str]]
        Value aliases of output columns: column -> {value in the file
        (any case and spacing) -> value}, applied first
        (`{"species": {"Macaca mulatta (Rhesus)": "Macaca mulatta"}}`)
    units : dict[str, str]
        Units of `age` and `weight` in the file (`UNITS`; default years
        and kg), converted
    dob : str
        Column of the dates of birth: `age` is computed from it and
        `scan_date` (instead of a column of ages)
    scan_date : str
        Column of the scan dates, or the date of every scan (ISO)
    date_formats : tuple[str]
        Formats of the dates (`datetime.strptime`), tried in order
    curated : bool
        The file is fetched (provenance), never parsed: the bundled
        table is the one used, without a warning (a table that no map
        can read: transposed, ranges...)
    """

    file: str
    sha256: str
    id: str
    level: str = "participants"
    session: str = ""
    columns: Mapping[str, str] = field(default_factory=dict)
    extra: Mapping[str, tuple[str, str]] = field(default_factory=dict)
    values: Mapping[str, Mapping[str, str]] = field(default_factory=dict)
    units: Mapping[str, str] = field(default_factory=dict)
    dob: str = ""
    scan_date: str = ""
    date_formats: tuple[str, ...] = ("%Y-%m-%d", "%m/%d/%Y", "%m/%d/%y")
    curated: bool = False

    def __post_init__(self):
        """Check the declaration."""
        if self.level not in LEVELS:
            raise ValueError(f"{self.file}: level {self.level!r} is not one "
                             f"of {LEVELS}")
        if self.level == "sessions" and not self.session:
            raise ValueError(f"{self.file}: a table per session needs its "
                             f"`session` column")
        for column, unit in self.units.items():
            if unit not in UNITS.get(column, {}):
                raise ValueError(f"{self.file}: unknown unit {unit!r} of "
                                 f"{column!r}")
        if self.dob and ("age" in self.columns or not self.scan_date):
            raise ValueError(f"{self.file}: `dob` needs `scan_date`, "
                             f"instead of an age column")

    @property
    def url(self) -> str:
        """URL of the file."""
        return f"{FILES}/{self.file}"


@dataclass(frozen=True)
class Derivative:
    """
    A derivative dataset in a collection's archives (`derivatives/<folder>/`).

    Roasted with the key `derivatives` (off by default) into
    `derivatives/<name>/` of the dataset: its members copied as they are,
    after its rename rules; its sidecars completed (`fields`, the
    `SpatialReference` of non-standard spaces: `Collection.spaces`) and
    their `bids:` URIs pointed at the renamed files; a curated
    `dataset_description.json`, `README` and `.bidsignore` (members that
    no BIDS rule describes, or whose REQUIRED metadata no source gives).

    Parameters
    ----------
    folder : str
        Its folder below `derivatives/` in the archives (`versaflow`)
    title : str
        What it is (its description's `Name`, after the collection's)
    name : str
        Its folder below `derivatives/` in the dataset (default: `folder`)
    link : str
        Its name in the `DatasetLinks` of the archive's descriptions
        (`bids:<link>:<path>` URIs become `bids:<name>:<path>`); default:
        `name`
    generated_by : tuple[dict]
        `GeneratedBy` of its description
    renames : tuple[tuple[str, str]]
        `(pattern, replacement)` regular expressions applied in order to
        the path of each member below its folder (`bids:` URIs to its
        files too)
    fields : tuple[tuple[str, dict]]
        `(pattern, fields)`: fields added to the sidecar of each file
        whose path (renamed) matches the pattern (`re.search`), where the
        sidecar has none of them
    bidsignore : tuple[str]
        Its `.bidsignore` patterns
    summary : str
        What it holds (its README)
    """

    folder: str
    title: str
    name: str = ""
    link: str = ""
    generated_by: tuple[Mapping, ...] = ()
    renames: tuple[tuple[str, str], ...] = ()
    fields: tuple[tuple[str, Mapping], ...] = ()
    bidsignore: tuple[str, ...] = ()
    summary: str = ""

    def __post_init__(self):
        """Check the declaration."""
        for value in (self.folder, self.output, self.dataset_link):
            if not _FOLDER.fullmatch(value) or ":" in value:
                raise ValueError(f"derivative {self.folder!r}: {value!r} is "
                                 f"not a folder name")
        for pattern, _ in (*self.renames, *self.fields):
            re.compile(pattern)

    @property
    def output(self) -> str:
        """Its folder below `derivatives/` in the dataset."""
        return self.name or self.folder

    @property
    def dataset_link(self) -> str:
        """Its name in the `DatasetLinks` of the archive."""
        return self.link or self.output

    def rename(self, rel: str) -> str:
        """The path of one of its members (below its folder), renamed."""
        for pattern, replacement in self.renames:
            rel = re.sub(pattern, replacement, rel)
        return rel

    def extra_fields(self, rel: str) -> dict:
        """The `fields` of a file (its path, renamed)."""
        out: dict = {}
        for pattern, values in self.fields:
            if re.search(pattern, rel):
                out.update(values)
        return out


@dataclass(frozen=True)
class Collection:
    """
    A PRIME-DE collection (one dataset, `bx prime-<site>`).

    Parameters
    ----------
    site : str
        Name of the collection: its S3 archive name, lower case
        (`ecnu`); the dataset is `prime-<site>`, its folder
        `PRIME-DE/<site>/`, its templates `templates/<site>/`
    title : str
        Title of its INDI page ("East China Normal University (Kwok)")
    page : str
        Its INDI page, in `INDI_PAGES` (`ecnu.html`)
    archives : tuple[str]
        Its archives: keys under `s3://fcp-indi/data/Projects/INDI/PRIME/`
        (several for a collection in parts), downloaded whole, saved in
        `sourcedata/` under the same path
    species : str | tuple[str]
        Species of its subjects (NCBI binomial), unless its table says;
        several for a mixed-species collection (`mixed`): a subject that
        no table gives a species then has `n/a`
    licence : str
        SPDX identifier of its licence (`LICENCES`; another one, or a
        `LicenseRef-<name>` of a custom agreement, needs `licence_name`)
    keys : tuple[str]
        BIDS keys of its images (`SUFFIX_KEYS`, `extra_keys`)
    extra_keys : dict[str, dict]
        Keys of its own: name -> predicate (`bids.keys.KeyAliases`)
    licence_name, licence_url, licence_terms : str
        Short name, URL and terms of a licence not in `LICENCES`
    access : {"public", "encrypted"}
        Its archives on the bucket are public, or encrypted (a password
        from INDI, after a data use agreement)
    kind : {"raw", "derivative"}
        Its archives hold raw data, or derivatives only
    summary : str
        What it holds (from its INDI page)
    wrapper : str | None
        Folder that wraps the BIDS tree in its archives (`site-ecnu`);
        None: the tree is at the root of the archives
    width : int | None
        Digits of its subject labels (`sub-032209`: 6); None: labels
        that are not numbers (`sub-m01`), taken verbatim (a number given
        to `--sub` is an error)
    session_width : int
        Digits of its session labels (`ses-001`: 3)
    sample : str
        Its sample (size, ages, weights, sexes; from its INDI page)
    scanner : str
        Its scanner
    investigators : tuple[str]
        Investigators (the `Authors` of its description)
    acknowledgements : str
        Acknowledgements of its INDI page
    funding : tuple[str]
        Funding of its INDI page
    ethics : tuple[str]
        Ethics approvals of its INDI page
    citations : tuple[Citation]
        Its own publications (the PRIME-DE descriptor is always cited)
    aliases : tuple[str]
        Other names of the collection (its INDI page name, `ecnu2`)
    renames : tuple[tuple[str, str]]
        Rename rules (the escape hatch): `(pattern, replacement)` regular
        expressions applied in order to the BIDS path of each member
        (after the wrapper is stripped, before the named rules)
    drop_entities : tuple[str]
        Entities removed from every name (`qcq`)
    entity_map : dict[str, str]
        Entities renamed in every name (`{"desc": "acq"}`)
    default_task : str | None
        Task entity of the `func` files that have none (`rest`)
    phenotypes : tuple[Phenotype]
        Its INDI page tables (none: the curated `<site>/participants.tsv`
        of the brainspresso-prime-data package, `prime-data` extra, is
        used)
    participants : {"page", "archive"}
        Where the participants table comes from: the page tables (else
        the bundled table), or the archive's own top-level
        `participants.tsv` (and `phenotype/`), which then win
    sidecars : tuple[str]
        Sidecar templates of `templates/<site>/`, written as top-level
        sidecars of the raw dataset (BIDS inheritance: the sidecars of
        the archive win; values that the roaster would add, `TaskName`
        or the header's `RepetitionTime`, are not added where a template
        gives them)
    harvest_subjects : bool
        Harvest takes `--sub` even without bundled archive indexes (it
        does with them: `Dataset.harvest_takes_subjects`, and skips the
        archives that hold no selected subject)
    defaults : dict[str, str]
        Values of standard columns (`sex`, `age`, `weight`) for every
        subject whose table gives none ("all male" on the page: `{"sex":
        "M"}`)
    column_notes : dict[str, str]
        Notes appended to the descriptions of columns in
        `participants.json` (where a value comes from)
    label_species : str
        A regular expression of the subject labels of the archives that
        hold a species (`032224PanTroglodytesTroglodytes`), with the
        groups `label` (the BIDS label: `032224`) and `species` (the
        species in CamelCase: *Pan troglodytes troglodytes*); "" if they
        do not. Subjects whose label matches are written with the BIDS
        label, their species in `participants.tsv` (`split_label`); one
        whose BIDS label another subject of the archive already has keeps
        the archive's label (the roaster, with a note)
    derivatives : tuple[Derivative]
        The derivative datasets of its archives (`derivatives/<folder>/`,
        the key `derivatives`, off by default)
    spaces : dict[str, str]
        Non-standard spaces of its derivatives (`space-<label>`) -> their
        `SpatialReference` (a URL, or a BIDS URI; `{sub}` is the subject
        label of the file), added to the sidecars that have none (BIDS
        requires it of a space that is not a standard template)
    """

    site: str
    title: str
    page: str
    archives: tuple[str, ...]
    species: str | tuple[str, ...]
    licence: str
    keys: tuple[str, ...]
    extra_keys: Mapping[str, dict] = field(default_factory=dict)
    licence_name: str = ""
    licence_url: str = ""
    licence_terms: str = ""
    access: str = "public"
    kind: str = "raw"
    summary: str = ""
    wrapper: str | None = None
    width: int | None = 6
    session_width: int = 3
    sample: str = ""
    scanner: str = ""
    investigators: tuple[str, ...] = ()
    acknowledgements: str = ""
    funding: tuple[str, ...] = ()
    ethics: tuple[str, ...] = ()
    citations: tuple[Citation, ...] = ()
    aliases: tuple[str, ...] = ()
    renames: tuple[tuple[str, str], ...] = ()
    drop_entities: tuple[str, ...] = ()
    entity_map: Mapping[str, str] = field(default_factory=dict)
    default_task: str | None = None
    phenotypes: tuple[Phenotype, ...] = ()
    participants: str = "page"
    sidecars: tuple[str, ...] = ()
    harvest_subjects: bool = False
    defaults: Mapping[str, str] = field(default_factory=dict)
    column_notes: Mapping[str, str] = field(default_factory=dict)
    label_species: str = ""
    derivatives: tuple[Derivative, ...] = ()
    spaces: Mapping[str, str] = field(default_factory=dict)

    def __post_init__(self):
        """Check the declaration."""
        def check(ok, message):
            if not ok:
                raise ValueError(f"{self.site}: {message}")

        check(self.archives, "no archive")
        check(self.species_names and len(set(self.species_names)) ==
              len(self.species_names), "species: none, or twice")
        unknown = set(self.keys) - set(self.predicates)
        check(not unknown, f"unknown keys {sorted(unknown)}")
        check(_SPDX.fullmatch(self.licence),
              f"licence {self.licence!r} is not an SPDX identifier")
        check(self.licence in LICENCES or self.licence_name,
              f"licence {self.licence!r} is not in LICENCES: give its "
              f"licence_name (and licence_url, licence_terms)")
        check(self.access in ACCESS, f"access {self.access!r} is not one "
              f"of {ACCESS}")
        check(self.kind in KINDS, f"kind {self.kind!r} is not one of "
              f"{KINDS}")
        check(self.participants in PARTICIPANTS, f"participants "
              f"{self.participants!r} is not one of {PARTICIPANTS}")
        known = set(ENTITY_ORDER)
        check(not set(self.drop_entities) - known,
              f"unknown entities {sorted(set(self.drop_entities) - known)}")
        check(not (set(self.entity_map) | set(self.entity_map.values()))
              - known, "entity_map names unknown entities")
        check(self.default_task is None or LABEL.fullmatch(
            self.default_task), "default_task is not a label")
        for name in self.sidecars:
            check((self.templates / name).is_file(),
                  f"sidecar template {self.templates / name} not found")
        unknown = set(self.defaults) - {"sex", "age", "weight"}
        check(not unknown, f"defaults of unknown columns {sorted(unknown)}")
        if self.label_species:
            groups = re.compile(self.label_species).groupindex
            check({"label", "species"} <= set(groups),
                  "label_species has no `label` or `species` group")
        # (each name of a derivative, its folder in the archive, its
        # output folder, its name in the archive's links, names it alone;
        # `raw` is the raw dataset)
        owners: dict[str, int] = {}
        for i, d in enumerate(self.derivatives):
            for value in {d.folder, d.output, d.dataset_link}:
                check(owners.setdefault(value, i) == i and value != "raw",
                      f"two derivatives of one name ({value!r}), or a "
                      f"derivative named `raw`")
        check(all(LABEL.fullmatch(s) for s in self.spaces),
              "spaces: a label that is not a BIDS label")

    # ------------------------------------------------------------------
    #   Names
    # ------------------------------------------------------------------
    @property
    def name(self) -> str:
        """Name of its dataset (`prime-<site>`)."""
        return f"prime-{self.site}"

    @property
    def folder(self) -> str:
        """Folder of its dataset (`PRIME-DE/<site>`)."""
        return f"PRIME-DE/{self.site}"

    @property
    def species_names(self) -> tuple[str, ...]:
        """Its species (one, or several for a mixed collection)."""
        return (self.species,) if isinstance(self.species, str) \
            else tuple(self.species)

    @property
    def mixed(self) -> bool:
        """Whether its subjects are of several species."""
        return len(self.species_names) > 1

    @property
    def default_species(self) -> str:
        """Species of a subject that no table gives one (`n/a` if mixed)."""
        return "n/a" if self.mixed else self.species_names[0]

    @property
    def parts_folder(self) -> str | None:
        """
        The folder of its parts: several archives that all are in one
        folder of the bucket (`UWMadison`); None otherwise.
        """
        folders = {a.rpartition("/")[0] for a in self.archives}
        if len(self.archives) < 2 or len(folders) != 1:
            return None
        return folders.pop() or None

    def archive_summary(self) -> str:
        """
        Its archives in a line: all of them, or the number of parts, the
        first and the last (`parts_folder`).
        """
        if self.parts_folder:
            return (f"{len(self.archives)} parts, {self.archives[0]} to "
                    f"{self.archives[-1]}")
        return ", ".join(self.archives)

    @property
    def url(self) -> str:
        """Its INDI page."""
        return f"{INDI_PAGES}/{self.page}"

    @property
    def templates(self) -> Path:
        """Its templates (`templates/<site>/`)."""
        return TEMPLATES / self.site

    @property
    def fallback(self) -> Path | None:
        """Its bundled participants table (None: no data package)."""
        tables = data_tables()
        return None if tables is None else \
            tables / self.site / "participants.tsv"

    @property
    def sessions_fallback(self) -> Path | None:
        """Its bundled sessions table (None: no data package)."""
        tables = data_tables()
        return None if tables is None else tables / self.site / "sessions.tsv"

    @property
    def predicates(self) -> dict[str, dict]:
        """Predicates of the keys it may declare (`SUFFIX_KEYS`, its own)."""
        return {**SUFFIX_KEYS, **self.extra_keys}

    def key_aliases(self) -> KeyAliases:
        """Keys of its roast: `meta`, its BIDS keys (and `derivatives`)."""
        predicates = self.predicates
        extra = {DERIVATIVES} if self.derivatives else set()
        return KeyAliases({"meta", *self.keys, *extra},
                          bids={k: predicates[k] for k in self.keys})

    def licence_info(self) -> tuple[str, str, str]:
        """(short name, URL, terms) of its licence."""
        if self.licence_name:
            return self.licence_name, self.licence_url, self.licence_terms
        return LICENCES[self.licence]

    def page_tables(self, level: str = "participants") -> list[Phenotype]:
        """Its page tables of a level."""
        return [p for p in self.phenotypes if p.level == level]

    # ------------------------------------------------------------------
    #   Archive members
    # ------------------------------------------------------------------
    def remap(self, parts: tuple[str, ...], relabel: bool = True,
              labels: Mapping[str, tuple[str, str | None]] | None = None
              ) -> str | None:
        """
        BIDS path of an archive member.

        Parameters
        ----------
        parts : tuple[str]
            Normalised parts of its name (`utils.archive.member_parts`)
        relabel : bool
            Subject labels that hold a species (`label_species`) take
            their BIDS label (False: kept as they are)
        labels : dict[str, (str, str | None)], optional
            The labels of the whole archive (`labels`: collisions
            resolved); without it, each label is split alone
            (`split_label`), which is right only where no two subjects
            of the archive have one BIDS label

        Returns
        -------
        str | None
            Its path in the raw dataset: the wrapper stripped, the
            subject labels (`label_species`), the rename rules then
            `bids.repair.repair_name` applied; None for junk (`._*`,
            `JUNK`) and members outside the wrapper. Top-level files are
            returned too (the roaster does not copy them).
        """
        parts = self.unwrap(parts)
        if parts is None:
            return None
        path = "/".join(parts)
        if relabel:
            path = self.relabel(path, labels)
        for pattern, replacement in self.renames:
            path = re.sub(pattern, replacement, path)
        return self.rename(repair_name(path))

    def unwrap(self, parts: tuple[str, ...]) -> tuple[str, ...] | None:
        """
        The parts of a member below the wrapper (None: junk, outside).

        Parameters
        ----------
        parts : tuple[str]
            Normalised parts of its name

        Returns
        -------
        tuple[str] | None
            None for junk (`._*`, `JUNK`: macOS metadata) and members
            outside the wrapper
        """
        if not parts or any(p in JUNK or p.startswith("._") for p in parts):
            return None
        if self.wrapper is not None:
            if parts[0] != self.wrapper or len(parts) < 2:
                return None
            parts = parts[1:]
        return tuple(parts)

    def rename(self, path: str) -> str:
        """
        Apply the named rules to a BIDS path (then the entity order).

        `drop_entities`, `entity_map`, then `default_task` (a `func` file
        without a task entity takes it).

        Parameters
        ----------
        path : str
            A path of the raw dataset

        Returns
        -------
        str
        """
        if not (self.drop_entities or self.entity_map or self.default_task):
            return path
        folder, _, name = path.rpartition("/")
        stem, dot, ext = name.partition(".")
        tokens = stem.split("_")
        if len(tokens) < 2 or "-" in tokens[-1]:
            return path
        pairs = [t.split("-", 1) for t in tokens[:-1]]
        if any(len(p) != 2 for p in pairs):
            return path
        pairs = [[self.entity_map.get(k, k), v] for k, v in pairs
                 if k not in self.drop_entities]
        datatype = folder.rsplit("/", 1)[-1] if folder else ""
        if self.default_task and datatype == "func" and \
                not any(k == "task" for k, _ in pairs):
            pairs.append(["task", self.default_task])
        name = "_".join(["-".join(p) for p in pairs] + [tokens[-1]]) + dot \
            + ext
        return reorder_entities(f"{folder}/{name}" if folder else name)

    def subject_of(self, parts: tuple[str, ...],
                   labels: Mapping[str, tuple[str, str | None]] | None
                   = None) -> str | None:
        """
        Subject of an archive member (archive indexes, the roaster).

        Members of its derivatives (`derivatives/<folder>/sub-<label>/`)
        are of that subject.

        Parameters
        ----------
        parts : tuple[str]
            Normalised parts of its name
        labels : dict, optional
            The labels of its archive (`labels`)

        Returns
        -------
        str | None
            Its label (without `sub-`); None for a file of no subject
        """
        found = self.remap_derivative(parts)
        path = self.relabel(found[1], labels) if found is not None else \
            self.remap(parts, labels=labels)
        if path is None or "/" not in path:
            return None
        first = path.split("/", 1)[0]
        if not first.startswith("sub-") or not LABEL.fullmatch(first[4:]):
            return None
        return first[4:]

    def archive_label(self, parts: tuple[str, ...]) -> str | None:
        """
        Subject label of a member as the archive writes it (its folder).

        ```python
        UTRECHT.archive_label(("site-utrecht",
                               "sub-032224PanTroglodytesTroglodytes", ...))
        # "032224PanTroglodytesTroglodytes"
        ```
        """
        parts = self.unwrap(parts)
        if not parts or len(parts) < 2 or not parts[0].startswith("sub-"):
            return None
        label = parts[0][4:]
        return label if LABEL.fullmatch(label) else None

    def labels(self, names: Iterable) -> dict[str, tuple[str, str | None]]:
        """
        The BIDS labels of the subjects of an archive, unique.

        Computed once from the whole listing of the archive, so that the
        roaster, the archive indexes, the bundled table and the docs
        agree. A label that holds no species (`split_label`) keeps
        itself; then, in sorted order, a label that holds one takes its
        BIDS label unless that label is taken (by a label of the archive,
        or by an earlier one): it then keeps the archive's label, which
        no other subject can have (each folder of the archive is one).

        ```python
        UTRECHT.labels(["site-utrecht/sub-032224PanPaniscus/x.nii",
                        "site-utrecht/sub-032224/x.nii"])
        # {"032224": ("032224", None),
        #  "032224PanPaniscus": ("032224PanPaniscus", "Pan paniscus")}
        ```

        Parameters
        ----------
        names : iterable of str | tuple[str]
            Names of the members of the archive (or their parts)

        Returns
        -------
        dict[str, (str, str | None)]
            Archive label -> (BIDS label, species or None)
        """
        found: dict[str, tuple[str, str | None]] = {}
        for name in names:
            parts = tuple(name.split("/")) if isinstance(name, str) \
                else tuple(name or ())
            label = self.archive_label(parts)
            if label is None:
                found_drv = self.remap_derivative(parts)
                first = found_drv[1].split("/", 1)[0] if found_drv else ""
                label = first[4:] if first.startswith("sub-") and \
                    LABEL.fullmatch(first[4:]) and "/" in found_drv[1] \
                    else None
            if label is not None and label not in found:
                found[label] = self.split_label(label)
        taken = set(found)          # (every label of the archive)
        out = {label: split for label, split in found.items()
               if split[0] == label}
        for label in sorted(found):
            bids, species = found[label]
            if label in out:
                continue
            if bids in taken:
                bids = label        # (unique: no other folder has it)
            taken.add(bids)
            out[label] = (bids, species)
        return out

    def relabel(self, path: str | None,
                labels: Mapping[str, tuple[str, str | None]] | None = None
                ) -> str | None:
        """
        A path (or a text) with the BIDS labels of its subjects.

        Each `sub-<label>` takes its BIDS label (`labels`, else
        `split_label`); as it is without `label_species`.
        """
        if path is None or not self.label_species:
            return path

        def bids(found):
            label = found[1]
            if labels is not None and label in labels:
                return f"sub-{labels[label][0]}"
            return f"sub-{self.split_label(label)[0]}"
        return _SUBJECT.sub(bids, path)

    def split_label(self, label: str) -> tuple[str, str | None]:
        """
        BIDS label and species of a subject label of the archive.

        ```python
        UTRECHT.split_label("032224PanTroglodytesTroglodytes")
        # ("032224", "Pan troglodytes troglodytes")
        ECNU.split_label("032209")      # ("032209", None)
        ```

        Parameters
        ----------
        label : str
            A label of the archive (without `sub-`)

        Returns
        -------
        label : str
            The BIDS label (`label_species`: its `label` group; else the
            label as it is)
        species : str | None
            The species of its `species` group: CamelCase words, the
            first capitalised, the others lower case, in the spelling of
            the declared species when it is one of them (any case);
            None if the label holds none
        """
        if not self.label_species:
            return label, None
        found = re.fullmatch(self.label_species, label)
        if found is None or not LABEL.fullmatch(found["label"] or ""):
            return label, None
        words = re.findall(r"[A-Z][a-z]*|[a-z]+", found["species"] or "")
        if not words:
            return found["label"], None
        name = " ".join([words[0].capitalize(),
                         *(w.lower() for w in words[1:])])
        known = {s.casefold(): s for s in self.species_names}
        return found["label"], known.get(name.casefold(), name)

    # ------------------------------------------------------------------
    #   Derivatives
    # ------------------------------------------------------------------
    def remap_derivative(self, parts: tuple[str, ...]
                         ) -> tuple[Derivative, str] | None:
        """
        The derivative of a member, and its path in it (renamed).

        Parameters
        ----------
        parts : tuple[str]
            Normalised parts of its name

        Returns
        -------
        (Derivative, str) | None
            None for a member that is not below the folder of one of its
            `derivatives` (`derivatives/<folder>/<path>`)
        """
        parts = self.unwrap(parts)
        if not self.derivatives or not parts or len(parts) < 3 or \
                parts[0] != DERIVATIVES:
            return None
        for derivative in self.derivatives:
            if parts[1] == derivative.folder:
                return derivative, derivative.rename("/".join(parts[2:]))
        return None

    def derivative(self, link: str) -> Derivative | None:
        """
        The derivative of a name of the archive's `DatasetLinks` (its
        `link`, its name or its folder in the archive).
        """
        for derivative in self.derivatives:
            if link in (derivative.dataset_link, derivative.output,
                        derivative.folder):
                return derivative
        return None

    def rewrite_uri(self, value, here: Derivative | None = None,
                    labels: Mapping[str, tuple[str, str | None]] | None
                    = None):
        """
        A `bids:` URI of the archive, pointed at the renamed files.

        `bids:<link>:<path>` of a derivative of the collection (its name
        in the archive's `DatasetLinks`) becomes `bids:<name>:<renamed
        path>`; `bids::<path>` (the dataset of the sidecar) takes the
        renames of `here`, the derivative that holds it; the subject
        labels of every path take their BIDS label (`relabel`); other
        values (other datasets, lists, objects: each value) as they are.

        Parameters
        ----------
        value : str | list | dict
        here : Derivative, optional
            The derivative of the sidecar (None: the raw dataset)
        labels : dict, optional
            The labels of the archive (`labels`)
        """
        if isinstance(value, list):
            return [self.rewrite_uri(v, here, labels) for v in value]
        if isinstance(value, dict):
            return {k: self.rewrite_uri(v, here, labels)
                    for k, v in value.items()}
        if not isinstance(value, str):
            return value
        found = _URI.fullmatch(value)
        if not found:
            # (a path relative to the subject: `IntendedFor` of BIDS < 1.7)
            return self.relabel(value, labels)
        link, path = found[1], self.relabel(found[2], labels)
        derivative = here if link == "" else self.derivative(link)
        if derivative is None:
            return f"bids:{link}:{path}"
        name = "" if link == "" else derivative.output
        return f"bids:{name}:{derivative.rename(path)}"

    def spatial_reference(self, rel: str) -> str | None:
        """
        The `SpatialReference` of a derivative file (None: none known).

        Parameters
        ----------
        rel : str
            Its path in its derivative dataset

        Returns
        -------
        str | None
            That of its `space-<label>` in `spaces` (`{sub}`: its subject
            label; None if it has none)
        """
        name = rel.rsplit("/", 1)[-1].split(".", 1)[0]
        entities = dict(t.split("-", 1) for t in name.split("_") if "-" in t)
        reference = self.spaces.get(entities.get("space", ""))
        if reference is None:
            return None
        if "{sub}" in reference:
            if "sub" not in entities:
                return None
            return reference.replace("{sub}", entities["sub"])
        return reference

    def derivative_description(self, derivative: Derivative,
                               links: Mapping[str, str]) -> dict:
        """
        The `dataset_description.json` of a derivative.

        Parameters
        ----------
        derivative : Derivative
        links : dict[str, str]
            Its `DatasetLinks` (`raw`, the other derivatives: relative
            paths)
        """
        raw = self.description()
        out = {
            "Name": f"PRIME-DE: {self.title}: {derivative.title}",
            "BIDSVersion": BIDS_VERSION,
            "DatasetType": "derivative",
            "License": self.licence,
            "Authors": raw.get("Authors"),
            "HowToAcknowledge": raw.get("HowToAcknowledge"),
            "ReferencesAndLinks": raw.get("ReferencesAndLinks"),
            "GeneratedBy": [dict(g) for g in derivative.generated_by] + [{
                "Name": "brainspresso",
                "Description": (
                    f"Copied from derivatives/{derivative.folder}/ of the "
                    f"PRIME-DE archive (file names and sidecars repaired; "
                    f"see the README)"),
                "CodeURL": "https://github.com/balbasty/brainspresso",
            }],
            "DatasetLinks": dict(links),
        }
        return {k: v for k, v in out.items() if v}

    def derivative_readme(self, derivative: Derivative) -> str:
        """The `README` of a derivative."""
        short, url, terms = self.licence_info()
        lines = [f"# PRIME-DE: {self.title}: {derivative.title}", ""]
        if derivative.summary:
            lines += [derivative.summary, ""]
        lines += [
            f"Copied by brainspresso (`bx {self.name} roast --keys "
            f"{DERIVATIVES}`) from `derivatives/{derivative.folder}/` of "
            f"the archive{'s' if len(self.archives) > 1 else ''} of the "
            f"collection: files as they are"
            + (", after renames where the archive's names are not BIDS "
               "names and the new one is unambiguous" if derivative.renames
               else "")
            + "; sidecars completed (the `SpatialReference` of spaces "
              "that are not standard templates) and their `bids:` URIs "
              "pointed at the renamed files."
            + (" Files that no BIDS rule describes, or whose REQUIRED "
               "metadata no source gives, are listed in `.bidsignore`."
               if derivative.bidsignore else ""),
            "", "## Terms of use", "",
            f"License: {short}" + (f" ({url})" if url else "") + "."
            + (f" {terms}." if terms else ""),
            "", "See the README of the raw dataset for how to cite.",
        ]
        return "\n".join(lines) + "\n"

    # ------------------------------------------------------------------
    #   Top-level files
    # ------------------------------------------------------------------
    def references(self) -> list[Citation]:
        """What to cite: the PRIME-DE descriptor, then its own."""
        return [PRIME_DE, *self.citations]

    def description(self) -> dict:
        """
        Its `dataset_description.json` (licence, authors, citations).

        Returns
        -------
        dict
            Empty fields left out
        """
        how = " ".join(
            f"{c.text.rstrip('.')}{f' ({c.url})' if c.url else ''}."
            for c in self.references())
        how = (f"Cite the PRIME-DE data descriptor and the publications of "
               f"the collection: {how} Acknowledge the contributing site "
               f"as its INDI page asks ({self.url}).") if self.citations \
            else (f"Cite the PRIME-DE data descriptor: {how} Acknowledge "
                  f"the contributing site as its INDI page asks "
                  f"({self.url}).")
        out = {
            "Name": f"PRIME-DE: {self.title}",
            "BIDSVersion": BIDS_VERSION,
            "DatasetType": "raw",
            "License": self.licence,
            "Authors": list(self.investigators),
            "Acknowledgements": self.acknowledgements,
            "HowToAcknowledge": how,
            "Funding": list(self.funding),
            "EthicsApprovals": list(self.ethics),
            "ReferencesAndLinks": [self.url, *(
                c.url for c in self.references() if c.url)],
            "GeneratedBy": [{
                "Name": "brainspresso",
                "Description": (
                    f"Converted from the PRIME-DE archive"
                    f"{'s' if len(self.archives) > 1 else ''} of "
                    f"s3://fcp-indi/data/Projects/{BUCKET_PREFIX}/ (file "
                    f"names and sidecars repaired, participants table "
                    f"with species; see the README)"),
                "CodeURL": "https://github.com/balbasty/brainspresso",
            }],
        }
        return {k: v for k, v in out.items() if v}

    def readme(self) -> str:
        """Its `README` (what it is, terms of use, how to cite)."""
        short, url, terms = self.licence_info()
        lines = [f"# PRIME-DE: {self.title}", ""]
        if self.summary:
            lines += [self.summary, ""]
        facts = [
            ("Species", ", ".join(self.species_names)),
            ("Access", "encrypted archive (a password from INDI, after a "
                       "data use agreement)"
             if self.access == "encrypted" else ""),
            ("Sample", self.sample),
            ("Scanner", self.scanner),
            ("Investigators", ", ".join(self.investigators)),
            ("INDI page", self.url),
            ("Source", ", ".join(
                f"s3://fcp-indi/data/Projects/{BUCKET_PREFIX}/{a}"
                for a in self.archives)),
        ]
        lines += [f"* {k}: {v}" for k, v in facts if v]
        lines += [
            "", "## Terms of use", "",
            f"License: {short}" + (f" ({url})" if url else "") + "."
            + (f" {terms}." if terms else ""),
            "",
            "INDI asks users to register with NITRC and with the 1000 "
            "Functional Connectomes Project before using PRIME-DE data.",
            "", "## How to cite", "",
            "The INDI page asks users to read and cite the PRIME-DE data "
            "descriptor:",
            "",
        ]
        for c in self.references():
            lines.append(f"* {c.text}" + (f" {c.url}" if c.url else ""))
        if self.acknowledgements:
            lines += ["", f"Acknowledgements: {self.acknowledgements}"]
        if self.funding:
            lines += ["", f"Funding: {'; '.join(self.funding)}"]
        table = (
            "`participants.tsv` from the archive's own table (quoted cells "
            "repaired; else the table of the INDI page, else the curated "
            f"copy of {DATA_PACKAGE})" if self.participants == "archive"
            else "`participants.tsv` from the table of the INDI page (else "
            f"the curated copy of {DATA_PACKAGE})")
        lines += [
            "", "## Conversion", "",
            "Converted by brainspresso (`bx " + self.name + " roast`) from "
            f"the archive{'s' if len(self.archives) > 1 else ''} of the "
            "collection: images and bval/bvec copied as "
            "they are; file names repaired (entities written `run_1`, "
            "entity order); sidecars repaired (misspelt keys, numbers "
            "stored as text, `TaskName` from the task entity); "
            f"{table}, with the species of "
            "each subject"
            + (" (from the subject labels of the archive, which hold it: "
               "the subjects take the BIDS label of their label)"
               if self.label_species else "")
            + ". The description and README of the archive are replaced "
              "by these.",
        ]
        if self.derivatives:
            lines += ["", "## Derivatives", "",
                      f"With `--keys {DERIVATIVES}` (not roasted by "
                      f"default), the derivatives of the archive are "
                      f"copied to `{DERIVATIVES}/`:", ""]
            lines += [f"* `{DERIVATIVES}/{d.output}/`: {d.title}"
                      + (f" (`{DERIVATIVES}/{d.folder}/` in the archive)"
                         if d.output != d.folder else "")
                      for d in self.derivatives]
        return "\n".join(lines) + "\n"
