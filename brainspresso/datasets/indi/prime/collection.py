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

import os
import re
from dataclasses import dataclass, field
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Mapping

from brainspresso.bids.keys import KeyAliases
from brainspresso.bids.layout import BIDS_VERSION
from brainspresso.bids.repair import (
    ENTITY_ORDER,
    reorder_entities,
    repair_name,
)

__all__ = [
    "ACCESS", "ANY", "AfniOutput", "BIDS_FOLDERS", "BUCKET_PREFIX",
    "Citation",
    "Collection", "DECRYPT", "FILES",
    "INDI_PAGES", "JUNK", "KINDS", "LABEL", "LEVELS", "LICENCES",
    "PARTICIPANTS", "PRIME_DE", "Phenotype", "SUFFIX_KEYS", "TEMPLATES",
    "UNITS", "DATA_EXTRA", "DATA_INSTALL", "DATA_PACKAGE", "DATA_VERSION",
    "data_tables", "data_version", "missing_table", "shell_quote",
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
#: `Collection.wrapper` of archives whose BIDS tree may be in any one
#: folder (encrypted archives: their contents were never seen)
ANY = "*"
#: How INDI decrypts an encrypted archive (the PRIME-DE download page);
#: `{src}` the ciphertext, `{dst}` the decrypted archive
DECRYPT = "openssl aes-256-cbc -d -a -in {src} -out {dst}"
#: Suffix of the encrypted archives on the bucket (`NIMH_encrypted.tar.gz`)
ENCRYPTED = "_encrypted"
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
#: Top-level folders of a BIDS dataset (never the wrapper of `ANY`)
BIDS_FOLDERS = frozenset({"derivatives", "sourcedata", "code", "phenotype",
                          "stimuli", "docs", "logs", "rawbids"})
#: A member of an AFNI dataset of a subject (`Do_Stats+orig.HEAD`)
AFNI_MEMBER = re.compile(
    r"(?P<label>[A-Za-z0-9]+)_(?P<dataset>[A-Za-z0-9]+)"
    r"\+(?P<view>orig|acpc|tlrc)(?P<ext>\.HEAD|\.BRIK(?:\.gz)?)")


def shell_quote(path: str | Path, windows: bool | None = None) -> str:
    """
    A path in a shell command, quoted only where it must be.

    POSIX: `shlex.quote` (single quotes, none for a safe path); Windows
    (`windows`, default: this platform): `subprocess.list2cmdline`
    (double quotes around a path with spaces), as `cmd` and PowerShell
    read it. The path is written with the separators of the platform.
    """
    import shlex  # noqa: PLC0415
    import subprocess  # noqa: PLC0415
    windows = os.name == "nt" if windows is None else windows
    text = str(path)
    return subprocess.list2cmdline([text]) if windows else shlex.quote(text)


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
class AfniOutput:
    """
    An AFNI dataset of a derivatives collection, and its BIDS file.

    The members `<wrapper>/<label>/<label>_<dataset>+<view>.HEAD` and
    `.BRIK[.gz]` of the archive are the dataset of subject `<label>`
    (`derivatives.roast_afni`), converted to
    `sub-<label>/<path>.nii.gz` of the derivative dataset, with a JSON
    sidecar (`SpatialReference`, `Description`, `sidecar`; the labels
    and statistics of the sub-bricks for a dataset of several).

    Parameters
    ----------
    dataset : str
        Name of the AFNI dataset after the subject (`Stats` of
        `Do_Stats+orig.HEAD`)
    key : str
        Its key (`--keys`)
    path : str
        Its BIDS path below the subject folder, without the subject
        entity and the extension (`func/task-auditory_space-orig_desc-
        trained_stats`: `sub-Do/func/sub-Do_task-auditory_...`)
    description : str
        What it is (the `Description` of its sidecar)
    atlas : str
        Name of the atlas of a segmentation (`dseg`: its
        `ATLAS_LABEL_TABLE` gives the `.tsv` of its labels)
    figures : dict[str, str]
        Figures of the publication made from its sub-bricks (label ->
        figures; the sidecar's `Figures`)
    sidecar : dict
        Other fields of its sidecar
    """

    dataset: str
    key: str
    path: str
    description: str
    atlas: str = ""
    figures: Mapping[str, str] = field(default_factory=dict)
    sidecar: Mapping[str, object] = field(default_factory=dict)

    @property
    def suffix(self) -> str:
        """Its BIDS suffix (`stats`)."""
        return self.path.rsplit("_", 1)[-1]

    def bids_path(self, label: str, ext: str = ".nii.gz") -> str:
        """Its path in the derivative dataset, for a subject."""
        folder, _, name = self.path.rpartition("/")
        return f"sub-{label}/{folder}/sub-{label}_{name}{ext}"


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
        from INDI, after a data use agreement): harvest downloads the
        ciphertext, roast reads the copy that the user decrypted
        (`decrypted_name`), never the ciphertext
    kind : {"raw", "derivative"}
        Its archives hold raw data, or derivatives only (`derivative`,
        `afni`: the raw dataset then has its description and README
        only)
    password : str
        How to obtain the password of an encrypted collection (its INDI
        page: the data use agreement to send, the agreement to accept)
    agreement : str
        URL of its data use agreement (or of the page that gives the
        password after a click-through agreement)
    derivative : str
        Name of the derivative dataset of a derivatives collection
        (`derivatives/<derivative>/`)
    afni : tuple[AfniOutput]
        The AFNI datasets of each subject of a derivatives collection
    summary : str
        What it holds (from its INDI page)
    wrapper : str | None
        Folder that wraps the BIDS tree in its archives (`site-ecnu`);
        None: the tree is at the root of the archives; `ANY`: in any one
        folder, or at the root (a folder that is not `sub-<label>` is
        stripped: archives whose contents were never seen)
    width : int
        Digits of its subject labels (`sub-032209`: 6)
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
    password: str = ""
    agreement: str = ""
    derivative: str = ""
    afni: tuple[AfniOutput, ...] = ()
    summary: str = ""
    wrapper: str | None = None
    width: int = 6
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

    def __post_init__(self):
        """Check the declaration."""
        def check(ok, message):
            if not ok:
                raise ValueError(f"{self.site}: {message}")

        check(self.archives, "no archive")
        check(self.species_names and len(set(self.species_names)) ==
              len(self.species_names), "species: none, or twice")
        if self.kind == "derivative":
            check(LABEL.fullmatch(self.derivative or "-"),
                  "a derivatives collection needs the name of its "
                  "derivative dataset (`derivative`, alphanumeric)")
            check(self.afni, "a derivatives collection needs its AFNI "
                             "datasets (`afni`)")
            outputs = [o.key for o in self.afni]
            check(tuple(dict.fromkeys(outputs)) == tuple(self.keys),
                  "the keys of a derivatives collection are those of its "
                  "AFNI datasets, in order")
            check(len({o.dataset for o in self.afni}) == len(self.afni),
                  "an AFNI dataset declared twice")
            check("meta" not in self.keys, "key `meta` is reserved")
        else:
            check(not (self.derivative or self.afni),
                  "`derivative` and `afni` are for kind=\"derivative\"")
            unknown = set(self.keys) - set(self.predicates)
            check(not unknown, f"unknown keys {sorted(unknown)}")
        check((self.access == "encrypted") == bool(self.password),
              "an encrypted collection says how to get its password "
              "(`password`; a public one does not)")
        check(self.access != "encrypted" or all(
            PurePosixPath(a).name.endswith(f"{ENCRYPTED}.tar.gz")
            for a in self.archives),
            f"the archives of an encrypted collection are named "
            f"`<name>{ENCRYPTED}.tar.gz`")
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
        """
        Keys of its roast: `meta` and its BIDS keys.

        A derivatives collection: `meta` and the keys of its AFNI
        datasets, categories (flat, as the keys of the other collections:
        the umbrella merges flat keys only; without a folder: the README,
        description and participants table of the derivative dataset are
        `meta`, and the roaster asks `ctx.wants` of each dataset's key).
        """
        if self.kind == "derivative":
            return KeyAliases({"meta", *self.keys})
        predicates = self.predicates
        return KeyAliases({"meta", *self.keys},
                          bids={k: predicates[k] for k in self.keys})

    # ------------------------------------------------------------------
    #   Encrypted archives
    # ------------------------------------------------------------------
    @property
    def encrypted(self) -> bool:
        """Whether its archives on the bucket are encrypted."""
        return self.access == "encrypted"

    @staticmethod
    def decrypted_name(archive: str) -> str:
        """
        Name of the decrypted copy of an archive.

        ```python
        Collection.decrypted_name("NIMH_encrypted.tar.gz")  # NIMH.tar.gz
        ```
        """
        name = PurePosixPath(archive).name
        if name.endswith(f"{ENCRYPTED}.tar.gz"):
            return name[:-len(f"{ENCRYPTED}.tar.gz")] + ".tar.gz"
        return name

    def decrypt_command(self, archive: str, source: str | Path = ".",
                        windows: bool | None = None) -> str:
        """
        The INDI command that decrypts an archive (`DECRYPT`).

        Parameters
        ----------
        archive : str
            The encrypted archive (a key of `archives`)
        source : path
            The folder it is in (`sourcedata/`)
        windows : bool, optional
            Paths and quotes of Windows, else of POSIX (default: those of
            this platform; `shell_quote`)
        """
        windows = os.name == "nt" if windows is None else windows
        flavour = PureWindowsPath if windows else PurePosixPath
        src = flavour(str(source)) / PurePosixPath(archive)
        dst = src.with_name(self.decrypted_name(archive))
        return DECRYPT.format(src=shell_quote(src, windows),
                              dst=shell_quote(dst, windows))

    def access_guidance(self, source: str | Path = ".",
                        archives: tuple[str, ...] | None = None
                        ) -> list[str]:
        """
        How to obtain the password and decrypt the archives (lines).

        Parameters
        ----------
        source : path
            The `sourcedata/` folder of the dataset
        archives : tuple[str], optional
            The archives to decrypt (default: all of them)

        Returns
        -------
        list[str]
            The password (its INDI page, the agreement), the command of
            each archive, what roast then reads; [] for a public
            collection. brainspresso never asks for, stores or sends a
            password.
        """
        if not self.encrypted:
            return []
        archives = self.archives if archives is None else tuple(archives)
        lines = [
            f"{self.name}: the archive of the collection is encrypted. "
            f"{self.password}"
            + (f" ({self.agreement})" if self.agreement else "")
            + f". See its INDI page: {self.url}.",
            "Then decrypt it (the command of the PRIME-DE download page; "
            "openssl asks for the password):",
        ]
        lines += [f"  {self.decrypt_command(a, source)}" for a in archives]
        lines += [
            "(if the result is not a gzip archive, OpenSSL 1.1 or later "
            "may need `-md md5` too: archives encrypted by older versions "
            "derive the key with MD5)",
            f"`bx {self.name} roast` reads the decrypted copy "
            f"({', '.join(self.decrypted_name(a) for a in archives)} "
            f"next to the encrypted one, or `--decrypted PATH`); "
            f"brainspresso never asks for, stores or sends the password.",
        ]
        return lines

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
    @staticmethod
    def detect_wrapper(parts: tuple[str, ...]) -> str | None:
        """
        The wrapper folder that a member shows (`wrapper=ANY`).

        A top folder that is not a BIDS folder (`sub-<label>`,
        `derivatives`, `sourcedata`, `code`, `phenotype`, `stimuli`...;
        `BIDS_FOLDERS`) and that holds a subject folder or a
        `dataset_description.json`: `X/sub-01/...`,
        `X/dataset_description.json`. The roaster keeps the first one of
        an archive (`remap(wrapper=)`).

        Returns
        -------
        str | None
            The folder; None if the member shows none
        """
        if len(parts) < 2 or parts[0].startswith("sub-") or \
                parts[0] in BIDS_FOLDERS:
            return None
        if parts[1].startswith("sub-") and len(parts) >= 3 or \
                parts[1] == "dataset_description.json":
            return parts[0]
        return None

    def remap(self, parts: tuple[str, ...],
              wrapper: str | None = None) -> str | None:
        """
        BIDS path of an archive member.

        Parameters
        ----------
        parts : tuple[str]
            Normalised parts of its name (`utils.archive.member_parts`)
        wrapper : str, optional
            With `wrapper=ANY`: the wrapper of the archive
            (`detect_wrapper` of an earlier member); else the member's
            own `detect_wrapper`. Members outside it are paths of the
            archive's root: a BIDS folder other than the subjects'
            (`derivatives/`, `code/`...) stays out of raw (the roaster
            skips it, with a note)

        Returns
        -------
        str | None
            Its path in the raw dataset: the wrapper stripped, the rename
            rules then `bids.repair.repair_name` applied; None for junk
            (`._*`, `JUNK`) and members outside the wrapper. Top-level
            files are returned too (the roaster does not copy them).
        """
        if not parts or any(p in JUNK or p.startswith("._") for p in parts):
            return None
        if self.kind == "derivative":
            found = self.afni_member(parts)
            return None if found is None else \
                found[1].bids_path(found[0], "")
        if self.wrapper == ANY:
            # (the wrapper found in the archive, else the member's own:
            # never a BIDS folder, whose files then stay out of raw)
            found = wrapper or self.detect_wrapper(parts)
            if found is not None and len(parts) >= 2 and parts[0] == found:
                parts = parts[1:]
        elif self.wrapper is not None:
            if parts[0] != self.wrapper or len(parts) < 2:
                return None
            parts = parts[1:]
        path = "/".join(parts)
        for pattern, replacement in self.renames:
            path = re.sub(pattern, replacement, path)
        return self.rename(repair_name(path))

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

    def afni_member(self, parts: tuple[str, ...]
                    ) -> tuple[str, AfniOutput, str] | None:
        """
        The AFNI dataset of a member of a derivatives collection.

        `<wrapper>/<label>/<label>_<dataset>+<view>.<HEAD|BRIK|BRIK.gz>`
        (`AFNI_MEMBER`) of a declared dataset (`afni`).

        Parameters
        ----------
        parts : tuple[str]
            Normalised parts of its name

        Returns
        -------
        tuple[str, AfniOutput, str] | None
            Its subject label, its output and its extension (`.HEAD`,
            `.BRIK`, `.BRIK.gz`); None for another member
        """
        if self.wrapper not in (None, ANY):
            if not parts or parts[0] != self.wrapper:
                return None
            parts = parts[1:]
        elif self.wrapper == ANY and len(parts) == 3:
            parts = parts[1:]           # (any one leading folder)
        if len(parts) != 2:
            return None
        match = AFNI_MEMBER.fullmatch(parts[1])
        if match is None or match["label"] != parts[0]:
            return None
        for output in self.afni:
            if output.dataset == match["dataset"]:
                return match["label"], output, match["ext"]
        return None

    def subject_of(self, parts: tuple[str, ...]) -> str | None:
        """
        Subject of an archive member (archive indexes, the roaster).

        Parameters
        ----------
        parts : tuple[str]
            Normalised parts of its name

        Returns
        -------
        str | None
            Its label (without `sub-`); None for a file of no subject
        """
        path = self.remap(parts)
        if path is None or "/" not in path:
            return None
        first = path.split("/", 1)[0]
        if not first.startswith("sub-") or not LABEL.fullmatch(first[4:]):
            return None
        return first[4:]

    # ------------------------------------------------------------------
    #   Top-level files
    # ------------------------------------------------------------------
    def references(self) -> list[Citation]:
        """What to cite: the PRIME-DE descriptor, then its own."""
        return [PRIME_DE, *self.citations]

    def how_to_acknowledge(self) -> str:
        """The `HowToAcknowledge` of its descriptions."""
        how = " ".join(
            f"{c.text.rstrip('.')}{f' ({c.url})' if c.url else ''}."
            for c in self.references())
        how = (f"Cite the PRIME-DE data descriptor and the publications of "
               f"the collection: {how} Acknowledge the contributing site "
               f"as its INDI page asks ({self.url}).") if self.citations \
            else (f"Cite the PRIME-DE data descriptor: {how} Acknowledge "
                  f"the contributing site as its INDI page asks "
                  f"({self.url}).")
        return how

    def description(self) -> dict:
        """
        Its `dataset_description.json` (licence, authors, citations).

        That of the raw dataset; a derivatives collection has the
        description of its derivative dataset too
        (`derivative_description`).

        Returns
        -------
        dict
            Empty fields left out
        """
        s = "s" if len(self.archives) > 1 else ""
        if self.kind == "derivative":
            what = (f"The PRIME-DE archive{s} of "
                    f"s3://fcp-indi/data/Projects/{BUCKET_PREFIX}/ hold "
                    f"derivatives only: this raw dataset has its "
                    f"description and README, the converted files are in "
                    f"derivatives/{self.derivative}/ (see the README)")
        else:
            what = ("Converted from the "
                    + ("decrypted copy of the encrypted "
                       if self.encrypted else "")
                    + f"PRIME-DE archive{s} of "
                    f"s3://fcp-indi/data/Projects/{BUCKET_PREFIX}/ (file "
                    f"names and sidecars repaired, participants table "
                    f"with species; see the README)")
        out = {
            "Name": f"PRIME-DE: {self.title}",
            "BIDSVersion": BIDS_VERSION,
            "DatasetType": "raw",
            "License": self.licence,
            "Authors": list(self.investigators),
            "Acknowledgements": self.acknowledgements,
            "HowToAcknowledge": self.how_to_acknowledge(),
            "Funding": list(self.funding),
            "EthicsApprovals": list(self.ethics),
            "ReferencesAndLinks": [self.url, *(
                c.url for c in self.references() if c.url)],
            "GeneratedBy": [{
                "Name": "brainspresso",
                "Description": what,
                "CodeURL": "https://github.com/balbasty/brainspresso",
            }],
        }
        return {k: v for k, v in out.items() if v}

    def derivative_description(self) -> dict:
        """
        The `dataset_description.json` of its derivative dataset.

        `DatasetType` derivative, generated by AFNI (as distributed by the
        collection) and converted by brainspresso; its source is the
        INDI page of the collection (its raw data are not shared).

        Returns
        -------
        dict
            Empty fields left out ({} for a raw collection)
        """
        if self.kind != "derivative":
            return {}
        out = self.description()
        out["Name"] = f"PRIME-DE: {self.title} ({self.derivative})"
        out["DatasetType"] = "derivative"
        out["GeneratedBy"] = [
            {"Name": "AFNI",
             "Description": "The AFNI datasets of the archive of the "
                            "collection (made by its investigators)"},
            {"Name": "brainspresso",
             "Description": (
                 "Converted from AFNI (HEAD/BRIK) to NIfTI, with sidecars "
                 "from the AFNI headers (labels and statistics of the "
                 "sub-bricks, the labels of the atlas); see the README"),
             "CodeURL": "https://github.com/balbasty/brainspresso"},
        ]
        out["SourceDatasets"] = [{"URL": self.url}]
        return out

    def readme(self) -> str:
        """Its `README` (what it is, terms of use, how to cite)."""
        short, url, terms = self.licence_info()
        lines = [f"# PRIME-DE: {self.title}", ""]
        if self.summary:
            lines += [self.summary, ""]
        facts = [
            ("Species", ", ".join(self.species_names)),
            ("Access", f"encrypted archive: {self.password}"
             if self.encrypted else ""),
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
        if self.kind == "derivative":
            lines += [
                "", "## Conversion", "",
                "The archive of the collection holds derivatives only "
                "(AFNI datasets): this raw dataset has no subject. "
                f"`bx {self.name} roast` converts them to NIfTI in "
                f"`derivatives/{self.derivative}/` (see its README), with "
                "`participants.tsv` (the species, and what the INDI page "
                "says of each subject).",
            ]
            return "\n".join(lines) + "\n"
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
            "each subject. The description and README of the archive are "
            "replaced by these."
            + (" The archive was read from the copy that the user "
               "decrypted (the encrypted archive of the bucket is never "
               "read; brainspresso never asks for or stores its password)."
               if self.encrypted else ""),
        ]
        return "\n".join(lines) + "\n"

    def derivative_readme(self) -> str:
        """
        The `README` of its derivative dataset ("" for a raw collection).

        What each file is (`AfniOutput`), the figures of the publication
        that its sub-bricks make, the conversion.
        """
        if self.kind != "derivative":
            return ""
        short, url, terms = self.licence_info()
        lines = [f"# PRIME-DE: {self.title} ({self.derivative})", ""]
        if self.summary:
            lines += [self.summary, ""]
        lines += ["## Files", "",
                  "For each subject `sub-<label>` (the monkeys of the "
                  "archive), in the native space of its anatomical "
                  "underlay (AFNI view `+orig`: `space-orig`, whose "
                  "`SpatialReference` is the underlay):", ""]
        for output in self.afni:
            lines.append(f"* `{output.bids_path('<label>')}` "
                         f"(`--keys {output.key}`; AFNI "
                         f"`<label>_{output.dataset}`): "
                         f"{output.description}")
            for label, figures in output.figures.items():
                lines.append(f"    * `{label}`: {figures}")
        lines += [
            "",
            "A segmentation has a `.tsv` of its labels (`index`, `name`: "
            "the values and structures of its AFNI `ATLAS_LABEL_TABLE`). "
            "The sidecar of a map of several volumes lists them in AFNI "
            "order (`VolumeLabels`), with the statistic of each and its "
            "parameters (`Statistics`, from `BRICK_STATAUX`: e.g. "
            "`t` and its degrees of freedom) and the figures they make "
            "(`Figures`). `_stats` is not a BIDS suffix (statistical maps "
            "are BIDS extension proposal BEP041): `.bidsignore` lists "
            "these maps.",
            "", "## Terms of use", "",
            f"License: {short}" + (f" ({url})" if url else "") + "."
            + (f" {terms}." if terms else ""),
            "", "## How to cite", "",
        ]
        for c in self.references():
            lines.append(f"* {c.text}" + (f" {c.url}" if c.url else ""))
        lines += [
            "", "## Conversion", "",
            f"Converted by brainspresso (`bx {self.name} roast`, "
            "`brainspresso.convert.afni`) from the AFNI datasets of the "
            "archive: the sub-bricks in AFNI order, in the data type they "
            "are stored in (a scale factor of all of them as the NIfTI "
            "scale; factors that differ between sub-bricks: the scaled "
            "data, as float32); the affine of the AFNI header as sform and "
            "qform, with the code of its view (`+orig`: scanner).",
        ]
        return "\n".join(lines) + "\n"
