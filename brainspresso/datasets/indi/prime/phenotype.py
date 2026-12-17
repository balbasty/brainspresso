"""
Participants (and sessions) tables of the PRIME-DE collections.

Each collection's `participants.tsv` has the columns `participant_id`,
`species` (NCBI binomial name), `sex` (M/F), `age` (years) and `weight`
(kg), then the extra columns of its page tables
(`collection.Phenotype.extra`). Its rows come from (`page_tables`):

1. the tables of its INDI page (`sourcedata/phenotype/<file>`, fetched
   by harvest), read with their maps (`Phenotype`: columns, value
   aliases, units, ages from dates of birth). A file whose digest is
   not the one its map was written for is read if the map still reads
   it (a note). Tables of `level="sessions"` give one row per session,
   written to `sub-<label>/sub-<label>_sessions.tsv`;
2. else (a table missing, or that its map no longer reads; a note) the
   curated table of its data package (`Collection.data_package`:
   brainspresso-data-nc, `data-nc` extra, or brainspresso-data-open for
   an open licence), `prime/<site>/participants.tsv` (and
   `sessions.tsv`; `collection.data_tables`): already in the output
   format, written by
   `scripts/make_prime_phenotypes.py` from the page tables, or by hand
   from the page for the collections that have none, or whose tables
   are `curated` (fetched for provenance, never parsed: no note).

With `Collection.participants == "archive"`, the archive's own
top-level `participants.tsv` wins (`archive_participants`: quoted cells
repaired, `species` added if it has none).

Subjects on disk that a table does not list get a row (`complete`: the
species of the collection, `n/a` elsewhere). The roaster leaves out the
rows of subjects that the archives do not hold, once each archive was
read (`roaster.archive_subjects`, with a note), and writes the sessions
tables of the subjects and sessions on disk only.

Maps read strictly (a column they name is missing, a number that is
not one, a sex or species they do not know: `TableError`): messy tables
are fixed in the bundled copy, never guessed at roast time.
"""

from __future__ import annotations

import datetime
import hashlib
from dataclasses import dataclass, field
from logging import getLogger
from pathlib import Path
from typing import Iterable

from brainspresso.bids.repair import repair_table, unquote
from brainspresso.datasets.bundled import describe
from brainspresso.datasets.indi.prime.collection import (
    LABEL,
    UNITS,
    Collection,
    Phenotype,
    missing_table,
)
from brainspresso.roast.tables import TableError, read_csv

lg = getLogger(__name__)

__all__ = [
    "PHENOTYPE_DIR",
    "STANDARD",
    "Tables",
    "apply_defaults",
    "archive_participants",
    "complete",
    "header",
    "page_path",
    "page_tables",
    "participant_label",
    "participants_json",
    "read_bundled",
    "read_page",
    "render",
    "sample_summary",
    "session_header",
    "session_label",
    "sessions_json",
    "sex",
    "species",
]

#: Folder of the page tables in `sourcedata/`
PHENOTYPE_DIR = "phenotype"
#: Standard columns (after `participant_id`) -> their description
STANDARD: dict[str, dict] = {
    "species": {
        "Description": "Species of the participant (binomial name, NCBI "
        "Taxonomy)",
    },
    "sex": {
        "Description": "Sex of the participant",
        "Levels": {"M": "male", "F": "female"},
    },
    "age": {
        "Description": "Age of the participant at the scan",
        "Units": "year",
    },
    "weight": {
        "Description": "Body weight of the participant",
        "Units": "kg",
    },
}
#: Numeric standard columns
NUMERIC = ("age", "weight")
#: Names of species (any case and spacing) -> NCBI binomial names
SPECIES = {
    "macaca mulatta": "Macaca mulatta",
    "m. mulatta": "Macaca mulatta",
    "rhesus": "Macaca mulatta",
    "rhesus macaque": "Macaca mulatta",
    "macaca fascicularis": "Macaca fascicularis",
    "m. fascicularis": "Macaca fascicularis",
    "cynomolgus": "Macaca fascicularis",
    "cynomolgus macaque": "Macaca fascicularis",
    "long-tailed macaque": "Macaca fascicularis",
}
#: Values of a sex column (lower case) -> BIDS levels
SEXES = {"m": "M", "male": "M", "f": "F", "female": "F"}
NA = "n/a"


def _key(value: str) -> str:
    """A value compared with any case and spacing."""
    return " ".join(str(value).split()).casefold()


# ----------------------------------------------------------------------
#   Values
# ----------------------------------------------------------------------


def _label(value: str, width: int, prefix: str, what: str) -> str:
    value = str(value).strip()
    value = value[len(prefix) :] if value.startswith(prefix) else value
    if value.isdigit() and width is not None:
        value = value.zfill(width)
    if not LABEL.fullmatch(value):
        raise TableError(f"not a {what} label: {value!r}")
    return value


def participant_label(value: str, width: int) -> str:
    """
    Label of a subject of a table (numbers zero-padded, no `sub-`).

    Raises
    ------
    TableError
        If the label is not alphanumeric
    """
    return _label(value, width, "sub-", "subject")


def session_label(value: str, width: int) -> str:
    """
    Label of a session of a table (numbers zero-padded, no `ses-`).

    Raises
    ------
    TableError
        If the label is not alphanumeric
    """
    return _label(value, width, "ses-", "session")


def species(value: str) -> str:
    """
    NCBI binomial name of a species (empty: `n/a`).

    Raises
    ------
    TableError
        If the name is not known (`SPECIES`)
    """
    if not _key(value):
        return NA
    known = SPECIES.get(_key(value))
    if known is None and value.strip() in SPECIES.values():
        known = value.strip()
    if known is None:
        raise TableError(f"unknown species {value!r}")
    return known


def sex(value: str) -> str:
    """
    BIDS level of a sex (`M`, `F`; empty: `n/a`).

    Raises
    ------
    TableError
        If the value is not known (`SEXES`)
    """
    text = _key(value)
    if not text or text == NA:
        return NA
    if text not in SEXES:
        raise TableError(f"unknown sex {value!r}")
    return SEXES[text]


def _format(x: float) -> str:
    return str(int(x)) if float(x).is_integer() else repr(x)


def number(value: str, column: str, unit: str | None = None) -> str:
    """
    A number in the standard unit of its column, shortest (empty: n/a).

    Parameters
    ----------
    value : str
        The cell
    column : {"age", "weight"}
    unit : str, optional
        Its unit (`collection.UNITS`; default: the standard one)

    Raises
    ------
    TableError
        If the value is not a number
    """
    text = str(value).strip()
    if not text or text == NA:
        return NA
    try:
        x = float(text)
    except ValueError:
        raise TableError(f"{column}: not a number: {value!r}") from None
    factor = UNITS[column][unit] if unit else 1.0
    return _format(x) if factor == 1.0 else _format(round(x * factor, 3))


def _date(value: str, formats: Iterable[str]) -> datetime.date:
    text = str(value).strip()
    for fmt in formats:
        try:
            return datetime.datetime.strptime(text, fmt).date()
        except ValueError:
            continue
    raise TableError(f"not a date: {value!r}")


def age_from_dates(dob: str, scan: str, formats: Iterable[str]) -> str:
    """Age in years (2 decimals) at a scan, from a date of birth."""
    if not str(dob).strip() or not str(scan).strip():
        return NA
    days = (_date(scan, formats) - _date(dob, formats)).days
    if days < 0:
        raise TableError(f"born ({dob}) after the scan ({scan})")
    return _format(round(days / 365.25, 2))


# ----------------------------------------------------------------------
#   Headers and dictionaries
# ----------------------------------------------------------------------


def header(collection: Collection) -> list[str]:
    """Columns of the participants table of a collection."""
    extra = [
        c for p in collection.page_tables("participants") for c in p.extra
    ]
    return ["participant_id", *STANDARD, *dict.fromkeys(extra)]


def session_header(collection: Collection) -> list[str]:
    """Columns of the sessions tables of a collection (none: [])."""
    tables = collection.page_tables("sessions")
    if not tables:
        return []
    columns = [
        c
        for p in tables
        for c in (*p.columns, *(["age"] if p.dob else []), *p.extra)
        if c != "species"
    ]
    return ["session_id", *dict.fromkeys(columns)]


def _dictionary(columns: Iterable[str], tables: list[Phenotype]) -> dict:
    extra = {
        c: {"Description": text}
        for p in tables
        for c, (_, text) in p.extra.items()
    }
    return {
        c: STANDARD.get(c) or extra[c]
        for c in columns
        if c in STANDARD or c in extra
    }


def participants_json(collection: Collection) -> dict:
    """The data dictionary of its participants table (with its notes)."""
    out = _dictionary(
        header(collection)[1:], collection.page_tables("participants")
    )
    for column, note in collection.column_notes.items():
        if column in out:
            entry = dict(out[column])
            entry["Description"] = f"{entry['Description']}. {note}"
            out[column] = entry
    return out


def sessions_json(collection: Collection) -> dict:
    """The data dictionary of its sessions tables (none: {})."""
    columns = session_header(collection)[1:]
    return _dictionary(columns, collection.page_tables("sessions"))


# ----------------------------------------------------------------------
#   Reading
# ----------------------------------------------------------------------


def page_path(source: str | Path, table: Phenotype) -> Path:
    """A page table in `sourcedata/`."""
    return Path(source) / PHENOTYPE_DIR / table.file


def read_page(
    path: str | Path, collection: Collection, table: Phenotype
) -> list[dict]:
    """
    Read a page table with its map.

    Returns
    -------
    list[dict]
        One row per subject (`participant_id`) or session (and
        `session_id`), keyed by output column

    Raises
    ------
    TableError
        If the file cannot be read, or the map does not read it
    """
    sheet = read_csv(path)
    name = sheet.name
    ids = sheet.require(table.id)
    sessions = (
        sheet.require(table.session) if table.level == "sessions" else None
    )
    columns = {c: sheet.require(src) for c, src in table.columns.items()}
    unknown = set(columns) - set(STANDARD)
    if unknown:
        raise TableError(f"{name}: unknown standard columns {unknown}")
    extra = {c: sheet.require(src) for c, (src, _) in table.extra.items()}
    dob = sheet.require(table.dob) if table.dob else None
    scan = sheet.find(table.scan_date) if table.scan_date else None
    aliases = {
        c: {_key(k): v for k, v in m.items()} for c, m in table.values.items()
    }

    def cell(row, column, index):
        value = str(sheet.cell(row, index)).strip()
        return aliases.get(column, {}).get(_key(value), value)

    rows, seen = [], set()
    for line, row in sheet.rows:
        value = str(sheet.cell(row, ids)).strip()
        if not value:
            continue
        try:
            out = {
                "participant_id": "sub-"
                + participant_label(value, collection.width)
            }
            if sessions is not None:
                out["session_id"] = "ses-" + session_label(
                    sheet.cell(row, sessions), collection.session_width
                )
            key = (out["participant_id"], out.get("session_id"))
            if key in seen:
                raise TableError(f"{' '.join(filter(None, key))} listed twice")
            seen.add(key)
            if table.level == "participants" and "species" not in columns:
                out["species"] = collection.default_species
            for c, i in columns.items():
                v = cell(row, c, i)
                out[c] = (
                    species(v)
                    if c == "species"
                    else sex(v)
                    if c == "sex"
                    else number(v, c, table.units.get(c))
                )
            if dob is not None:
                if scan is not None:
                    when = sheet.cell(row, scan)
                else:  # (the date of every scan, ISO)
                    when = _date(table.scan_date, ("%Y-%m-%d",)).strftime(
                        table.date_formats[0]
                    )
                out["age"] = age_from_dates(
                    sheet.cell(row, dob), when, table.date_formats
                )
            for c, i in extra.items():
                out[c] = cell(row, c, i) or NA
        except TableError as e:
            raise TableError(f"{name}, line {line}: {e}") from None
        rows.append(out)
    return rows


def read_bundled(path: str | Path, expected: list[str]) -> list[dict]:
    """
    Read a bundled table (already in the output format).

    Raises
    ------
    TableError
        If it cannot be read, or its header is not `expected`
    """
    sheet = read_csv(path, delimiter="\t")
    if [c.strip() for c in sheet.header] != expected:
        raise TableError(f"{path}: header {sheet.header} is not {expected}")
    return [
        dict(zip(expected, (str(c).strip() for c in row)))
        for _, row in sheet.rows
    ]


def archive_participants(text: str, collection: Collection) -> list[dict]:
    """
    Rows of an archive's own `participants.tsv`.

    Quoted cells and missing values repaired (`bids.repair`), `sub-`
    added; a `species` column added after `participant_id` if it has
    none (the collection's species), its values normalised if it has
    one (unknown names kept as they are).

    Raises
    ------
    TableError
        If the table is empty or has no `participant_id` column
    """
    text = "\n".join(
        "\t".join(unquote(c) for c in line.split("\t"))
        for line in text.replace("\r\n", "\n").split("\n")
    )
    text = repair_table(text, "participants.tsv")
    if not text:
        raise TableError("participants.tsv of the archive is empty")
    lines = [line.split("\t") for line in text.splitlines()]
    head = lines[0]
    if head[0] != "participant_id":
        raise TableError(
            "participants.tsv of the archive has no "
            "participant_id column first"
        )
    rows = [dict(zip(head, r)) for r in lines[1:]]
    for row in rows:
        value = row.get("species")
        if value is None:
            row["species"] = collection.default_species
        else:
            try:
                row["species"] = species(value)
            except TableError:
                pass
    return rows


# ----------------------------------------------------------------------
#   The tables of a roast
# ----------------------------------------------------------------------


@dataclass
class Tables:
    """
    The rows of a collection's tables, and how they were found.

    Attributes
    ----------
    participants : list[dict]
        Rows of `participants.tsv`
    sessions : list[dict]
        Rows of the sessions tables (`participant_id`, `session_id`...)
    notes : list[str]
        What the user should know (a table missing, changed, unread)
    inputs : list[Path]
        The files read
    """

    participants: list[dict] = field(default_factory=list)
    sessions: list[dict] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)
    inputs: list[Path] = field(default_factory=list)


def _digest(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def _merge(tables: list[list[dict]], keys: tuple[str, ...]) -> list[dict]:
    """Rows of several tables, by key (the first value that is not n/a)."""
    out: dict[tuple, dict] = {}
    for rows in tables:
        for row in rows:
            merged = out.setdefault(tuple(row[k] for k in keys), {})
            for column, value in row.items():
                if merged.get(column, NA) == NA:
                    merged[column] = value
    return list(out.values())


def _level(
    collection: Collection, source: Path, level: str, tables: Tables
) -> list[dict]:
    """The rows of one level (`page_tables`)."""
    pages = collection.page_tables(level)
    if level == "sessions" and not pages:
        return []
    what = "participants" if level == "participants" else "sessions"
    maps = [p for p in pages if not p.curated]
    found, failed = [], not maps
    why = []  # (why the page tables are not used)
    for page in maps:
        path = page_path(source, page)
        if not path.is_file():
            why.append(
                f"{page.file} not found in sourcedata/"
                f"{PHENOTYPE_DIR}/ (harvest --keys meta)"
            )
            failed = True
            continue
        try:
            rows = read_page(path, collection, page)
        except TableError as e:
            why.append(str(e))
            failed = True
            continue
        if _digest(path) != page.sha256:
            tables.notes.append(
                f"{collection.name}: {page.file} changed since its column "
                f"map was written (read with it; check the {what} table)"
            )
        tables.inputs.append(path)
        found.append(rows)
    if not failed:
        keys = (
            ("participant_id",)
            if level == "participants"
            else ("participant_id", "session_id")
        )
        return _merge(found, keys)
    bundled = (
        collection.fallback
        if level == "participants"
        else collection.sessions_fallback
    )
    if bundled is None or not bundled.is_file():
        # (one note: why the page tables are not used, and what is done)
        package = collection.data_package
        if level == "participants":
            what_now = (
                f"{missing_table(collection.site, package=package)}"
                f": the subjects on disk are listed with their "
                f"species only"
            )
        else:
            missing = missing_table(collection.site, "sessions", package)
            what_now = f"{missing}: none written"
        tables.notes.append(
            f"{collection.name}: " + "; ".join([*why, what_now])
        )
        return []
    tables.notes += [f"{collection.name}: {w}" for w in why]
    if maps:
        tables.notes.append(
            f"{collection.name}: the {what} table of "
            f"{describe(collection.data_package)} is used"
        )
    tables.inputs.append(bundled)
    expected = (
        header(collection)
        if level == "participants"
        else ["participant_id", *session_header(collection)]
    )
    return read_bundled(bundled, expected)


def page_tables(collection: Collection, source: str | Path) -> Tables:
    """
    The participants and sessions rows of a collection (see the module).

    Parameters
    ----------
    collection : Collection
    source : path
        Its `sourcedata/`

    Returns
    -------
    Tables

    Raises
    ------
    TableError
        If a bundled participants table is needed and cannot be read
    """
    tables = Tables()
    tables.participants = _level(
        collection, Path(source), "participants", tables
    )
    tables.sessions = _level(collection, Path(source), "sessions", tables)
    return tables


def complete(
    rows: list[dict], subjects: Iterable[str], collection: Collection
) -> list[dict]:
    """
    Add a row for each subject on disk that the table does not list.

    Parameters
    ----------
    rows : list[dict]
        Rows of a participants table
    subjects : iterable of str
        Labels of the subjects on disk (without `sub-`)
    collection : Collection

    Returns
    -------
    list[dict]
        The rows, then the added ones (the species of the collection,
        `n/a` if it has several, `n/a` elsewhere), by label
    """
    listed = {r["participant_id"] for r in rows}
    added = [
        {"participant_id": f"sub-{s}", "species": collection.default_species}
        for s in sorted(subjects)
        if f"sub-{s}" not in listed
    ]
    return [*rows, *added]


def apply_defaults(rows: list[dict], collection: Collection) -> list[dict]:
    """Fill the columns of `Collection.defaults` where a row has none."""
    for row in rows:
        for column, value in collection.defaults.items():
            if row.get(column, NA) == NA:
                row[column] = value
    return rows


#: Common names of species (in summaries)
COMMON = {"Macaca mulatta": "rhesus", "Macaca fascicularis": "cynomolgus"}


def sample_summary(rows: list[dict]) -> str:
    """
    The sample of a participants table, in words.

    ```python
    sample_summary(rows)
    # "8 monkeys (4 rhesus, 4 cynomolgus), 3.8-5.81 years, 5-10 kg,
    #  7 male, 1 female"
    ```

    Species (if several), age and weight ranges (of the rows that give
    them) and sexes (counts) are left out where no row gives them.
    """
    species: dict[str, int] = {}
    for row in rows:
        if row.get("species", NA) != NA:
            species[row["species"]] = species.get(row["species"], 0) + 1
    out = f"{len(rows)} monkey{'s' if len(rows) != 1 else ''}"
    if len(species) > 1:
        out += (
            " ("
            + ", ".join(f"{n} {COMMON.get(k, k)}" for k, n in species.items())
            + ")"
        )
    parts = [out]
    for column, unit in (("age", "years"), ("weight", "kg")):
        values = sorted(
            float(r[column]) for r in rows if r.get(column, NA) != NA
        )
        if values:
            low, high = _format(values[0]), _format(values[-1])
            parts.append(
                f"{low} {unit}" if low == high else f"{low}-{high} {unit}"
            )
    for level, word in (("M", "male"), ("F", "female")):
        n = sum(r.get("sex") == level for r in rows)
        if n:
            parts.append(f"{n} {word}")
    return ", ".join(parts)


def render(rows: list[dict], columns: list[str]) -> list[list[str]]:
    """Header and rows of a table (columns not in the header appended)."""
    columns = list(columns)
    for row in rows:
        columns += [c for c in row if c not in columns]
    return [
        columns,
        *([str(row.get(c, NA)) or NA for c in columns] for row in rows),
    ]
