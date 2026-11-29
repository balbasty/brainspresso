"""
Participants tables of the PRIME-DE collections.

Each collection's `participants.tsv` has the columns `participant_id`,
`species` (NCBI binomial name), `sex` (M/F), `age` (years) and `weight`
(kg), then the extra columns of its map (`collection.Phenotype.extra`).
Its rows come from:

1. the table of its INDI page (`sourcedata/phenotype/<file>.csv`,
   fetched by harvest), read with the collection's column map. A file
   whose digest is not the one the map was written for is read if the
   map still reads it (a warning), else (2) is used (a warning);
2. else the table shipped with brainspresso,
   `templates/<site>/participants.tsv` (written by
   `scripts/make_prime_phenotypes.py` from the page table, or by hand
   from the page for the collections that have no table): already in
   this format, read as it is.

The map reads strictly (a column it names is missing, a number that is
not one, a sex or species it does not know: `TableError`): messy tables
are fixed in the bundled copy, never guessed at roast time.
"""
from __future__ import annotations

import hashlib
import re
from logging import getLogger
from pathlib import Path

from brainspresso.datasets.indi.prime.collection import Collection
from brainspresso.datasets.indi.prime.collections import COLLECTIONS
from brainspresso.roast.tables import TableError, read_csv

lg = getLogger(__name__)

__all__ = [
    "PHENOTYPE_DIR", "STANDARD", "participant_label", "participant_rows",
    "participants_json", "phenotype_path", "read_fallback",
    "read_phenotype", "sex", "species",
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
#: Names of species (lower case) -> NCBI binomial names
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


def participant_label(value: str, width: int) -> str:
    """
    Label of a subject of a page table.

    Parameters
    ----------
    value : str
        Identifier of the table (`32209`, `sub-032209`)
    width : int
        Digits of the labels of the collection

    Returns
    -------
    str
        `"32209"` -> `"032209"` (numbers zero-padded); others without
        `sub-`

    Raises
    ------
    TableError
        If the label is not alphanumeric
    """
    value = value.strip()
    value = value[4:] if value.startswith("sub-") else value
    if value.isdigit():
        value = value.zfill(width)
    if not re.fullmatch(r"[A-Za-z0-9]+", value):
        raise TableError(f"not a subject label: {value!r}")
    return value


def species(value: str) -> str:
    """
    NCBI binomial name of a species.

    Raises
    ------
    TableError
        If the name is not known (`SPECIES`)
    """
    text = " ".join(value.split())
    if not text:
        return NA
    known = SPECIES.get(text.lower())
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
    text = value.strip().lower()
    if not text or text == NA:
        return NA
    if text not in SEXES:
        raise TableError(f"unknown sex {value!r}")
    return SEXES[text]


def number(value: str, column: str) -> str:
    """
    A number, in its shortest form (empty: `n/a`).

    Raises
    ------
    TableError
        If the value is not a number
    """
    text = value.strip()
    if not text or text == NA:
        return NA
    try:
        x = float(text)
    except ValueError:
        raise TableError(f"{column}: not a number: {value!r}") from None
    return str(int(x)) if x.is_integer() else repr(x)


def header(collection: Collection) -> list[str]:
    """Columns of the participants table of a collection."""
    extra = collection.phenotype.extra if collection.phenotype else {}
    return ["participant_id", *STANDARD, *extra]


def participants_json(collection: Collection) -> dict:
    """The data dictionary of its participants table."""
    out = dict(STANDARD)
    if collection.phenotype is not None:
        for column, (_, text) in collection.phenotype.extra.items():
            out[column] = {"Description": text}
    return out


def phenotype_path(source: str | Path, collection: Collection) -> Path | None:
    """The page table of a collection in `sourcedata/` (None: it has none)."""
    if collection.phenotype is None:
        return None
    return Path(source) / PHENOTYPE_DIR / collection.phenotype.file


def read_phenotype(path: str | Path,
                   collection: Collection) -> list[list[str]]:
    """
    Read the page table of a collection with its map.

    Parameters
    ----------
    path : path
        The CSV file
    collection : Collection

    Returns
    -------
    list[list[str]]
        Header (`header`) and rows

    Raises
    ------
    TableError
        If the file cannot be read, or the map does not read it
    """
    pheno = collection.phenotype
    sheet = read_csv(path)
    name = sheet.name
    ids = sheet.require(pheno.id)
    columns = {c: sheet.require(src) for c, src in pheno.columns.items()}
    unknown = set(columns) - set(STANDARD)
    if unknown:
        raise TableError(f"{name}: unknown standard columns {unknown}")
    extra = {c: sheet.require(src) for c, (src, _) in pheno.extra.items()}
    rows, seen = [header(collection)], set()
    for line, row in sheet.rows:
        value = str(sheet.cell(row, ids)).strip()
        if not value:
            continue
        try:
            label = participant_label(value, collection.width)
            if label in seen:
                raise TableError(f"subject {label} listed twice")
            seen.add(label)
            cells = {c: str(sheet.cell(row, i)) for c, i in columns.items()}
            out = [
                f"sub-{label}",
                species(cells["species"]) if "species" in cells
                else collection.species,
                sex(cells["sex"]) if "sex" in cells else NA,
                *(number(cells[c], c) if c in cells else NA
                  for c in NUMERIC),
            ]
            out += [str(sheet.cell(row, i)).strip() or NA
                    for i in extra.values()]
        except TableError as e:
            raise TableError(f"{name}, line {line}: {e}") from None
        rows.append(out)
    return rows


def read_fallback(path: str | Path,
                  collection: Collection) -> list[list[str]]:
    """
    Read the bundled participants table of a collection.

    Raises
    ------
    TableError
        If it cannot be read, or its header is not `header(collection)`
    """
    sheet = read_csv(path, delimiter="\t")
    expected = header(collection)
    if [c.strip() for c in sheet.header] != expected:
        raise TableError(f"{path}: header {sheet.header} is not "
                         f"{expected}")
    return [expected, *([str(c).strip() for c in row]
                        for _, row in sheet.rows)]


def _digest(path: Path) -> str:
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def participant_rows(site: str, page_table: str | None,
                     fallback: str) -> list[list[str]]:
    """
    Rows of the participants table of a collection (see the module).

    Parameters
    ----------
    site : str
        The collection (`collections.COLLECTIONS`)
    page_table : str | None
        Its page table in `sourcedata/` (None: it has none, or it was not
        harvested)
    fallback : str
        Its bundled table

    Returns
    -------
    list[list[str]]
        Header and rows (every subject of the table)

    Raises
    ------
    TableError
        If neither table can be read
    """
    collection = COLLECTIONS[site]
    if page_table is not None and Path(page_table).is_file():
        name = Path(page_table).name
        changed = _digest(page_table) != collection.phenotype.sha256
        try:
            rows = read_phenotype(page_table, collection)
        except TableError as e:
            lg.warning(f"{collection.name}: {e}: the participants table "
                       f"shipped with brainspresso is used instead")
        else:
            if changed:
                lg.warning(f"{collection.name}: {name} changed since its "
                           f"column map was written (read with it; check "
                           f"participants.tsv)")
            return rows
    elif collection.phenotype is not None:
        lg.warning(f"{collection.name}: {collection.phenotype.file} not "
                   f"found in sourcedata/{PHENOTYPE_DIR}/ (harvest "
                   f"--keys meta): the participants table shipped with "
                   f"brainspresso is used")
    return read_fallback(fallback, collection)
