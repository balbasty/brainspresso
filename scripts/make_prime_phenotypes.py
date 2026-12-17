"""
Write the bundled participants table of a PRIME-DE collection.

```
python scripts/make_prime_phenotypes.py ecnu ecnu-kwok.csv   # write
python scripts/make_prime_phenotypes.py ecnu ecnu-kwok.csv --check
python scripts/make_prime_phenotypes.py nki nki.csv --sessions nki_mion.csv
python scripts/make_prime_phenotypes.py lyon \
    --listing tests/data/prime/lyon.txt
```

The participants table of the collection's INDI page
(`Phenotype.url`, fetched by the maintainer) is read with its map
(`phenotype.read_page`) and written to the data package of the curated
tables of its licence class (`Collection.data_package`:
`packages/brainspresso-data-nc/src/brainspresso_data_nc/prime/<site>/
participants.tsv`, or `brainspresso-data-open` for an open licence; not
part of the brainspresso package), the copy that `roast` uses when the
page table
is missing or no longer read by its map. The file must be the one the
map was written for (its `sha256`; `--force` writes another one that
the map reads). `--sessions` also writes its `sessions.tsv` from the
collection's table of sessions. A collection whose page has no table
(`--listing`) gets the subjects of a listing of its archive (names of
members, `tests/data/prime/<site>.txt`), with the species of the
collection (or that of the subject label, where it holds one: Utrecht)
and its `defaults` (what its page says of every subject).
Collections with one participants table that a map reads, or with none,
are offered; the others get a table written by hand.

Exit status: 0, 1 if `--check` finds the bundled table out of date, 2 if
the file cannot be used.
"""

import argparse
import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))  # (this checkout, not an installed copy)

from brainspresso.datasets.bundled import PACKAGES  # noqa: E402
from brainspresso.datasets.indi.prime.collection import (  # noqa: E402
    DATA_FOLDER,
)
from brainspresso.datasets.indi.prime.collections import (  # noqa: E402
    COLLECTIONS,
)
from brainspresso.datasets.indi.prime.phenotype import (  # noqa: E402
    apply_defaults,
    complete,
    header,
    read_page,
    render,
    session_header,
)
from brainspresso.datasets.indi.prime.roaster import (  # noqa: E402
    label_species,
)
from brainspresso.roast.tables import TableError  # noqa: E402


def tables(site: str) -> Path:
    """Folder of the curated tables of a collection, in its data package
    of the checkout (`<package>/src/<module>/prime/<site>/`)."""
    package = PACKAGES[COLLECTIONS[site].data_package]
    return ROOT / package.folder / "src" / package.module / DATA_FOLDER / site


def mapped() -> dict:
    """Sites with one participants table that a map reads -> the table."""
    out = {}
    for site, c in COLLECTIONS.items():
        tables = [p for p in c.page_tables("participants") if not p.curated]
        if len(tables) == 1:
            out[site] = tables[0]
    return out


def listed() -> list[str]:
    """
    Sites whose page has no participants table (`--listing`).

    Not a derivatives collection (georgetown: its page gives the sex of
    each subject in prose, its table is written by hand).
    """
    return [
        site
        for site, c in COLLECTIONS.items()
        if not c.page_tables("participants") and c.kind == "raw"
    ]


def from_listing(collection, listing: Path) -> str:
    """Text of a bundled table from a listing of the archive."""
    names = [
        line.strip()
        for line in listing.read_text(encoding="utf-8").splitlines()
    ]
    names = [name for name in names if name]
    # (labels that hold a species, Utrecht's: decided once for the
    # listing, as the roaster and the archive indexes do)
    labels = collection.labels(names) if collection.label_species else None
    subjects = {
        collection.subject_of(tuple(name.split("/")), labels) for name in names
    }
    rows = apply_defaults(
        complete([], subjects - {None}, collection), collection
    )
    found = {
        f"sub-{bids}": species
        for bids, species in (labels or {}).values()
        if species
    }
    return text_of(render(label_species(rows, found), header(collection)))


def text_of(rows: list[list[str]]) -> str:
    """Text of a TSV table."""
    return "".join("\t".join(row) + "\n" for row in rows)


def sessions_map(site: str):
    """The sessions table that a map reads of a site (None: none)."""
    tables = [
        p for p in COLLECTIONS[site].page_tables("sessions") if not p.curated
    ]
    return tables[0] if len(tables) == 1 else None


def build(collection, table, csv: Path, force: bool, level: str):
    """
    Text of a bundled table from a page table (None: an error, printed).
    """
    digest = hashlib.sha256(csv.read_bytes()).hexdigest()
    if digest != table.sha256 and not force:
        print(
            f"{csv}: sha256 {digest} is not the one of the map "
            f"({table.sha256}): update the map, or --force",
            file=sys.stderr,
        )
        return None
    try:
        rows = read_page(csv, collection, table)
    except TableError as e:
        print(f"{csv}: {e}", file=sys.stderr)
        return None
    if level == "participants":
        return text_of(
            render(complete(rows, (), collection), header(collection))
        )
    return text_of(
        render(rows, ["participant_id", *session_header(collection)])
    )


def main(argv=None) -> int:
    """Write (or check) the bundled tables of a collection."""
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("site", choices=sorted([*mapped(), *listed()]))
    p.add_argument("csv", type=Path, nargs="?", help="table of the INDI page")
    p.add_argument(
        "--listing",
        type=Path,
        metavar="TXT",
        help="names of the members of the archive (a "
        "collection whose page has no table)",
    )
    p.add_argument(
        "--sessions",
        type=Path,
        metavar="CSV",
        help="its table of sessions (`sessions.tsv`)",
    )
    p.add_argument(
        "--check",
        action="store_true",
        help="exit 1 if a bundled table differs",
    )
    p.add_argument(
        "--force",
        action="store_true",
        help="accept a file of another digest than the map's",
    )
    args = p.parse_args(argv)
    collection = COLLECTIONS[args.site]
    if args.site in listed():
        if (
            args.listing is None
            or args.csv is not None
            or args.sessions
            or args.force
        ):
            p.error(
                f"{args.site}: its page has no table: give --listing "
                f"(no table, --sessions or --force)"
            )
        return write(
            tables(args.site) / "participants.tsv",
            from_listing(collection, args.listing),
            args.check,
            f"{args.site} --listing {args.listing}",
        )
    if args.csv is None or args.listing is not None:
        p.error(f"{args.site}: give the table of its page (not --listing)")
    jobs = [(mapped()[args.site], args.csv, "participants")]
    if args.sessions is not None:
        table = sessions_map(args.site)
        if table is None:
            print(
                f"{args.site} has no table of sessions that a map reads",
                file=sys.stderr,
            )
            return 2
        jobs.append((table, args.sessions, "sessions"))
    status = 0
    for table, csv, level in jobs:
        text = build(collection, table, csv, args.force, level)
        if text is None:
            return 2
        status |= write(
            tables(args.site) / f"{level}.tsv",
            text,
            args.check,
            f"{args.site} {args.csv}"
            + (f" --sessions {args.sessions}" if args.sessions else ""),
        )
    return status


def write(out: Path, text: str, check: bool, command: str) -> int:
    """Write a bundled table (or check it: 1 if it differs)."""
    if check:
        if not out.exists() or out.read_text(encoding="utf-8") != text:
            print(f"{out} is out of date: run {Path(__file__).name} {command}")
            return 1
        return 0
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(text, encoding="utf-8", newline="\n")
    print(f"{out}: {text.count(chr(10)) - 1} rows")
    return 0


if __name__ == "__main__":
    sys.exit(main())
