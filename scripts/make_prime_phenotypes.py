"""
Write the bundled participants table of a PRIME-DE collection.

```
python scripts/make_prime_phenotypes.py ecnu ecnu-kwok.csv   # write
python scripts/make_prime_phenotypes.py ecnu ecnu-kwok.csv --check
python scripts/make_prime_phenotypes.py nki nki.csv --sessions nki_mion.csv
```

The participants table of the collection's INDI page
(`Phenotype.url`, fetched by the maintainer) is read with its map
(`phenotype.read_page`) and written to the data package of the curated
tables (`packages/brainspresso-prime-data/src/brainspresso_prime_data/
tables/<site>/participants.tsv`, CC BY-NC-SA 4.0, not part of the
brainspresso package), the copy that `roast` uses when the page table
is missing or no longer read by its map. The file must be the one the
map was written for (its `sha256`; `--force` writes another one that
the map reads). `--sessions` also writes its `sessions.tsv` from the
collection's table of sessions. Only collections with one participants
table that a map reads are offered; the others get a table written by
hand.

Exit status: 0, 1 if `--check` finds the bundled table out of date, 2 if
the file cannot be used.
"""
import argparse
import hashlib
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))   # (this checkout, not an installed copy)

from brainspresso.datasets.indi.prime.collections import (  # noqa: E402
    COLLECTIONS,
)
from brainspresso.datasets.indi.prime.phenotype import (  # noqa: E402
    complete,
    header,
    read_page,
    render,
    session_header,
)
from brainspresso.roast.tables import TableError  # noqa: E402

#: Tables of the data package (`brainspresso_prime_data/tables/`)
TABLES = (ROOT / "packages" / "brainspresso-prime-data" / "src"
          / "brainspresso_prime_data" / "tables")


def mapped() -> dict:
    """Sites with one participants table that a map reads -> the table."""
    out = {}
    for site, c in COLLECTIONS.items():
        tables = [p for p in c.page_tables("participants") if not p.curated]
        if len(tables) == 1:
            out[site] = tables[0]
    return out


def text_of(rows: list[list[str]]) -> str:
    """Text of a TSV table."""
    return "".join("\t".join(row) + "\n" for row in rows)


def sessions_map(site: str):
    """The sessions table that a map reads of a site (None: none)."""
    tables = [p for p in COLLECTIONS[site].page_tables("sessions")
              if not p.curated]
    return tables[0] if len(tables) == 1 else None


def build(collection, table, csv: Path, force: bool, level: str):
    """
    Text of a bundled table from a page table (None: an error, printed).
    """
    digest = hashlib.sha256(csv.read_bytes()).hexdigest()
    if digest != table.sha256 and not force:
        print(f"{csv}: sha256 {digest} is not the one of the map "
              f"({table.sha256}): update the map, or --force",
              file=sys.stderr)
        return None
    try:
        rows = read_page(csv, collection, table)
    except TableError as e:
        print(f"{csv}: {e}", file=sys.stderr)
        return None
    if level == "participants":
        return text_of(render(complete(rows, (), collection),
                              header(collection)))
    return text_of(render(rows, ["participant_id",
                                 *session_header(collection)]))


def main(argv=None) -> int:
    """Write (or check) the bundled tables of a collection."""
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("site", choices=sorted(mapped()))
    p.add_argument("csv", type=Path, help="table of the INDI page")
    p.add_argument("--sessions", type=Path, metavar="CSV",
                   help="its table of sessions (`sessions.tsv`)")
    p.add_argument("--check", action="store_true",
                   help="exit 1 if a bundled table differs")
    p.add_argument("--force", action="store_true",
                   help="accept a file of another digest than the map's")
    args = p.parse_args(argv)
    collection = COLLECTIONS[args.site]
    jobs = [(mapped()[args.site], args.csv, "participants")]
    if args.sessions is not None:
        table = sessions_map(args.site)
        if table is None:
            print(f"{args.site} has no table of sessions that a map reads",
                  file=sys.stderr)
            return 2
        jobs.append((table, args.sessions, "sessions"))
    status = 0
    for table, csv, level in jobs:
        text = build(collection, table, csv, args.force, level)
        if text is None:
            return 2
        out = TABLES / args.site / f"{level}.tsv"
        if args.check:
            if not out.exists() or out.read_text(encoding="utf-8") != text:
                print(f"{out} is out of date: run {Path(__file__).name} "
                      f"{args.site} {args.csv}"
                      + (f" --sessions {args.sessions}" if args.sessions
                         else ""))
                status = 1
            continue
        out.parent.mkdir(parents=True, exist_ok=True)
        out.write_text(text, encoding="utf-8", newline="\n")
        print(f"{out}: {text.count(chr(10)) - 1} rows")
    return status


if __name__ == "__main__":
    sys.exit(main())
