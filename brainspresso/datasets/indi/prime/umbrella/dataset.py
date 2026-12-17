"""
`bx prime`: every PRIME-DE collection, as one multi-site dataset.

The umbrella of the collections (`bx prime-<site>`,
`prime/dataset.py`), on the generic `datasets.composite.CompositeDataset`:
its sites are the collections (`--site ecnu`, `--site prime-ecnu` or an
alias of the INDI page, `--site ecnu2`); every command runs the
collection's own command. Layouts: `sites` (the default), whose
`PRIME-DE/<site>/` is exactly the folder of `bx prime-<site>`, and the
merged `study` and `flat` (`composite` module docstring). Encrypted
collections are left out of a harvest without `--site`. A collection of
derivatives only (`prime-georgetown`) is a site like the others: its
subjects are in its derivative dataset (counted in the README; not in the
merged participants table, which lists raw subjects, and not merged in
the merged layouts, whose roast names its `derivatives/`).
"""

from pathlib import Path

from brainspresso.datasets.composite import (
    CompositeDataset,
    licence_expression,
    member_description,
)
from brainspresso.datasets.indi.prime.collection import (
    INDI_PAGES,
    PRIME_DE,
)
from brainspresso.datasets.indi.prime.collections import COLLECTIONS
from brainspresso.datasets.indi.prime.phenotype import STANDARD

__all__ = ["PrimeUmbrella"]

#: Page of PRIME-DE on the INDI website
PAGE = "https://fcon_1000.projects.nitrc.org/indi/indiPRIME.html"

HELP = """
PRIME-DE: every collection, as one multi-site dataset

* **Project**       PRIMatE Data Exchange (PRIME-DE), INDI
* **Sites**         the collections ({sites})
* **License**       that of each collection ({licences})
* **URL**           {page}

Each collection is a dataset of its own (`bx prime-<site>`, in
`PRIME-DE/<site>/`); `bx prime` runs the command of each collection
that `--site` selects (all of them by default; encrypted ones only when
named). Layouts: `sites` (default), where `PRIME-DE/<site>/` is the
folder of `bx prime-<site>`, and `study` or `flat`, one BIDS dataset of
every collection (subject labels prefixed with a site code only where
collections share one).
"""


def species_of(child) -> list[str]:
    """
    Species of the participants table of a collection on disk (sorted;
    [] if it has none).
    """
    path = Path(child.raw) / "participants.tsv"
    if not path.is_file():
        return []
    lines = [
        line.split("\t")
        for line in path.read_text(encoding="utf-8").splitlines()
        if line
    ]
    if not lines or "species" not in lines[0]:
        return []
    i = lines[0].index("species")
    return sorted({r[i] for r in lines[1:] if len(r) > i and r[i] != "n/a"})


class PrimeUmbrella(CompositeDataset):
    """`bx prime`: the PRIME-DE collections (`COLLECTIONS`)."""

    name = "prime"
    folder = "PRIME-DE"
    title = "PRIME-DE (every collection)"

    @property
    def help(self):
        """Help of the umbrella."""
        return HELP.format(
            sites=", ".join(COLLECTIONS),
            page=PAGE,
            licences=licence_expression(
                c.licence for c in COLLECTIONS.values()
            ),
        )

    def member_names(self):
        """Every collection: `<site>` -> `prime-<site>`."""
        return {site: c.name for site, c in COLLECTIONS.items()}

    def site_aliases(self):
        """`prime-<site>`, and the other names of each collection."""
        out = super().site_aliases()
        for site, c in COLLECTIONS.items():
            out.update({alias: site for alias in c.aliases})
        return out

    def in_all_sites(self, site):
        """Encrypted collections are harvested only when named."""
        return COLLECTIONS[site].access == "public"

    def member_columns(self, site, description):
        """`species` and `license` of the collection."""
        c = COLLECTIONS[site]
        return {"species": c.default_species, "license": c.licence}

    def column_help(self):
        """`species` too."""
        return {**super().column_help(), "species": STANDARD["species"]}

    def info_header(self):
        """Columns of `info_row`."""
        return ("site", "command", "species", "license", "access", "title")

    def info_row(self, site):
        """Site, command, species, licence, access, title."""
        c = COLLECTIONS[site]
        return (
            site,
            c.name,
            ", ".join(c.species_names),
            c.licence,
            c.access,
            c.title,
        )

    def description(self, members):
        """The merged description: what to cite, PRIME-DE first."""
        out = super().description(members)
        out["Name"] = f"PRIME-DE: {len(members)} collection" + (
            "s" if len(members) != 1 else ""
        )
        own = [
            f"{COLLECTIONS[s].name}: "
            + "; ".join(
                c.text.rstrip(".") + (f" ({c.url})" if c.url else "")
                for c in COLLECTIONS[s].citations
            )
            for s in members
            if COLLECTIONS[s].citations
        ]
        out["HowToAcknowledge"] = (
            f"Cite the PRIME-DE data descriptor: "
            f"{PRIME_DE.text.rstrip('.')} ({PRIME_DE.url})"
            + (
                f", and the publications of the collections ({'. '.join(own)})"
                if own
                else ""
            )
            + ". Acknowledge each contributing site as its INDI page "
            "asks: "
            + ", ".join(
                f"{COLLECTIONS[s].name} ({COLLECTIONS[s].url})"
                for s in members
            )
            + "."
        )
        out["ReferencesAndLinks"] = list(
            dict.fromkeys([PAGE, *out.get("ReferencesAndLinks", ())])
        )
        return out

    def readme(self, layout, members, codes=None):
        """The collections it holds: species, subjects, licence, page."""
        lines = [
            "# PRIME-DE",
            "",
            "The PRIMatE Data Exchange (PRIME-DE, INDI) is a resource of "
            "non-human primate MRI, contributed by laboratories as "
            "*collections* (" + PAGE + "). This folder holds "
            f"{len(members)} of them, each converted by brainspresso "
            "(`bx prime-<site>`).",
            "",
            "| Site | Collection | Species | Subjects | License | Page |",
            "|------|------------|---------|----------|---------|------|",
        ]
        for site, child in members.items():
            c = COLLECTIONS[site]
            # (a derivatives collection: the subjects of its derivative
            # dataset, its raw dataset has none)
            folder = (
                Path(child.derivative(c.afni_name).root)
                if c.kind == "derivative"
                else Path(child.raw)
            )
            n = (
                len([p for p in folder.glob("sub-*") if p.is_dir()])
                if folder.is_dir()
                else 0
            )
            licence = member_description(child).get("License", c.licence)
            # (a mixed collection: its species, whatever its table knows)
            found = sorted(
                set(species_of(child))
                | set(c.species_names if c.mixed else ())
            )
            species = ", ".join(f"*{x}*" for x in found or c.species_names)
            lines.append(
                f"| {site} | {c.title} | {species} | "
                f"{n or c.sample or '-'} | {licence} | "
                f"[{c.page}]({INDI_PAGES}/{c.page}) |"
            )
        licences = [
            member_description(child).get("License", COLLECTIONS[site].licence)
            for site, child in members.items()
        ]
        lines += [
            "",
            "## Terms of use",
            "",
            f"License: {licence_expression(licences) or '-'}. Each "
            "collection has its own license and terms, in the README and "
            "`dataset_description.json` of its dataset; the column "
            "`license` of `participants.tsv` gives that of each subject. "
            "INDI asks users to register with NITRC and with the 1000 "
            "Functional Connectomes Project before using PRIME-DE data.",
            "",
            "## How to cite",
            "",
            "Cite the PRIME-DE data descriptor, and acknowledge each "
            "contributing site as its page asks:",
            "",
            f"* {PRIME_DE.text} {PRIME_DE.url}",
            "",
            "## Layout",
        ]
        lines += self.layout_notes(layout, codes)
        return "\n".join(lines) + "\n"
