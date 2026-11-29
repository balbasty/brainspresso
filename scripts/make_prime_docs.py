"""
Write the documentation pages of PRIME-DE collections from their
declarations.

```
python scripts/make_prime_docs.py            # write
python scripts/make_prime_docs.py --check    # exit 1 if a page differs
```

One page per collection of `PAGES` (`docs/origins/indi/prime/<site>.md`;
the pilots `ecnu` and `ecnu-chen` have pages written by hand): the facts
of its declaration (`collections.py`), the species of its page table
(`packages/brainspresso-prime-data/pages/`), its contents from the
listing of its archive (`tests/data/prime/<site>.txt`, a sample of its
first members for most collections), and the notes below (archive size,
what the conversion repairs).
"""
import argparse
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))   # (this checkout, not an installed copy)

from brainspresso.datasets.indi.prime.collections import (  # noqa: E402
    COLLECTIONS,
)
from brainspresso.datasets.indi.prime.phenotype import (  # noqa: E402
    STANDARD,
    header,
    read_page,
    session_header,
)

DOCS = ROOT / "docs" / "origins" / "indi" / "prime"
#: The tables of the INDI pages, verbatim
TABLES = ROOT / "packages" / "brainspresso-prime-data" / "pages"
#: Listings of the archives (names of their members)
LISTINGS = ROOT / "tests" / "data" / "prime"

#: Words of the keys
MODALITIES = {"T1w": "T1w", "T2w": "T2w", "bold": "fMRI", "dwi": "DWI",
              "fmap": "field maps", "FLAIR": "FLAIR", "PDw": "PDw",
              "T2star": "T2*w", "MP2RAGE": "MP2RAGE"}

#: Collections with a generated page -> (archive size in bytes on the
#: bucket, 2026-11-29; conversion notes, Markdown)
PAGES = {
    "amu": (816921194, (
        "The table of the INDI page gives dates of birth but no scan "
        "dates: `age` is `n/a`, the dates are kept (`date_of_birth`, as "
        "written on the page).")),
    "ion": (1132696804, (
        "The names of the archive carry a pseudo-entity, "
        "`qcq-SiemensTimTrioAC88`, which is dropped: the `scanner` column "
        "of the participants table gives the scanner of each subject (Trio, "
        "or AC88 with the head-only gradient insert). Should a session hold "
        "two images that differ only by it, the roast fails for the second "
        "one, naming both members (no name is guessed). Its species are "
        "those of the page table (rhesus and cynomolgus).")),
    "mcgill": (653862026, (
        "Entities written with an underscore (`run_1`) take their dash. "
        "The species of the page table (`Macaca mulatta (Rhesus)`) are "
        "written as binomial names.")),
    "mountsinai-p": (6573394439, (
        "No repair of the file names was needed in the sampled members.")),
    "mountsinai-s": (7578638328, (
        "The MP2RAGE inversions are named with two `acq` entities "
        "(`acq-mp2rage_acq-inv1_run-1_T1w`), and their sidecars with an "
        "underscore (`acq_mp2rage_acq-inv1`, which would not pair with the "
        "image): both become one entity, `acq-mp2rageinv1`. The sidecars "
        "do not have the fields of the BIDS `MP2RAGE` suffix, so the images "
        "keep `T1w`. The page says 6 monkeys; its table lists 5.")),
    "newcastle": (4955445907, (
        "Subjects have one or two sessions. `NA` weights of the page table "
        "are `n/a`; the `awake` column says whether the animal was scanned "
        "awake.")),
    "nin": (5308028179, (
        "Entities written with an underscore (`run_1`, also in the field "
        "maps) take their dash. The phase-difference sidecars of the "
        "archive are empty (`{}`): neither the archive nor the page gives "
        "the `EchoTime1` and `EchoTime2` that BIDS requires. The page "
        "table gives ranges (`5 - 6 years`): `age` and `weight` are `n/a` "
        "for a range, the text is kept (`age_text`, `weight_text`).")),
    "nki": (16183013901, (
        "`run_1_ce-mion` becomes `ce-mion_run-1` (dash and entity order). "
        "The page's table of sessions (`nki_mion.csv`) gives "
        "`sub-<label>/sub-<label>_sessions.tsv`, with a `mion` column "
        "(whether the session used the contrast agent MION). The first "
        "subject, `sub-032144`, has the label of the first subject of "
        "[`prime-princeton`](princeton.md).")),
    "princeton": (4609968254, (
        "The first subject of the archive is `sub-032144`, the label of "
        "the first subject of [`prime-nki`](nki.md), while the page table "
        "lists `032114` and `032115`: a typo or a collision of labels, "
        "which only a full listing of both archives settles. Labels are "
        "kept as they are, and a subject on disk that the table does not "
        "list gets a row with its species only. `sex` is `M` for every "
        "subject (the page: both male); the dates of birth are kept "
        "(`date_of_birth`, no scan date: no age).")),
    "sbri": (1450573359, (
        "The page table writes the species `Mmulatta` and `Mfascicularis`, "
        "the sex `m`/`f`, missing weights `NA`: read as binomial names, "
        "`M`/`F` and `n/a`. Its ages are those of the scan.")),
    "ucdavis": (29137474741, (
        "No repair of the file names was needed in the sampled members. "
        "The archive is the largest public PRIME-DE archive.")),
    "uminn": (3345612017, (
        "The page table gives the age `over 10 y.o` (`age` is `n/a`, the "
        "text is kept, `age_text`) and the species `Macaque` of one "
        "subject (rhesus, as the page says).")),
    "uwo": (16879707093, (
        "The MP2RAGE images are named `acq-mp2rage`, their sidecars "
        "`acq_mp2rage` (which would not pair with the image): the sidecars "
        "take the dash. Some sidecars are empty (`{}`).")),
    "oxford-pm": (6211597392, (
        "Brains scanned post-mortem: the participants table has the age "
        "at death (`age_at_death`) instead of an age at the scan. The "
        "INDI page calls the download encrypted; the archive on the "
        "bucket is a plain gzip archive.")),
    "caltech": (4331445620, (
        "No repair of the file names was needed in the sampled members, "
        "which have no JSON sidecar: `TaskName` comes from the task entity "
        "(`movie`) and `RepetitionTime` from the NIfTI header.")),
    "lyon": (1128349271, (
        "No repair of the file names was needed in the sampled members "
        "(dcm2niix sidecars). The page gives the age range `5-12` without "
        "a unit (`age` is `n/a`).")),
    "neurospin": (12439420165, (
        "The sampled functional sidecar has the misspelt keys "
        "`MagneticFieldStrenth` and `ManufacturesModelName`, which take "
        "their BIDS names. The page says 10 monkeys (2 female, 8 male, "
        "not said which), the table of collections of the PRIME-DE page "
        "3.")),
    "ohsu": (9970004912, (
        "No repair of the file names was needed in the sampled members, "
        "which have no JSON sidecar.")),
    "iscmj": (20187542359, (
        "The sampled bold is named `rec-realigned_task-rest_run-1_bold`: "
        "its entities are put in the BIDS order (`task-rest_rec-realigned`"
        "). The INDI page of the collection is an unfilled template "
        "(rhesus only, a sample of 5 while its introduction says 8, no "
        "licence): the species, size, scanners and license here are those "
        "of the table of collections of the PRIME-DE page.")),
    "rockefeller": (9074444534, (
        "The sampled T1w sidecar has the keys `TE`, `TI`, `Slice` and "
        "`Resolution`: `TE` and `TI` become `EchoTime` and "
        "`InversionTime`. The page says 5 rhesus and 1 cynomolgus "
        "macaques, all male, without saying which is the cynomolgus.")),
    "rochester": (448946631, (
        "The archive holds the BIDS tree at its root, without a "
        "description or README. Its functional images have no task entity "
        "(`dir-FH_bold`): they take `task-rest` (the page: resting-state). "
        "Every sidecar of the archive is empty (`{}`): `TaskName` comes "
        "from the task entity and `RepetitionTime` from the NIfTI header; "
        "the field maps (`acq-fMRI_dir-<FH|HF>_epi`, reversed phase "
        "encoding) have neither the `PhaseEncodingDirection` nor the "
        "`TotalReadoutTime` that BIDS requires. The page table writes the "
        "species `Macaque fascicularis` (read as *Macaca fascicularis*); "
        "its isoflurane concentrations (`isoflurane`, 1.5 %) are kept as "
        "they are, while the page's prose says 1-1.25 %.")),
    "uwmadison": (167353627382, (
        "The collection is in 30 archives (parts) of 1.2 to 8.5 GB, each "
        "of a range of subjects (`sub-1<nnn>`, site 1, then `sub-2<nnn>`, "
        "site 2), with the BIDS tree at their root and no sessions. Part 1 "
        "starts with the archive's `dataset_description.json` (its "
        "`DatasetDOI`: 10.1016/j.neuron.2019.12.023), `participants.json` "
        "and `participants.tsv`, whose cells are all quoted. Harvest takes "
        "`--sub`: with bundled archive indexes, it downloads only the parts "
        "that hold a selected subject, and part 1 for its tables only when "
        "`meta` is among the wanted keys (no `--keys`, or `--keys meta`; "
        "not `--keys raw`); `--keys meta` alone fetches "
        "part 1 (and the page table). Without indexes, every part is "
        "downloaded, and `--keys meta` alone fetches no part. The page "
        "says that site 1 also provides magnitude and phase field map "
        "images, and recommends the real and imaginary ones (the rounding "
        "of GE phase images).")),
}

# Batches D and E
PAGES.update({
    "madi700": (13873912011, (
        "The archive (`bordeaux24.tar.gz`, 2026-04; not the `BORDEAUX24/` "
        "folder of the bucket, a 2024 pre-release) holds the BIDS tree in "
        "a folder `MADI@700/`, with an AppleDouble file (`._<name>`) for "
        "every member and `.DS_Store` files, written on macOS: they are "
        "dropped. The archive's `participants.tsv` (with `species`, "
        "`age-anat`, `age-dwi`, `weight`) and `participants.json` win. "
        "The archive's own description gives the license *CC BY-SA 4.0*, "
        "while the INDI page says *CC BY 4.0*: the description's, the "
        "stricter, is the one here (which one holds is not settled). Its "
        "derivatives are roasted with `--keys derivatives` (below); in "
        "`bx prime`, the sites layout has them in `PRIME-DE/madi700/"
        "derivatives/`, while the merged layouts (`--layout study|flat`) "
        "do not merge derivatives yet.")),
    "utrecht": (11851162829, (
        "Post-mortem brains of 40 primate species. The subject labels of "
        "the archive hold the species (`sub-032224PanTroglodytesTroglodytes`"
        "): each subject is written with its INDI label (`sub-032224`), "
        "and its species, read from the label (*Pan troglodytes "
        "troglodytes*), is in `participants.tsv`. Labels are decided once "
        "from the whole listing of the archive (its bundled index, else a "
        "listing pass before the extraction): a label without a species "
        "keeps its number, and a label whose INDI label another subject "
        "has keeps the archive's label (a note), so that labels stay "
        "unique; the archive indexes, the curated table and the roast use "
        "the same labels. The bucket also holds "
        "`NINPBBUtrecht.tar.gz` (2018, 600 kB larger), an older copy of "
        "the same archive (their first 8 MB are the same but for folder "
        "dates; their full listings were not compared): `utrecht.tar.gz` "
        "(2019) is the one harvested, and `NINPBBUtrecht`, the name of the "
        "INDI page, is an alias of the collection.")),
})

#: Listings of the derivatives of a collection's archive (names of
#: members), if not in its listing: `<site>-derivatives.txt`
DERIVATIVE_LISTINGS = {
    "madi700": "the `BORDEAUX24/` folder of the bucket (the 2024 "
               "pre-release: the archive's derivatives were not listed)",
}

#: What the listing of a sampled collection shows, if not the first
#: 32 MB of its archive
SAMPLES = {
    "uwmadison": ("the first members of parts 1, 2 and 30 (their first "
                  "4 MB: the tables of part 1, then one T1w image of a "
                  "subject per part)"),
}

#: Collections whose listing is the whole archive (the pilots `ecnu` and
#: `ecnu-chen` have pages written by hand)
FULL = {"ecnu", "ecnu-chen", "rochester"}


def size(n: int) -> str:
    """A size in MB or GB (decimal)."""
    return f"{n / 1e6:.0f} MB" if n < 1e9 else f"{n / 1e9:.1f} GB"


def archives(c) -> str:
    """The archives of a collection (the first and last of its parts)."""
    if c.parts_folder:
        return (f"{len(c.archives)} parts, `{c.archives[0]}` to "
                f"`{c.archives[-1]}`")
    return ", ".join(f"`{a}`" for a in c.archives)


def species_of(c) -> list[str]:
    """Species of a collection (its page tables, else its declaration)."""
    found = []
    for table in c.page_tables():
        if not table.curated:
            rows = read_page(TABLES / table.file, c, table)
            found += [r["species"] for r in rows if r["species"] != "n/a"]
    return list(dict.fromkeys(sorted(found))) or list(c.species_names)


def patterns(c) -> dict[str, list[str]]:
    """BIDS paths of each key in the listing, labels generalised."""
    selection = c.key_aliases().selection()
    out: dict[str, list[str]] = {}
    names = (LISTINGS / f"{c.site}.txt").read_text(encoding="utf-8").split()
    labels = c.labels(names) if c.label_species else None
    for name in names:
        rel = c.remap(tuple(name.split("/")), labels=labels)
        if rel is None or "/" not in rel or not rel.endswith(".nii.gz"):
            continue
        key = selection.key_of(rel)
        rel = re.sub(r"sub-[A-Za-z0-9]+", "sub-<label>", rel)
        rel = re.sub(r"ses-[A-Za-z0-9]+", "ses-<label>", rel)
        rel = re.sub(r"run-[0-9]+", "run-<n>", rel)
        rel = re.sub(r"(acq-[a-z0-9]*inv)[0-9]+", r"\1<n>", rel)
        out.setdefault(key, [])
        if rel not in out[key]:
            out[key].append(rel)
    return out


def derivative_patterns(c) -> dict[str, list[str]]:
    """Folders and names of each derivative, labels generalised."""
    path = LISTINGS / f"{c.site}-derivatives.txt"
    names = path.read_text(encoding="utf-8").split() if path.exists() \
        else []
    out: dict[str, list[str]] = {d.output: [] for d in c.derivatives}
    for name in names:
        found = c.remap_derivative(tuple(name.split("/")))
        if found is None or "/" not in found[1]:
            continue
        derivative, rel = found
        rel = re.sub(r"sub-[A-Za-z0-9]+", "sub-<label>", rel)
        folder, _, file = rel.rpartition("/")
        rel = f"{folder}/{file.split('.', 1)[0]}" \
            if file.startswith("tpl-") else f"{folder}/"
        if rel not in out[derivative.output]:
            out[derivative.output].append(rel)
    return out


def derivatives_section(c) -> list[str]:
    """The section of the derivatives of a collection (none: [])."""
    if not c.derivatives:
        return []
    found = derivative_patterns(c)
    lines = ["", "## Derivatives", "",
             "`--keys derivatives` (not roasted by default) copies the "
             "derivatives of the archive to `derivatives/`, one BIDS "
             "derivative dataset each, with a curated description "
             "(`DatasetLinks` to the raw dataset and to each other), README "
             "and `.bidsignore`:", "",
             "| Dataset | Contents |", "|---------|----------|"]
    for d in c.derivatives:
        paths = found.get(d.output) or []
        cell = (f"{d.title}" + (f" (`derivatives/{d.folder}/` in the "
                                f"archive)" if d.output != d.folder else "")
                + (": " + ", ".join(f"`{p}`" for p in paths) if paths
                   else ""))
        lines.append(f"| `derivatives/{d.output}/` | {cell} |")
    lines += ["", (
        "Files are copied as they are, renamed only where the archive's "
        "name is not a BIDS name and the new one is unambiguous; the "
        "`bids:` URIs of the sidecars (`Sources`) follow the renames. A "
        "file of a space that is not a standard template (`space-orig`, "
        "`space-NMTv2`...) gets the `SpatialReference` that BIDS requires "
        "(" + ", ".join(f"`{k}`: `{v}`" for k, v in c.spaces.items())
        + "). Folders that are not BIDS datatypes, and images whose "
          "REQUIRED `SkullStripped` no source gives, are listed in the "
          "`.bidsignore` of their dataset (they are copied all the same).")]
    if c.site in DERIVATIVE_LISTINGS:
        lines += ["", f"The names above are those of "
                      f"{DERIVATIVE_LISTINGS[c.site]}."]
    return lines


def page(site: str) -> str:
    """The Markdown page of a collection."""
    c = COLLECTIONS[site]
    archive_size, notes = PAGES[site]
    short, url, _ = c.licence_info()
    nc = " non-commercial use" if "NC" in short else ""
    found_species = species_of(c)
    species = ", ".join(f"*{s}*" for s in found_species) \
        if len(found_species) <= 4 else \
        f"{len(found_species)} species ([below](#species))"
    modalities = ", ".join(MODALITIES.get(k, k) for k in c.keys)
    lines = [f"# PRIME-DE: {c.title}", "",
             "<!-- Generated by scripts/make_prime_docs.py from the "
             "declaration of the collection: edit them, not this page. -->",
             "", c.summary, "", '<div class="glance" markdown>', "",
             "| | |", "|---|---|"]
    glance = [
        ("Command", f"`bx {c.name}`"),
        ("Folder", f"`{c.folder}/`"),
        ("Species", species),
        ("Sample", c.sample),
        ("Modalities", modalities),
        ("Scanner", c.scanner),
        ("Access", "Open (S3)" if c.access == "public" else
         "Encrypted archive (a password from INDI)"),
        ("Archive", archives(c) + f" ({size(archive_size)})"),
        ("License", f"{short}," + nc if nc else short),
        ("Website", f"<{c.url}>"),
    ]
    if c.aliases:
        glance.insert(1, ("INDI page name", ", ".join(
            f"`{a}`" for a in c.aliases)))
    lines += [f"| {k} | {v} |" for k, v in glance if v]
    lines += ["", "</div>", "", "## Contents", "",
              "| Key | BIDS files |", "|-----|------------|"]
    found = patterns(c)
    for key in c.keys:
        paths = found.get(key)
        cell = "<br>".join(f"`{p}`" for p in paths) if paths else \
            "listed on the INDI page (not in the sampled members)"
        lines.append(f"| `{key}` | {cell} |")
    if c.derivatives:
        lines.append("| `derivatives` | not roasted by default: see "
                     "[Derivatives](#derivatives) |")
    columns = header(c)[1:]
    meta = f"`participants.tsv`: {', '.join(columns)}" \
        if c.participants != "archive" else \
        "`participants.tsv`: species, and the columns of the archive's table"
    sessions = session_header(c)[1:]
    if sessions:
        meta += (f"; `sub-<label>/sub-<label>_sessions.tsv`: "
                 f"{', '.join(sessions)}")
    lines += [f"| `meta` | {meta} |", ""]
    names = (LISTINGS / f"{c.site}.txt").read_text(encoding="utf-8").split()
    labels = c.labels(names) if c.label_species else None
    label = next(filter(None, (c.subject_of(tuple(n.split("/")), labels)
                               for n in names)), None)
    if label is None:
        raise SystemExit(f"{LISTINGS / f'{c.site}.txt'}: no member of a "
                         f"subject (the listing of {c.name})")
    sidecars = any(n.endswith(".json") and "/" in n for n in names)
    sessions = any("/ses-" in n for n in names)
    lines.append(
        (f"Subject labels have {c.width} digits (`sub-{label}`)"
         if label.isdigit() else f"Subject labels are like `sub-{label}`")
        + (f", session labels {c.session_width} (`ses-001`)." if sessions
           else "; there are no session folders.")
        + (" Images come with their JSON sidecars." if sidecars else
           " The sampled members have no JSON sidecar."))
    if site not in FULL:
        sample = SAMPLES.get(site, "the first members of the archive (its "
                                   "first 32 MB, the first subject or "
                                   "subjects)")
        lines += ["", (
            f"These names are those of {sample}; keys that "
            "they do not show come from the modalities of the INDI page. "
            "The other members are expected to follow the same pattern, "
            "with the generic repairs (see [PRIME-DE](index.md#conversion))."
        )]
    lines += ["", "## Conversion", "", "See [PRIME-DE](index.md#conversion). "
              + notes, ""]
    tables = [p for p in c.phenotypes if not p.curated]
    extras = {col: text for p in c.page_tables("participants")
              if not p.curated for col, (_, text) in p.extra.items()}
    session_extras = [col for p in c.page_tables("sessions")
                      if not p.curated for col in p.extra]
    if c.participants == "archive" and not tables:
        lines.append(
            "The participants table is the archive's own "
            "(`participants.tsv`, with the species), which wins over the "
            "curated copy of the data package, made from the table of the "
            "INDI page ("
            + ", ".join(f"[`{p.file}`]({p.url})" for p in c.phenotypes)
            + ", the same subjects: fetched by harvest, not read).")
    elif c.participants == "archive":
        lines.append(
            "The participants table is the archive's own "
            "(`participants.tsv`, its cells unquoted, with the species), "
            "which wins over the table of the INDI page ("
            + ", ".join(f"[`{p.file}`]({p.url})" for p in tables)
            + ", the same rows): that one is used while the archive of the "
              "tables is not harvested, then the curated copy of the data "
              "package.")
    elif not c.page_tables("participants") and c.label_species:
        lines.append(
            "The INDI page has no table: the participants table is the "
            "curated table of the data package, which lists the subjects "
            "of the sampled members with the species of their label; every "
            "other subject of the archive gets a row with the species of "
            "its label (`n/a` if its label holds none), `n/a` elsewhere.")
    elif not c.page_tables("participants"):
        lines.append(
            "The INDI page has no table: the participants table is the "
            "curated table of the data package, which lists the subjects "
            "of the sampled members with "
            + ("the species `n/a` (the collection holds "
               + " and ".join(f"*{s}*" for s in c.species_names)
               + ", and no source says which subject is of which)"
               if c.mixed else "the species of the page")
            + (" and what the page says of every subject ("
               + ", ".join(f"`{k}`" for k in c.defaults) + ")"
               if c.defaults else "")
            + "; every other subject of the archive gets a row with the "
              "same values, `n/a` elsewhere.")
    else:
        lines.append(
            ("The participants and sessions tables are the tables of the "
             "INDI page (" if len(tables) > 1 else
             "The participants table is the table of the INDI page (")
            + ", ".join(f"[`{p.file}`]({p.url})" for p in tables) + ")"
            + (f", with the column{'s' if len(extras) > 1 else ''} "
               f"{', '.join(f'`{k}`' for k in extras)} "
               "besides " + ", ".join(f"`{k}`" for k in STANDARD) if extras
               else "")
            + (f"; the sessions tables have the column"
               f"{'s' if len(session_extras) > 1 else ''} "
               + ", ".join(f"`{k}`" for k in session_extras)
               if session_extras else "") + ".")
    lines += derivatives_section(c)
    if len(found_species) > 4:
        lines += ["", "## Species", "",
                  f"The {len(found_species)} species of the INDI page:", ""]
        lines += [f"* *{s}*" for s in found_species]
    lines += ["", "## How to cite", "",
              "Cite the [PRIME-DE data descriptor](index.md#how-to-cite)"
              + (" and the publications of the collection" if c.citations
                 else "")
              + ", and acknowledge the collection as its page asks"
              + (":" if c.acknowledgements else ".")]
    if c.acknowledgements:
        lines += [""] + [f"> {line}" for line in wrap(c.acknowledgements)]
    if c.funding:
        lines += ["", "Funding: " + "; ".join(
            f.rstrip(".") for f in c.funding) + "."]
    if c.citations:
        lines += ["", '!!! references "References"', ""]
        for i, cite in enumerate(c.citations, 1):
            text = cite.text + (f" [doi:{cite.doi}]({cite.url})"
                                if cite.doi else "")
            lines.append(f"    {i}. {text}")
    return "\n".join(lines) + "\n"


def wrap(text: str, width: int = 76) -> list[str]:
    """Lines of at most `width` characters (words kept)."""
    lines, line = [], ""
    for word in text.split():
        if line and len(line) + 1 + len(word) > width:
            lines.append(line)
            line = word
        else:
            line = f"{line} {word}" if line else word
    return lines + ([line] if line else [])


def main(argv=None) -> int:
    """Write (or check) the pages."""
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--check", action="store_true",
                   help="exit 1 if a page differs")
    args = p.parse_args(argv)
    stale = []
    for site in PAGES:
        text = page(site)
        path = DOCS / f"{site}.md"
        if args.check:
            if not path.exists() or path.read_text(encoding="utf-8") != text:
                stale.append(path)
            continue
        path.write_text(text, encoding="utf-8", newline="\n")
    if stale:
        print("Out of date (run scripts/make_prime_docs.py): "
              + ", ".join(str(s.relative_to(ROOT)) for s in stale))
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
