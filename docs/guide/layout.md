# Layout on disk

Every dataset lives in its own folder below the root given on the command line:
`bx ixi harvest /data` writes to `/data/IXI/`, and `bx openneuro harvest
ds000224 /data` to `/data/OpenNeuro/ds000224/`. `--out` sets the dataset folder
directly and ignores the root.

## Study layout (default)

By default, the dataset folder is a BIDS *study* dataset
(`DatasetType: "study"`, BIDS 1.10.1 and later). The raw BIDS dataset is kept
in `rawbids/`, next to the source data and the derivatives:

```
IXI/
├── dataset_description.json      DatasetType "study"
├── sourcedata/                   harvested files (archives, folders, metadata)
├── rawbids/                      raw BIDS dataset (DatasetType "raw")
│   ├── dataset_description.json
│   ├── README  participants.tsv  participants.json  .bidsignore
│   ├── phenotype/
│   └── sub-002/anat/sub-002_T1w.nii.gz ...
├── derivatives/<pipeline>/       derivative datasets
└── .brainspresso/                manifest, pristine tables, task state
```

Each derivative dataset points back to the raw data through
`SourceDatasets: [{"URL": "../../rawbids/"}]`.

An existing dataset keeps the layout it has. A dataset may declare another
default for new folders, used when no `--layout` is given (command line, config
file or `BRAINSPRESSO_OPT_LAYOUT`): `bx <dataset> info` and the `--layout` help
show it.

## Flat layout

With `--layout flat`, the dataset folder is the raw BIDS dataset itself, as in
most BIDS datasets found online. `sourcedata/`, `derivatives/` and
`.brainspresso/` are then subfolders of it:

```
IXI/
├── dataset_description.json      DatasetType "raw"
├── participants.tsv
├── sub-002/anat/sub-002_T1w.nii.gz ...
├── sourcedata/
├── derivatives/<pipeline>/
└── .brainspresso/
```

## Choosing a layout

The layout is recorded in `.brainspresso/manifest.json` by the first `harvest`
or `roast`. Later commands reuse it and refuse a different `--layout`. When
there is no manifest, the layout is detected from the files.

Multi-site INDI projects also accept `--layout sites`, which writes one BIDS
dataset per site. See [INDI](../origins/indi/index.md#multi-site-projects).

## Datasets made of other datasets

`bx prime` organises datasets of their own, the PRIME-DE collections
(`bx prime-<site>`), as the sites of one dataset. Its default layout is
`sites`, and its site folders *are* the folders of the collections: `bx
prime-ecnu harvest /data` and `bx prime harvest /data --site ecnu` both write
`/data/PRIME-DE/ecnu/`, and each command sees what the other made.

```
PRIME-DE/                         not a BIDS dataset
├── README                        the collections, their species and licenses
├── participants.tsv              every subject on disk (site, species, license)
├── ecnu/                         = bx prime-ecnu (a study or flat dataset)
├── ecnu-chen/                    = bx prime-ecnu-chen
└── .brainspresso/
```

With `--layout study` or `--layout flat`, the umbrella is one BIDS dataset of
every collection. Each collection is then a dataset of its own in
`sourcedata/<site>/` (its archives and its BIDS tree), and `roast` merges the
collections into one raw dataset. Subject labels stay those of each
collection, unless two collections share a label: those collections get a site
code (`sub-ecnuchen032209`), decided the first time a collection is merged and
then kept, so that adding a collection never renames the subjects already
merged. `participants.tsv` has the columns `site`, `species` and `license`, and
`dataset_description.json` the license of every collection merged, as an SPDX
expression (`CC-BY-NC-SA-4.0 AND CC-BY-4.0`).

!!! note "Images are stored once"
    In a merged layout, the images of the merged raw dataset are *hard links*
    of the images of `sourcedata/<site>/`: two names of one file, which takes
    the disk space of one. Where the filesystem has no hard links, or
    `sourcedata/` is on another filesystem (FAT/exFAT drives, some network
    shares), they are copies. Sidecars, tables, `bval`/`bvec` and other small
    text files are always copies. brainspresso never writes into a linked
    file: a roast that rewrites one (`--if-exists overwrite`) writes a new
    file in its place, and the collection's file stays as it was. A program
    that edits an image *in place* (most image writers truncate and rewrite
    the file they are given) changes it under both names: save edited
    images under a new name (a roast links a merged image that is not
    its collection's file again, unless `--if-exists skip`).

## The `.brainspresso/` folder

This folder holds brainspresso's own records. Do not edit it by hand.

| Path | Contents |
|------|----------|
| `manifest.json` | Layout, harvest history, and for hosted datasets the snapshot, filters, files, URLs and checksums |
| `orig/` | Untouched copies of tables that brainspresso rewrites (`participants.tsv`, `*_sessions.tsv`, `*_scans.tsv`) |
| `sites.json` | Site codes of a merged umbrella (`bx prime --layout study`) |
| `replaced/` | Backups of files replaced by `roast --if-exists update` |
| `locks/`, `runs/` | Lock files and records of running commands (see [Concurrency](concurrency.md)) |

## Migrating older datasets

Earlier versions of brainspresso wrote the raw data to `<DS>/rawdata/`.
`scripts/migrate_layout.py` converts such a dataset to the study or the flat
layout.
