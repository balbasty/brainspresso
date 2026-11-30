# PRIME-DE

The [PRIMatE Data Exchange](https://fcon_1000.projects.nitrc.org/indi/indiPRIME.html)
(PRIME-DE) is the INDI resource of non-human primate MRI: about thirty
*collections*, each contributed by one laboratory, of anatomical,
functional and diffusion MRI of macaques and other primates, most of them
anaesthetised. INDI stores each collection as one archive (a few as several)
on the public `fcp-indi` bucket, `s3://fcp-indi/data/Projects/INDI/PRIME/`.

brainspresso makes **one dataset per collection**, `bx prime-<site>`, in
`PRIME-DE/<site>/`: they are listed in their own panel of `bx --help`
("PRIME-DE collections"). The collections supported so far:

| Command | Collection | Species | Subjects | Modalities | License |
|---------|------------|---------|----------|------------|---------|
| [`prime-amu`](amu.md) | Aix-Marseille Université | *Macaca mulatta* | 4 | T1w, T2w, DWI | CC BY-NC-SA 4.0 |
| [`prime-caltech`](caltech.md) | California Institute of Technology | *Macaca mulatta* | 2 | fMRI | CC BY-NC-SA 4.0 |
| [`prime-carmen-lyon`](carmen-lyon.md) | Université de Lyon - CarMeN Laboratory | *Macaca fascicularis* | 20 | T1w, T2w, DWI (encrypted) | Data usage agreement |
| [`prime-ecnu`](ecnu.md) | East China Normal University (Kwok) | *Macaca mulatta* | 4 | T1w, T2w, rest, DWI | CC BY-NC-SA 4.0 |
| [`prime-ecnu-chen`](ecnu-chen.md) | East China Normal University (Chen) | *Macaca mulatta* | 10 | T1w | CC BY-NC-SA 4.0 |
| [`prime-georgetown`](georgetown.md) | Georgetown University | *Macaca mulatta* | 2 | derivatives: underlay, D99 atlas, statistical maps | CC BY-NC-SA 4.0 |
| [`prime-ion`](ion.md) | Institute of Neuroscience | *Macaca fascicularis*, *Macaca mulatta* | 8 | T1w, fMRI, field maps | CC BY-NC-SA 4.0 |
| [`prime-iscmj`](iscmj.md) | Institut des Sciences Cognitives Marc Jeannerod | *Macaca mulatta*, *Macaca fascicularis* | 8 (5 on its page) | T1w, fMRI | CC BY-NC-SA 4.0 |
| [`prime-lyon`](lyon.md) | Lyon Neuroscience Research Center | *Macaca mulatta* | 4 | T1w, T2w, fMRI | CC BY-NC-SA 4.0 |
| [`prime-madi700`](madi700.md) | MADI@700 (University of Bordeaux) | *Macaca fascicularis* | 9 | T1w, T2w, DWI, field maps (and derivatives) | CC BY-SA 4.0 |
| [`prime-mcgill`](mcgill.md) | McGill University | *Macaca fascicularis*, *Macaca mulatta* | 3 | T1w, T2w | CC BY-NC-SA 4.0 |
| [`prime-mountsinai-p`](mountsinai-p.md) | Mount Sinai School of Medicine (Philips) | *Macaca fascicularis*, *Macaca mulatta* | 9 | T1w, T2w, fMRI, field maps, DWI | CC BY-NC-SA 4.0 |
| [`prime-mountsinai-s`](mountsinai-s.md) | Mount Sinai School of Medicine (Siemens) | *Macaca mulatta* | 6 (5 in the table) | T1w, T2w, DWI | CC BY-NC-SA 4.0 |
| [`prime-neurospin`](neurospin.md) | NeuroSpin | *Macaca mulatta* | 10 (3 in the table of collections) | T1w, fMRI, DWI | CC BY-NC-SA 4.0 |
| [`prime-newcastle`](newcastle.md) | Newcastle University | *Macaca mulatta* | 14 | T1w, T2w, fMRI | CC BY-NC-SA 4.0 |
| [`prime-nimh`](nimh.md) | National Institute of Mental Health (Leopold & Russ) | *Macaca mulatta* | 3 | T1w, T2w, fMRI (encrypted) | Data usage agreement |
| [`prime-nimh-ct`](nimh-ct.md) | National Institute of Mental Health (Messinger) | *Macaca mulatta* | 3 | T1w, fMRI (encrypted) | Data usage agreement |
| [`prime-nin`](nin.md) | Netherlands Institute for Neuroscience | *Macaca mulatta* | 2 | T1w, T2w, fMRI, field maps | CC BY-NC-SA 4.0 |
| [`prime-nki`](nki.md) | Nathan Kline Institute | *Macaca mulatta* | 2 | T1w, fMRI | CC BY-NC-SA 4.0 |
| [`prime-ohsu`](ohsu.md) | Oregon National Primate Research Center, Oregon Health and Science University | *Macaca mulatta* | 2 | T1w, T2w, fMRI, field maps | CC BY-NC-SA 4.0 |
| [`prime-oxford`](oxford.md) | University of Oxford | *Macaca mulatta* | 20 | T1w, fMRI (encrypted) | CC BY-NC-SA 4.0 and an agreement |
| [`prime-oxford-pm`](oxford-pm.md) | University of Oxford (post-mortem) | *Macaca mulatta* | 6 | DWI | CC BY-NC-SA 4.0 |
| [`prime-princeton`](princeton.md) | Princeton NA&P Lab | *Macaca mulatta* | 2 | T1w, T2w, fMRI, field maps, DWI | CC BY-NC-SA 4.0 |
| [`prime-rochester`](rochester.md) | University of Rochester Medical Center | *Macaca fascicularis* | 3 | T1w, fMRI, field maps | CC BY-NC-SA 4.0 |
| [`prime-rockefeller`](rockefeller.md) | Rockefeller University | *Macaca mulatta*, *Macaca fascicularis* | 6 | T1w, fMRI, field maps | CC BY-NC-SA 4.0 |
| [`prime-sbri`](sbri.md) | Stem Cell and Brain Research Institute | *Macaca fascicularis*, *Macaca mulatta* | 22 | T1w, T2w, fMRI | CC BY-NC-SA 4.0 |
| [`prime-ucdavis`](ucdavis.md) | University of California, Davis | *Macaca mulatta* | 19 | T1w, T2w, fMRI, field maps, DWI | CC BY-NC-SA 4.0 |
| [`prime-ucdavis-amaral`](ucdavis-amaral.md) | University of California, Davis (Amaral and Bennett) | *Macaca mulatta* | 56 (47 in the table) | T1w, T2w, field maps, DWI (encrypted) | CC BY-NC-SA 4.0 |
| [`prime-uminn`](uminn.md) | University of Minnesota | *Macaca mulatta* | 2 | T1w, T2w, fMRI, field maps, DWI | CC BY-NC-SA 4.0 |
| [`prime-utrecht`](utrecht.md) | NIN Primate Brain Bank / Utrecht University | 40 species, from lemurs to great apes | 51 | T1w (post-mortem) | CC BY-NC-SA 4.0 |
| [`prime-uwmadison`](uwmadison.md) | University of Wisconsin–Madison | *Macaca mulatta* | 592 | T1w, fMRI, DWI, field maps | CC BY-NC-SA 4.0 |
| [`prime-uwo`](uwo.md) | University of Western Ontario | *Macaca mulatta* | 12 | T1w, T2w, fMRI | CC BY-NC-SA 4.0 |

Subjects and modalities are those of the INDI pages. Except for the two ECNU
collections and Rochester, the file names were checked on the first members of
each archive only (its first 32 MB; for UW-Madison, the first 4 MB of three of
its parts); each page says which keys come from the INDI page alone. The collections whose INDI page has no table (Caltech, ECNU (Chen),
ISCMJ, Lyon, NeuroSpin, OHSU, Rockefeller) have a curated participants table
that lists the subjects of their listing (for all but ECNU (Chen), the sampled
subjects); the roast adds the others, with the species and what the page says
of every subject. ISCMJ and Rockefeller hold two species and no source says
which subject is of which: their `species` is `n/a` (the roast says so in a
note). Rochester and UW-Madison have their BIDS tree at the root of their
archives; UW-Madison is in 30 parts, and its participants table is the one of
its first part (which wins over the page table). MADI@700 has its BIDS tree in
a `MADI@700/` folder, with macOS metadata files (dropped), its own
participants table, and derivatives (brain masks, the Versaflow diffusion
pipeline, the MADI@700 template), roasted with `--keys derivatives`; its
archive's description says CC BY-SA 4.0, its page CC BY 4.0. Utrecht holds
51 post-mortem brains of 40 primate species: its subject labels hold the
species (`sub-032224PanTroglodytesTroglodytes` becomes `sub-032224`, species
*Pan troglodytes troglodytes*). Georgetown holds derivatives only, and five collections are
encrypted (both below). The other collections are planned. `bx prime`
organises them as one multi-site dataset (below).

## Harvest

`bx prime-<site> harvest` downloads, anonymously:

* `raw`: the archive of the collection, whole, to `sourcedata/` (a
  collection's archive cannot be split by subject; a collection in parts,
  UW-Madison, is downloaded part by part, and takes `--sub`: with archive
  indexes, only the parts that hold a selected subject are downloaded). An interrupted download
  resumes from the partial file; `--if-exists refresh` downloads an archive
  again when its size or date on the bucket changed.
* `meta`: the participants table of the collection's INDI page, if it has one,
  to `sourcedata/phenotype/`.

```shell
bx prime-ecnu harvest /data
bx prime-ecnu roast /data
```

## Conversion

The archives are already close to BIDS (`site-<name>/sub-<label>/ses-<label>/
<datatype>/...`). The roast:

* copies the images (and `bval`/`bvec`) as they are, after repairing their
  names: entities written with an underscore (`run_1` becomes `run-1`) and
  entities out of order;
* repairs the sidecars of the archive (numbers written as text, misspelt keys
  such as `MagneticFieldStrenth`, `TE`/`TI` in seconds) and adds the
  `TaskName` that BIDS requires to functional sidecars, from the task entity
  of the file name; a functional image without `RepetitionTime` takes that of
  its NIfTI header;
* writes a curated `dataset_description.json` (license, investigators,
  acknowledgements, funding, ethics approval, references) and `README`
  instead of the minimal ones of the archive;
* writes `participants.tsv` with the columns `species` (BIDS assumes humans
  otherwise), `sex`, `age` (years) and `weight` (kg), from the table of the
  INDI page (UW-Madison: from the archive's own table, its cells unquoted,
  with `species`). If that table was not harvested, or no longer reads as
  expected, a curated copy is used instead (see below). Collections whose
  page has no table always use the curated copy. Subjects on disk that no
  table lists get a row with their species; rows of subjects that the
  archive does not hold are not written (a note names them), and the
  sessions tables (a page table per session, such as NKI's) have the
  sessions on disk only;
* says what you should know (a table missing or changed, members of the
  archive that were skipped) in a "notes" row of the progress table, and
  again in a list printed after it.

### Curated tables

The curated participants tables are under the license of their collections
(CC BY-NC-SA 4.0, or the data usage agreement of NIMH and CarMeN; CC BY-SA
4.0 for MADI@700), not under that of brainspresso, so they are in the
[data packages](../../../licences.md): `brainspresso-data-nc` (the `data-nc`
extra, non-commercial) and `brainspresso-data-open` (the `data-open` extra:
MADI@700). They replace `brainspresso-prime-data`, which (like the
`prime-data` extra) installs both once they are published, not from a
checkout:

```shell
pip install ./packages/brainspresso-data-nc ./packages/brainspresso-data-open  # from a checkout
pip install "brainspresso[data]"        # once they are published
```

Without them, a collection whose page table cannot be read lists the subjects
on disk with their species only (and the facts its page gives for all of
them, such as "all male"), with a note that names the extra.

`--keys` selects `meta` and the image keys of the collection (`T1w`, `T2w`,
`bold`, `dwi`...), and `derivatives` for a collection whose archive holds
derivatives (MADI@700: not roasted by default); `--sub` and `--ses` select subjects and sessions, as for
other datasets. A `--sub` that no archive holds is an error. With bundled
archive indexes, harvest also takes `--sub`, and skips the archives (parts)
that hold no selected subject (see
[archive indexes](../../../guide/harvest.md#archive-indexes)).

### A collection of derivatives: Georgetown

The archive of [`prime-georgetown`](georgetown.md) holds no raw image: AFNI
datasets (`.HEAD`/`.BRIK`) of two monkeys, the files of the figures of a
paper. Its roast converts them to NIfTI (`brainspresso.convert.afni`) in the
derivative dataset `derivatives/archakov2020/`, with sidecars from the AFNI
headers (labels and statistics of the volumes, the labels of the atlas in a
`.tsv`) and the participants table; its raw dataset has its README and
description only (no subject). Its keys are `underlay`, `atlas` and `stats`,
and `meta`. The statistical maps (`_stats`) are not
a BIDS suffix yet: the derivative's `.bidsignore` lists them.

### Encrypted collections

Five collections are encrypted on the bucket (`<name>_encrypted.tar.gz`):
[`prime-nimh`](nimh.md), [`prime-nimh-ct`](nimh-ct.md),
[`prime-oxford`](oxford.md), [`prime-carmen-lyon`](carmen-lyon.md) and
[`prime-ucdavis-amaral`](ucdavis-amaral.md). INDI gives the password after a
data usage agreement (NIMH, CarMeN), a click-through agreement (Oxford) or on
request to the investigators (UC Davis, Amaral and Bennett): each page says
how. brainspresso never asks for, stores or sends a password:

* `harvest` downloads the encrypted archive (anonymously, as the others) and
  prints how to get the password and the command that decrypts it, that of
  the PRIME-DE download page (`openssl aes-256-cbc -d -a -in <name>_encrypted.tar.gz
  -out <name>.tar.gz`; openssl asks for the password);
* `roast` reads the archive you decrypted, `<name>.tar.gz` next to the
  encrypted one in `sourcedata/` (or `--decrypted PATH`), and checks that it
  is a gzip archive; without it, it fails with the same instructions. The
  encrypted archive is never read.

Their contents were never seen: their keys are the modalities of the table of
collections of the PRIME-DE page (unverified), the tree may be in any one
folder of the archive, and the roast applies the generic repairs. `bx prime
harvest` leaves them out unless `--site` names them.

## All collections: `bx prime`

`bx prime` is the umbrella of the collections: one multi-site dataset whose
sites are the collections. Each of its commands runs the command of each
collection, with the same options, in the same folders: `bx prime harvest
/data --site ecnu` is `bx prime-ecnu harvest /data`, and writes
`/data/PRIME-DE/ecnu/`. A collection harvested alone is a site of the umbrella,
and a site harvested by the umbrella is the collection's own dataset.

```shell
bx prime info                              # the collections: species, license, access
bx prime harvest /data                     # every public collection
bx prime roast /data --site ecnu ecnu2     # some of them (names or aliases)
bx prime roast /data --keys T1w            # a key that a collection lacks skips it
bx prime compost /data --sourcedata --yes
```

* `--site` takes the names of the collections (`ecnu`), their commands
  (`prime-ecnu`) and the names of their INDI pages (`ecnu2` for
  `ecnu-chen`); `--exclude-site` leaves some out. Without `--site`, a harvest
  harvests every public collection (encrypted ones only when named), and the
  other commands run on the collections on disk.
* `--keys` and `--source` go to the collections that have them. For harvest
  and roast, `--sub` goes to every collection, except those whose archive
  indexes say they hold none of the subjects (indexes that match the archives
  on disk, or on the host); a collection that holds none of them is skipped,
  and a subject that no collection holds is an error. For compost,
  the filters say what is kept in every collection selected, as for other
  datasets with one dataset per site (use `--site`).
* A collection that fails does not stop the others; the command then fails,
  naming each one.
* `bx prime info --site <site>` shows what a collection provides.

### Layouts

The default layout is `sites`: `PRIME-DE/<site>/` is the dataset of each
collection (study or flat, `--layout sites:study|sites:flat`). `PRIME-DE/`
itself is not a BIDS dataset: its `README` lists the collections (species,
subjects, license, page) and its `participants.tsv` every subject on disk,
with the columns `site`, `species` and `license`. Both are rewritten after
every `bx prime` command (a command of one collection alone, `bx
prime-<site>`, leaves them as they are until then).

With `--layout study` or `--layout flat`, `PRIME-DE/` is one BIDS dataset of
the collections. Each collection is then a dataset of its own in
`PRIME-DE/sourcedata/<site>/`, harvested and roasted by its own command, and
the umbrella's roast merges it into one raw dataset:

* images are hard links of those of `sourcedata/<site>/` (stored once; copies
  where the filesystem has no hard links), sidecars and tables are copies (see
  [Layout](../../../guide/layout.md#datasets-made-of-other-datasets));

* subject labels are those of each collection, unless two collections share a
  label: those collections are given a site code, their name without hyphens
  (`sub-ecnuchen032209`). Codes are decided when a collection is first merged
  and recorded (`.brainspresso/sites.json`): a collection added later is coded
  if it collides, and the subjects merged before keep their labels. If two
  collections merged without a code come to share a label (a new subject),
  the roast stops before anything is done, and says which collection needs
  its code and which subject folders would be relabelled. `--sub` takes the
  merged labels, or the labels of the collections;
* `participants.tsv` (and phenotype tables) concatenate those of the
  collections, with `site`, `species` and `license`;
* `dataset_description.json` has the license of each collection merged, as an
  SPDX expression (`CC-BY-NC-SA-4.0 AND CC-BY-4.0`), and the authors,
  funding and references of all of them;
* top-level metadata of a collection (BIDS inheritance: sidecars, `bval`,
  `bvec`, `events.tsv`) is written at the subject level of each of its
  subjects, so that it does not apply to the other collections; its
  `derivatives/` and other folders are not merged (the roast names them).

`compost` of a merged layout composts the merged dataset (merged labels);
`--sourcedata` deletes the collections' archives and their datasets in
`sourcedata/`.

## Terms of use

Each collection has its own license, shown on its page and in its
`dataset_description.json`: for most of them, the standard INDI policy,
[CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/), which
prohibits commercial use. MADI@700 is under CC BY-SA 4.0 (the description of
its archive; its INDI page says CC BY 4.0). INDI asks users to register with NITRC and with the
1000 Functional Connectomes Project (see [INDI](../index.md#access)).

## How to cite

The INDI page asks users to read and cite the PRIME-DE data descriptor, and to
acknowledge the contributing laboratory as its collection page asks (each
dataset's `README` quotes it):

!!! references "References"

    1. Milham MP, Ai L, Koo B, Xu T, Amiez C, Balezeau F, et al.
       *An Open Resource for Non-human Primate Imaging.*
       Neuron **100**(1):61-74.e2, 2018.
       [doi:10.1016/j.neuron.2018.08.039](https://doi.org/10.1016/j.neuron.2018.08.039)
