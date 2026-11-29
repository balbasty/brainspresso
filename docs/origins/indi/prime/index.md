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
| [`prime-ecnu`](ecnu.md) | East China Normal University (Kwok) | *Macaca mulatta* | 4 | T1w, T2w, rest, DWI | CC BY-NC-SA 4.0 |
| [`prime-ecnu-chen`](ecnu-chen.md) | East China Normal University (Chen) | *Macaca mulatta* | 10 | T1w | CC BY-NC-SA 4.0 |
| [`prime-ion`](ion.md) | Institute of Neuroscience | *Macaca fascicularis*, *Macaca mulatta* | 8 | T1w, fMRI, field maps | CC BY-NC-SA 4.0 |
| [`prime-mcgill`](mcgill.md) | McGill University | *Macaca fascicularis*, *Macaca mulatta* | 3 | T1w, T2w | CC BY-NC-SA 4.0 |
| [`prime-mountsinai-p`](mountsinai-p.md) | Mount Sinai School of Medicine (Philips) | *Macaca fascicularis*, *Macaca mulatta* | 9 | T1w, T2w, fMRI, field maps, DWI | CC BY-NC-SA 4.0 |
| [`prime-mountsinai-s`](mountsinai-s.md) | Mount Sinai School of Medicine (Siemens) | *Macaca mulatta* | 6 (5 in the table) | T1w, T2w, DWI | CC BY-NC-SA 4.0 |
| [`prime-newcastle`](newcastle.md) | Newcastle University | *Macaca mulatta* | 14 | T1w, T2w, fMRI | CC BY-NC-SA 4.0 |
| [`prime-nin`](nin.md) | Netherlands Institute for Neuroscience | *Macaca mulatta* | 2 | T1w, T2w, fMRI, field maps | CC BY-NC-SA 4.0 |
| [`prime-nki`](nki.md) | Nathan Kline Institute | *Macaca mulatta* | 2 | T1w, fMRI | CC BY-NC-SA 4.0 |
| [`prime-oxford-pm`](oxford-pm.md) | University of Oxford (post-mortem) | *Macaca mulatta* | 6 | DWI | CC BY-NC-SA 4.0 |
| [`prime-princeton`](princeton.md) | Princeton NA&P Lab | *Macaca mulatta* | 2 | T1w, T2w, fMRI, field maps, DWI | CC BY-NC-SA 4.0 |
| [`prime-sbri`](sbri.md) | Stem Cell and Brain Research Institute | *Macaca fascicularis*, *Macaca mulatta* | 22 | T1w, T2w, fMRI | CC BY-NC-SA 4.0 |
| [`prime-ucdavis`](ucdavis.md) | University of California, Davis | *Macaca mulatta* | 19 | T1w, T2w, fMRI, field maps, DWI | CC BY-NC-SA 4.0 |
| [`prime-uminn`](uminn.md) | University of Minnesota | *Macaca mulatta* | 2 | T1w, T2w, fMRI, field maps, DWI | CC BY-NC-SA 4.0 |
| [`prime-uwo`](uwo.md) | University of Western Ontario | *Macaca mulatta* | 12 | T1w, T2w, fMRI | CC BY-NC-SA 4.0 |

Subjects and modalities are those of the INDI pages. Except for the two ECNU
collections, the file names were checked on the first members of each archive
only (its first 32 MB); each page says which keys come from the INDI page
alone. The other collections, and a `bx prime` command that organises them as
one multi-site dataset, are planned.

## Harvest

`bx prime-<site> harvest` downloads, anonymously:

* `raw`: the archive of the collection, whole, to `sourcedata/` (a
  collection's archive cannot be split by subject). An interrupted download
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
  INDI page. If that table was not harvested, or no longer reads as
  expected, a curated copy is used instead (see below). Collections whose
  page has no table always use the curated copy. Subjects on disk that no
  table lists get a row with their species;
* says what you should know (a table missing or changed, members of the
  archive that were skipped) in a "notes" row of the progress table, and
  again in a list printed after it.

### Curated tables

The curated participants tables are under the license of their collections
(CC BY-NC-SA 4.0), not under that of brainspresso, so they are a package of
their own, `brainspresso-prime-data` (the `prime-data` extra):

```shell
pip install ./packages/brainspresso-prime-data     # from a checkout
pip install "brainspresso[prime-data]"              # once it is published
```

Without it, a collection whose page table cannot be read lists the subjects
on disk with their species only (and the facts its page gives for all of
them, such as "all male"), with a note that names the extra.

`--keys` selects `meta` and the image keys of the collection (`T1w`, `T2w`,
`bold`, `dwi`...); `--sub` and `--ses` select subjects and sessions, as for
other datasets. A `--sub` that no archive holds is an error. With bundled
archive indexes, harvest also takes `--sub`, and skips the archives (parts)
that hold no selected subject (see
[archive indexes](../../../guide/harvest.md#archive-indexes)).

## Terms of use

Each collection has its own license, shown on its page and in its
`dataset_description.json`: for most of them, the standard INDI policy,
[CC BY-NC-SA 4.0](https://creativecommons.org/licenses/by-nc-sa/4.0/), which
prohibits commercial use. INDI asks users to register with NITRC and with the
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
