# Licences

brainspresso is free software under the
[MIT license](https://github.com/balbasty/brainspresso/blob/main/LICENSE). A
few of the files it uses to build BIDS datasets are not its own: tables and
dictionaries copied or transcribed from the datasets, and the lookup tables
of FreeSurfer. These stay under the license of their source, so most of them
are not part of brainspresso: they are in two optional *data packages*, split
by what their licenses allow.

## What each package installs

| Package | Extra | Licenses | Contents |
|---------|-------|----------|----------|
| `brainspresso` | (none) | MIT, with two notices (below) | the code, and the templates written for brainspresso |
| `brainspresso-data-open` | `data-open` | CC BY-SA 3.0, CC BY-SA 4.0, FreeSurfer Software License | IXI demographics and gradient tables, FreeSurfer lookup tables, PRIME-DE MADI@700 participants table |
| `brainspresso-data-nc` | `data-nc` | CC BY-NC-SA 3.0, CC BY-NC-SA 4.0, CC BY-NC (INDI), PRIME-DE data usage agreements, Bullitt (terms not verified) | FCON1000 and Bullitt participants tables, ABIDE phenotype dictionaries, PRIME-DE participants tables |

The data packages are not on PyPI yet: install them from a checkout of the
repository,

```shell
pip install ./packages/brainspresso-data-nc ./packages/brainspresso-data-open
```

or from GitHub,

```shell
pip install "brainspresso-data-open @ git+https://github.com/balbasty/brainspresso#subdirectory=packages/brainspresso-data-open"
pip install "brainspresso-data-nc @ git+https://github.com/balbasty/brainspresso#subdirectory=packages/brainspresso-data-nc"
```

Once they are published, the extras install them: `data-open` (licenses
that allow commercial use), `data-nc` (non-commercial use only) and `data`
(both). The `prime-data` extra and the `brainspresso-prime-data` package
(now empty) are kept for compatibility and install both too; they only
resolve once the data packages are on PyPI (from a checkout, install the two
folders above instead).

```shell
pip install "brainspresso[data-open]"      # once published
pip install "brainspresso[data]"           # once published
```

Each package carries the full text of its licenses (in its
`.dist-info/licenses/` folder), and its `README.md` gives the source and
the attribution of each table.

## Without the data packages

brainspresso works without them. Where a roast would read one of their
files, it says so in a note that names the extra to install, and writes what
it can:

| Dataset | Without | You get |
|---------|---------|---------|
| IXI | `data-open` | `participants.tsv` with the subjects on disk and their site; no dataset-level `dwi.bval`/`dwi.bvec` (each subject keeps its own NITRC table) |
| ABIDE-I, OASIS-1, OASIS-3 (`fs`) | `data-open` | the FreeSurfer derivative without its `atlas-*_dseg.tsv` tables |
| PRIME-DE MADI@700 | `data-open` | if the INDI page table cannot be read: the subjects on disk with their species |
| FCON1000 | `data-nc` | `participants.tsv` with the subjects on disk and their site |
| Bullitt | `data-nc` | `participants.tsv` with the subjects on disk |
| ABIDE-I, ABIDE-II | `data-nc` | the phenotype tables without their data dictionaries (`phenotype/*.json`) |
| PRIME-DE (other collections) | `data-nc` | if the INDI page table cannot be read: the subjects on disk with their species |

A file of the same name in the `sourcedata/` folder of the dataset always
wins (for example the `IXI.xls` of the original release).

## What "non-commercial" means for you

The tables of `brainspresso-data-nc` come from datasets shared for
non-commercial use (Creative Commons *NonCommercial* licenses, data usage
agreements). You may use, share and adapt them for non-commercial purposes
only, with attribution, and, under a *ShareAlike* license, share your
adaptations under the same license. Commercial use needs the permission of the
data providers. The Bullitt table is in this package because the terms of its
dataset have not been verified: treat it as non-commercial until they are.

These are the terms of the tables brainspresso ships. The datasets themselves
(the images you download) have their own terms, whichever package you
install: each page of [Origins](origins/index.md) says which.

## Staying MIT-only

`pip install brainspresso` (with or without the dataset extras, such as
`ixi` or `all`) installs no third-party table but these two, which describe
datasets and are in the package itself:

* the data dictionaries of the OASIS-3 phenotype tables
  (`datasets/oasis/iii/templates/phenotype/`) describe the fields of the forms
  of the NACC Uniform Data Set, of the Knight ADRC codebook and the drug codes
  of NHANES, with their attribution (`LicenseRef-NACC-UDS`);
* the README templates of COBRE and OASIS-1, OASIS-2 and OASIS-3 quote the
  fact sheet of their dataset (`LicenseRef-Fact-Sheet-Quotations`).

The license of the package says so: `MIT AND LicenseRef-NACC-UDS AND
LicenseRef-Fact-Sheet-Quotations` (`License-Expression` of its metadata, with
their texts). Install neither data package to keep everything else MIT;
`brainspresso-data-open` adds licenses that allow commercial use (with
attribution, and ShareAlike for the Creative Commons ones).

## FreeSurfer lookup tables

The lookup tables of FreeSurfer in `brainspresso-data-open`
(`FreeSurferColorLUT.txt`, `colortable_desikan_killiany.txt`,
`Simple_surface_labels2005.txt`, `Simple_surface_labels2009.txt`) are
distributed under the FreeSurfer Software License Agreement, version 1.0:

> All or portions of this licensed product (such portions are the "Software")
> have been obtained under license from The General Hospital Corporation "MGH"
> and are subject to the following terms and conditions:

The full terms follow this sentence in the `freesurfer/LICENSE.txt` file
installed with the tables, and in
[`LICENSES/LicenseRef-FreeSurfer.txt`](https://github.com/balbasty/brainspresso/blob/main/LICENSES/LicenseRef-FreeSurfer.txt)
of the repository.

??? quote "The FreeSurfer Software License Agreement, version 1.0 (with its preface)"

    ```text
    --8<-- "LICENSES/LicenseRef-FreeSurfer.txt"
    ```

## In the repository

Every file of the repository has its license, declared in
[`REUSE.toml`](https://github.com/balbasty/brainspresso/blob/main/REUSE.toml)
(with the texts in `LICENSES/`), and checked by `reuse lint` in CI. Besides
the packages, the protocol printouts of `printouts/` (scanner exports of the
dataset providers, kept for reproducibility) and the BIDS mark of the logo
(CC BY 4.0) are not MIT; none of them is in a package.
