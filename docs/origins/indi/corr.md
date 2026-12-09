# CoRR

The *Consortium for Reliability and Reproducibility* (CoRR) gathered
test-retest data from healthy participants at 19 sites, to measure the
reliability and reproducibility of resting-state fMRI and other connectivity
measures. Each participant was scanned at least twice, with intervals ranging
from less than an hour to several months depending on the site. Several sites
also acquired diffusion imaging and perfusion data.

<div class="glance" markdown>

| | |
|---|---|
| Command | `bx corr` |
| Folder | `CoRR/` |
| Population | Healthy participants, 19 sites, test-retest |
| Modalities | T1w, resting-state fMRI, DWI, ASL (depending on the site) |
| Access | Open on S3; NITRC account for the tarballs |
| Hosts | `s3://fcp-indi`, NITRC |
| License | Non-commercial research use ([below](#license)) |
| Website | <https://fcon_1000.projects.nitrc.org/indi/CoRR/html/index.html> |

</div>

## Contents

| Key | Files |
|-----|-------|
| `T1w` | `sub-<label>/ses-<n>/anat/*_T1w.nii.gz` |
| `mp2rage` | `anat/*_inv-<1,2>_part-<mag,phase>_MP2RAGE`, `*_UNIT1`, `*_T1map` (MPG, 7 T) |
| `rest` | `func/*_task-rest[_acq-<x>][_run-<n>]_bold.nii.gz` |
| `task` | `func/*_task-<CHECKERBOARD,BREATHHOLD,EYEMOVEMENT>_acq-<TR>_bold` (NKI), `*_task-msit_bold` and its `events.tsv` (IBA) |
| `dwi` | `dwi/*_dwi.nii.gz`, with `bval`/`bvec` |
| `fmap` | `fmap/*_{magnitude1,magnitude2,phasediff}` (Utah_2) |
| `perf` | `derivatives/corr-scanner/`: the ASL series and CBF map computed by the scanner (HNU_1) |
| `meta`, `pheno` | `participants.tsv`; `phenotype/visits.tsv` |

On harvest, the keys are `raw` and `meta`.

`--site` selects sites by name (`BNU`, `HNU`, `NKI`, ...). Subjects can be
given with or without their leading zeros (`3001` or `0003001`).

## Access

The images are on the public INDI bucket (the default, no login). The
original per-site tarballs are on NITRC (`--source nitrc`), which needs a
NITRC account.

## Conversion

* Subjects keep their CoRR identifier without leading zeros (`0003001` is
  `sub-3001`); sessions are those of the archives. A session with several scans
  of one name has `run-<n>` on all of them.
* The phenotype files list visits (baseline and retests), which are not always
  sessions: some samples retested within a session. All of them are in
  `phenotype/visits.tsv`, the baseline in `participants.tsv`. Codes are spelt
  out (checked against the BIDS copy of the bucket).
* Sidecars come from the protocol printouts of each sample, and are checked
  against each image (slice spacing, repetition time, slice timing). A sidecar
  that does not fit its image only describes the scanner.
* SWU_4: where a diffusion folder has both `dti.nii.gz` and `dti_flipped.nii.gz`
  (35 sessions), the flipped one is used: `dti.nii.gz` is upside down there.
* Not converted: the field maps of MPG (no echo times), the pCASL scans of
  NKI_2 and the physiological recordings of Utah (their parameters and timing
  are not documented).

## Examples

```shell
bx corr info
bx corr harvest /data --site BNU HNU --dry-run
bx corr harvest /data --source nitrc --keys meta
bx corr roast /data --keys T1w rest dwi
```

## License

CoRR states no Creative Commons license. Its [download page](https://fcon_1000.projects.nitrc.org/indi/CoRR/html/_static/downloads.html) says:

> Consistent with the policies of the 1000 Functional Connectome Project, data usage is unrestricted for non-commercial research purposes. As per INDI protocol, we simply require that user register with the NITRC and 1000 Functional Connectomes Project to gain access.

Commercial use is not covered: ask the consortium first.

## How to cite

The consortium asks users to cite the consortium paper and, where applicable,
the paper of each site used. The 7 T test-retest data from the MPI Leipzig has
its own paper.

!!! references "References"

    1. Zuo XN, Anderson JS, Bellec P, Birn RM, Biswal BB, Blautzik J, et al.
       *An open science resource for establishing reliability and reproducibility
       in functional connectomics.*
       Sci Data **1**:140049, 2014.
       [doi:10.1038/sdata.2014.49](https://doi.org/10.1038/sdata.2014.49)
    2. Gorgolewski KJ, Mendes N, Wilfling D, Wladimirow E, Gauthier CJ, Bonnen T, et al.
       *A high resolution 7-Tesla resting-state fMRI test-retest dataset with
       cognitive and physiological measures.*
       Sci Data **2**:140054, 2015.
       [doi:10.1038/sdata.2014.54](https://doi.org/10.1038/sdata.2014.54)

    ??? quote "BibTeX"

        ```bibtex
        @article{zuo2014open,
          author  = {Zuo, X. N. and Anderson, J. S. and Bellec, P. and Birn, R. M. and Biswal, B. B. and Blautzik, J. and others},
          title   = {An open science resource for establishing reliability and reproducibility in functional connectomics},
          journal = {Scientific Data},
          volume  = {1},
          pages   = {140049},
          year    = {2014},
          doi     = {10.1038/sdata.2014.49},
        }

        @article{gorgolewski2015high,
          author  = {Gorgolewski, K. J. and Mendes, N. and Wilfling, D. and Wladimirow, E. and Gauthier, C. J. and Bonnen, T. and others},
          title   = {A high resolution 7-{Tesla} resting-state {fMRI} test-retest dataset with cognitive and physiological measures},
          journal = {Scientific Data},
          volume  = {2},
          pages   = {140054},
          year    = {2015},
          doi     = {10.1038/sdata.2014.54},
        }
        ```
