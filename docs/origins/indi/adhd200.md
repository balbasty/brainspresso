# ADHD-200

The ADHD-200 Consortium released resting-state fMRI and anatomical MRI of
children and adolescents with attention deficit hyperactivity disorder (ADHD)
and typically developing controls, collected at several sites, together with
phenotypic information. The release was the basis of the ADHD-200 Global
Competition (2011), which invited teams to classify ADHD from imaging data.
The INDI bucket also holds the outputs of several preprocessing pipelines.

<div class="glance" markdown>

| | |
|---|---|
| Command | `bx adhd200` |
| Folder | `ADHD-200/` |
| Population | ADHD and typically developing children and adolescents, several sites |
| Modalities | T1w, resting-state fMRI |
| Derivatives | FreeSurfer, fMRIPrep, Mindboggle, MRIQC, ... (download only) |
| Access | Open, no registration |
| Host | `s3://fcp-indi` |
| License | CC BY-NC, non-commercial use |
| Website | <https://fcon_1000.projects.nitrc.org/indi/adhd200/> |

</div>

## Contents

| Key | Files |
|-----|-------|
| `T1w` | `sub-<label>/ses-<n>/anat/*_T1w.nii.gz` |
| `rest` | `sub-<label>/ses-<n>/func/*_task-rest_run-<n>_bold.nii.gz` |
| `pheno` | Phenotype tables, in `sourcedata/`; tables and sidecars of the BIDS copy of the bucket, in `sourcedata/RawDataBIDS/` (the only phenotypes of Peking_2 and Peking_3) |
| `fs` | FreeSurfer outputs: harvested to `sourcedata/freesurfer-5.3/`, converted by roast to `derivatives/adhd200-freesurfer/` |
| `cpa`, `denoise`, `fmriprep`, `mindboggle` | Pipeline outputs, in `sourcedata/` |
| `mriqc` | MRIQC reports, in `sourcedata/` |

`--no-bids` keeps the images in `sourcedata/` with their original names
(`mprage.nii.gz`, `rest.nii.gz`). Subject labels have seven digits.

## Conversion

Harvest saves the images with their BIDS names. Roast writes their sidecars,
`participants.tsv` and the dataset files.

* The scan parameters come from the BIDS copy of the bucket
  (`sourcedata/RawDataBIDS/`, key `pheno` of harvest). They are only written
  for the images whose geometry is that of the protocol. The other sidecars
  describe the scanner only.
* `participants.tsv` merges the tables of all sites. Diagnoses of the Brown
  participants were not released.
* **Some NeuroIMAGE participants require permission from the site**: see the
  `disclaimer` column.

## Examples

```shell
bx adhd200 info
bx adhd200 harvest /data --keys T1w rest --site NYU --dry-run
bx adhd200 harvest /data --keys pheno fs
bx adhd200 roast /data
```

## How to cite

!!! references "References"

    1. ADHD-200 Consortium.
       *The ADHD-200 Consortium: a model to advance the translational potential
       of neuroimaging in clinical neuroscience.*
       Front Syst Neurosci **6**:62, 2012.
       [doi:10.3389/fnsys.2012.00062](https://doi.org/10.3389/fnsys.2012.00062)

    ??? quote "BibTeX"

        ```bibtex
        @article{adhd2012adhd200,
          author  = {{ADHD-200 Consortium}},
          title   = {The {ADHD}-200 {Consortium}: a model to advance the translational potential of neuroimaging in clinical neuroscience},
          journal = {Frontiers in Systems Neuroscience},
          volume  = {6},
          pages   = {62},
          year    = {2012},
          doi     = {10.3389/fnsys.2012.00062},
        }
        ```
