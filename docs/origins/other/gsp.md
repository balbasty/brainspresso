# GSP

The *Brain Genomics Superstruct Project* (GSP) is a study of healthy young
adults that combines structural and resting-state functional MRI with
behavioural, personality and cognitive measures. Its open release is
distributed through Harvard Dataverse.

<div class="glance" markdown>

| | |
|---|---|
| Command | `bx gsp` |
| Folder | `GSP/` |
| Population | Healthy young adults (18–35 years), 1570 participants, 69 scanned twice |
| Modalities | T1w (multi-echo MPRAGE, RMS of the echoes), resting-state fMRI |
| Access | Harvard Dataverse account and acceptance of the terms of use |
| Host | [Harvard Dataverse](https://doi.org/10.7910/DVN/25833) |
| License | GSP Open Access Data Use Terms ([below](#license)) |

</div>

## Contents

The release is downloaded as distributed, into `GSP/sourcedata/`:

| Harvest key | Files |
|-----|-------|
| `raw` | `GSP_part{1..10}_140630.tar` and `GSP_retest_140630.tar` (about 117 GB) |
| `meta` | `GSP_list_140630.csv`, `GSP_retest_140630.csv`, `GSP_README_140630.pdf`, `GSP_DataUse_Terms_140422.pdf` |

The archives are not split by subject, so harvest has no `--sub`.

`roast` converts it to BIDS:

| Roast key | BIDS files |
|-----|------------|
| `T1w` | `sub-<label>/ses-<n>/anat/sub-<label>_ses-<n>_T1w.nii.gz` |
| `rest` | `sub-<label>/ses-<n>/func/sub-<label>_ses-<n>_task-rest_run-<k>_bold.nii.gz` (one or two runs) |
| `meta` | `participants.tsv` (sex, age, handedness, education, race and ethnicity), `sub-<label>_sessions.tsv` (age, scanner, console, days since `ses-1`), `sub-<label>_ses-<n>_scans.tsv` (SNR and motion of each rest run) |
| `pheno` | `phenotype/flanker.tsv`, `phenotype/mental_rotation.tsv` (behavioural tasks), `phenotype/morphometry.tsv`, `phenotype/morphometry_retest.tsv` (FreeSurfer 4.5 measures of `ses-1` and of the `ses-2` retest) |

`raw` stands for `T1w` and `rest`. Subject labels have four digits (`sub-0001`).
`ses-1` is the scan of the main release, `ses-2` the retest scan of the 69
test-retest participants.

## Access

The files are released under terms of use that must be accepted on Dataverse.
Downloading them requires a Dataverse API token, which can be created from your
account page. Pass it with `--token`, or set `DATAVERSE_TOKEN`. When neither is
given, brainspresso prompts for it.

## Conversion

* Each archive is read once, by its own task; an archive that is not in
  `sourcedata/` is skipped with a warning, so a partial download can be
  converted.
* The retest archive holds both sessions of the test-retest participants; its
  first sessions are the images of the main release, so only the second ones
  are extracted from it.
* The sidecars come from the protocol and DICOM header references of the GSP
  documentation (Siemens Tim Trio 3 T, 12-channel coil). The slice times of
  the functional runs are those of the DICOM header reference.
* The functional runs keep their 124 volumes. The GSP recommends discarding
  the first 4, which are acquired before T1 stabilisation.
* Ages are binned to the nearest 2 years by the GSP (`19` is 18–19 years).
* The morphometric measures were computed by the GSP with FreeSurfer 4.5,
  before the images were defaced. They are kept as distributed.
* The extended phenotypes, which the LONI Image Data Archive distributes under
  the restricted terms, are not part of the Dataverse release.

## Examples

```shell
bx gsp harvest /data --dry-run
bx gsp harvest /data --keys meta
DATAVERSE_TOKEN=... bx gsp harvest /data
bx gsp roast /data
bx gsp roast /data --keys raw --ses 2
```

## License

The files are on [Harvard Dataverse](https://doi.org/10.7910/DVN/25833) under the *GSP Open Access Data Use Terms* (version 2014-Apr-22), accepted on Dataverse before downloading. They are not a standard license; in short, the user agrees:

1. not to try to identify or contact the participants;
2. not to link the data to other data that might contain information about the participants;
3. that no code linking the data to protected health information, and no more information about the participants, will be released;
4. to comply with the rules of their institution (for example the approval, or exemption, of an ethics committee);
5. that the original data and derived data may be redistributed under these same terms only;
6. to acknowledge the GSP (wording below), cite the relevant GSP publications, and not to list the GSP consortium as an author for the use of its data alone;
7. that failing to abide by them ends their access.

The terms do not restrict commercial use, but bind it to all of the above. Dataverse also asks that the data citation of the dataset page be used. The acknowledgement the terms require:

> Data were provided [in part] by the Brain Genomics Superstruct Project of Harvard University and the Massachusetts General Hospital, (Principal Investigators: Randy Buckner, Joshua Roffman, and Jordan Smoller), with support from the Center for Brain Science Neuroinformatics Research Group, the Athinoula A. Martinos Center for Biomedical Imaging, and the Center for Human Genetic Research. 20 individual investigators at Harvard and MGH generously contributed data to the overall project.

## How to cite

!!! references "References"

    1. Holmes AJ, Hollinshead MO, O'Keefe TM, Petrov VI, Fariello GR, Wald LL, et al.
       *Brain Genomics Superstruct Project initial data release with structural,
       functional, and behavioral measures.*
       Sci Data **2**:150031, 2015.
       [doi:10.1038/sdata.2015.31](https://doi.org/10.1038/sdata.2015.31)

    ??? quote "BibTeX"

        ```bibtex
        @article{holmes2015brain,
          author  = {Holmes, A. J. and Hollinshead, M. O. and O'Keefe, T. M. and Petrov, V. I. and Fariello, G. R. and Wald, L. L. and others},
          title   = {Brain {Genomics} {Superstruct} {Project} initial data release with structural, functional, and behavioral measures},
          journal = {Scientific Data},
          volume  = {2},
          pages   = {150031},
          year    = {2015},
          doi     = {10.1038/sdata.2015.31},
        }
        ```
