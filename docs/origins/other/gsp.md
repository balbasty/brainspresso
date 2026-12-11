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
| Population | Healthy young adults, with a retest subset |
| Modalities | T1w, resting-state fMRI |
| Access | Harvard Dataverse account and acceptance of the terms of use |
| Host | [Harvard Dataverse](https://doi.org/10.7910/DVN/25833) |
| License | GSP Open Access Data Use Terms ([below](#license)) |

</div>

!!! note "Harvest only"

    brainspresso downloads GSP but does not yet convert it to BIDS. The
    archives are saved in `GSP/sourcedata/` as distributed.

## Contents

| Key | Files |
|-----|-------|
| `raw` | `GSP_part{1..10}_140630.tar` and `GSP_retest_140630.tar` |
| `meta` | `GSP_list_140630.csv`, `GSP_retest_140630.csv`, `GSP_README_140630.pdf`, `GSP_DataUse_Terms_140422.pdf` |

The archives are not split by subject, so `--sub` has no effect.

## Access

The files are released under terms of use that must be accepted on Dataverse.
Downloading them requires a Dataverse API token, which can be created from your
account page. Pass it with `--token`, or set `DATAVERSE_TOKEN`. When neither is
given, brainspresso prompts for it.

## Examples

```shell
bx gsp harvest /data --dry-run
bx gsp harvest /data --keys meta
DATAVERSE_TOKEN=... bx gsp harvest /data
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
