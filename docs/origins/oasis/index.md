# OASIS

The *Open Access Series of Imaging Studies* (OASIS) is a series of neuroimaging
datasets released by the Knight Alzheimer Disease Research Center at
Washington University in St. Louis, to make MRI data on normal ageing and
Alzheimer's disease freely available. The releases differ in design and scope:

| Dataset | Design | Subjects | Ages | Modalities | Access | License |
|---------|--------|---------:|------|------------|--------|---------|
| [OASIS-1](oasis1.md) | Cross-sectional | 416 | 18–96 | T1w | Open | OASIS DUA, non-commercial |
| [OASIS-2](oasis2.md) | Longitudinal | 150 | 60–96 | T1w | Open | OASIS DUA, non-commercial |
| [OASIS-3](oasis3.md) | Longitudinal, multimodal | 1378 | 42–95 | MRI, PET, CT | Application and NITRC account | OASIS DUA, non-commercial |

All three use four-digit subject labels (`sub-0001`), so `--sub 1:10` selects
the first ten subjects.

## Access and terms

OASIS-1 and OASIS-2 are downloaded from the WUSTL servers without an account.
OASIS-3 is hosted on [NITRC-IR](https://www.nitrc.org/ir) and requires access
to be requested on the OASIS website first. Its credentials are passed as for
any NITRC source (see [Credentials](../../guide/harvest.md#credentials)).

### Data use agreement

Every OASIS dataset is distributed under the *OASIS Data Use Agreement*,
accepted with the data request on the [OASIS website](https://sites.wustl.edu/oasisbrains/).
It is not an open license. In short, the user agrees:

1. not to try to identify or contact the participants, and to notify OASIS
   if they identify one by accident;
2. not to generate or use images of the face, head or body for facial
   recognition or re-identification;
3. not to share or distribute the data, in whole or in part, to any third
   party, collaborators included, without the written permission of OASIS
   (each collaborator applies on their own), nor derived data from which a
   face could be reconstructed; and to report any unauthorised use or
   disclosure;
4. to store the data on secure, access-controlled systems, accessible to the
   authorised user only;
5. to use the data for **non-commercial, academic research only**: any
   commercial use (sale of data, commercial consulting, ...) needs the prior
   written authorisation of OASIS;
6. to keep the data only as long as the research needs it, then destroy or
   return it;
7. to acknowledge OASIS and cite the paper of each dataset used (each dataset
   page gives both);
8. for OASIS-3: to submit any publication or presentation that uses the
   florbetapir (AV-45) or flortaucipir (AV-1451) PET data to Avid
   Radiopharmaceuticals for review, thirty days before;
9. to tell the Knight ADRC how the data is used, on request.

A breach can end access to OASIS, and OASIS may notify the user's
institution or take legal action. The acknowledgement reads:

> Data were provided [in part] by OASIS [insert appropriate OASIS source info].

OASIS-3 (and OASIS-4) are NIH controlled-access data: they cannot be accessed
by researchers or institutions in the countries of concern of
[NOT-OD-25-083](https://grants.nih.gov/grants/guide/notice-files/NOT-OD-25-083.html).
The agreement is the provider's: read it in full on the OASIS website before
requesting the data. brainspresso only downloads what your access allows, and
the BIDS datasets it writes stay under the same agreement (do not share them).

Each dataset page gives its principal investigators, its funding and the paper to cite.

## Conversion

The images of OASIS-1 and OASIS-2 are distributed in the Analyze 7.5 format,
whose orientation is ambiguous. brainspresso converts them to NIfTI with the
orientation documented for each image type.
