"""
Third-party tables of brainspresso, for non-commercial use only.

Each folder is under the licence of its source (`LICENCES`; README.md):

* `fcon1000/participants.tsv`: the merged participants table of the 1000
  Functional Connectomes Project (INDI, CC BY-NC);
* `bullitt/participants.tsv`: transcribed from the PDF of the CASILab
  database of healthy volunteers (terms not verified: treated as
  non-commercial);
* `abide/{i,ii}/phenotype/*.json`: data dictionaries of the ABIDE
  phenotypes, from the ABIDE documentation (CC BY-NC-SA 3.0);
* `prime/<site>/participants.tsv` (and `sessions.tsv`): curated tables
  of the PRIME-DE collections (CC BY-NC-SA 4.0, or the data usage
  agreement of the collection).

The code of this module is under the MIT licence of brainspresso.

```python
from brainspresso_data_nc import path
path("prime/ecnu/participants.tsv")   # Traversable, or None
```
"""
from __future__ import annotations

from importlib.resources import files

__all__ = ["LICENCES", "ROOT", "__version__", "path"]

#: Version of the package (that of `pyproject.toml`)
__version__ = "0.6.0"

#: Folder of the data
ROOT = files(__name__)

#: Folder of data -> SPDX licence of its files (the longest folder that
#: holds a file gives its licence)
LICENCES = {
    "fcon1000": "LicenseRef-INDI-FCP-CC-BY-NC",
    "bullitt": "LicenseRef-Bullitt-CASILab",
    "abide": "CC-BY-NC-SA-3.0",
    "prime": "CC-BY-NC-SA-4.0",
    # (PRIME-DE collections with a custom data usage agreement)
    "prime/carmen-lyon": "LicenseRef-PRIME-DE-DUA",
    "prime/nimh": "LicenseRef-PRIME-DE-DUA",
    "prime/nimh-ct": "LicenseRef-PRIME-DE-DUA",
}


def path(name: str):
    """
    Return a file of the package.

    Parameters
    ----------
    name : str
        Its path in the package (`prime/ecnu/participants.tsv`)

    Returns
    -------
    Traversable | None
        None if the package has no such file
    """
    out = ROOT
    for part in name.split("/"):
        out = out / part
    return out if out.is_file() else None
