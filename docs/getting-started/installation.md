# Installation

brainspresso requires Python 3.10 or later. It is not yet on PyPI; install it
from GitHub:

```shell
pip install "brainspresso @ git+https://github.com/brainspresso/brainspresso"
```

This installs three equivalent commands: `brainspresso`, `bx`, and
`python -m brainspresso`. The rest of this documentation uses `bx`.

## Optional dependencies

A few datasets need extra packages to read their source files. They are
grouped into *extras* named after the dataset:

| Extra           | Installs   | Needed to roast |
|-----------------|------------|-----------------|
| `ixi`           | `xlrd`     | IXI (demographics in `.xls`) |
| `oasis1`, `oasis2` | `openpyxl` | OASIS-1, OASIS-2 (demographics in `.xlsx`) |
| `unc-wisconsin` | `pynrrd`   | UNC-Wisconsin (images in NRRD) |
| `all`           | all of the above | every dataset |

```shell
pip install "brainspresso[ixi] @ git+https://github.com/brainspresso/brainspresso"
pip install "brainspresso[all] @ git+https://github.com/brainspresso/brainspresso"
```

Harvesting never needs an extra. If one is missing, `bx <dataset> roast --help`
says which.

[PyYAML](https://pypi.org/project/PyYAML/) is optional: when installed,
[configuration files](../guide/config.md) can also be written in YAML.

## Data packages

A few tables that roast uses (demographics, data dictionaries, FreeSurfer
lookup tables) are not brainspresso's own: they keep the license of their
source, so they are in two optional packages of the repository, split by
what their licenses allow (see [Licences](../licences.md)):

| Extra       | Package                  | Licenses |
|-------------|--------------------------|----------|
| `data-open` | `brainspresso-data-open` | allow commercial use (CC BY-SA, FreeSurfer) |
| `data-nc`   | `brainspresso-data-nc`   | non-commercial use only (CC BY-NC-SA, INDI) |
| `data`      | both                     | |

They are not on PyPI yet: install them from GitHub (or from a checkout,
`pip install ./packages/brainspresso-data-open ./packages/brainspresso-data-nc`):

```shell
pip install "brainspresso-data-open @ git+https://github.com/brainspresso/brainspresso#subdirectory=packages/brainspresso-data-open"
pip install "brainspresso-data-nc @ git+https://github.com/brainspresso/brainspresso#subdirectory=packages/brainspresso-data-nc"
```

Without them, brainspresso still runs: where a roast needs one of their
tables, it writes what it can (for example a participants table that lists
the subjects on disk only) and says which extra to install.

## Checking the installation

```shell
bx --help          # lists the supported datasets
bx ixi --help      # describes one dataset and its commands
bx ixi info        # lists its keys and sources
```

## Where datasets are stored

Every command takes the root folder of your datasets as its first positional
argument (`bx ixi harvest /data`). Each dataset gets its own folder below it
(`/data/IXI/`). When the argument is omitted, brainspresso uses `$BDP_PATH`,
then the current directory. A default `path` can also be set in a
[configuration file](../guide/config.md).
