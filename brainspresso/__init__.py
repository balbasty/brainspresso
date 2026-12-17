"""
Brainspresso: harvest, roast and grind public neuroimaging datasets.

Importing the package imports no dataset: the command line finds them in
`brainspresso.datasets.catalog`.
"""

import logging

try:
    from brainspresso._version import __version__
except ImportError:  # running from a source tree that was never built
    __version__ = "0+unknown"

logging.basicConfig(format="%(levelname)s | %(message)s", level=15)
