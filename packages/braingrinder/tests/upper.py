"""A tool for the tests: `upper.py SRC DST`, upper-cases a file.

`upper.py --version` prints its version; `upper.py --prefix c1 SRC`
writes `c1<name>` next to SRC (as SPM does); `upper.py --fail` fails.
"""

import sys
from pathlib import Path

args = sys.argv[1:]
if args == ["--version"]:
    print("upper 1.0")
elif args[:1] == ["--fail"]:
    sys.exit(3)
elif args[:1] == ["--prefix"]:
    src = Path(args[2])
    (src.parent / (args[1] + src.name)).write_bytes(src.read_bytes().upper())
else:
    Path(args[1]).write_bytes(Path(args[0]).read_bytes().upper())
