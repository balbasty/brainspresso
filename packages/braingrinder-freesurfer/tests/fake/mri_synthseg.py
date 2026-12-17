"""Stands in for mri_synthseg: logs its arguments, writes --o, --vol, --qc."""

import json
import os
import shutil
import sys

args = sys.argv[1:]
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write(json.dumps(["mri_synthseg", *args]) + "\n")
shutil.copyfile(args[args.index("--i") + 1], args[args.index("--o") + 1])
HEADERS = {
    "--vol": "subject,total intracranial,left cerebral white matter",
    "--qc": "subject,general white matter",
}
for flag, header in HEADERS.items():
    if flag in args:
        with open(args[args.index(flag) + 1], "w") as f:
            f.write(header + "\nimage,1500.5,250.25\n")
