"""Stands in for mri_synthstrip: logs its arguments, writes -o and -m."""

import json
import os
import shutil
import sys

args = sys.argv[1:]
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write(json.dumps(["mri_synthstrip", *args]) + "\n")
image = args[args.index("-i") + 1]
for flag in ("-o", "-m"):
    if flag in args:
        shutil.copyfile(image, args[args.index(flag) + 1])
