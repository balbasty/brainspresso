"""Stands in for run_samseg: logs its arguments, writes seg.mgz."""

import json
import os
import sys
from pathlib import Path

import nibabel
import numpy

args = sys.argv[1:]
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write(json.dumps(["run_samseg", *args]) + "\n")
out = Path(args[args.index("-o") + 1])
out.mkdir(parents=True)
seg = numpy.zeros((4, 4, 4), dtype="int32")
seg[1:3, 1:3, 1:3] = 17
nibabel.save(nibabel.MGHImage(seg, numpy.eye(4)), out / "seg.mgz")
(out / "samseg.stats").write_text("# measure Left-Hippocampus, 8\n")
