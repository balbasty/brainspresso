"""Stands in for recon-all: logs its arguments, makes the subject folder."""

import json
import os
import shutil
import sys
from pathlib import Path

args = sys.argv[1:]
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write(
        json.dumps(
            [
                "recon-all",
                *args,
                "FS_LICENSE=" + os.environ.get("FS_LICENSE", ""),
            ]
        )
        + "\n"
    )
subject = Path(os.environ["SUBJECTS_DIR"]) / args[args.index("-s") + 1]
orig = subject / "mri" / "orig"
orig.mkdir(parents=True)
images = [args[i + 1] for i, a in enumerate(args) if a == "-i"]
for n, image in enumerate(images, 1):
    shutil.copyfile(image, orig / f"{n:03d}.mgz")
(subject / "scripts").mkdir()
(subject / "scripts" / "recon-all.done").write_text("done\n")
