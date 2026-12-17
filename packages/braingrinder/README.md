# braingrinder

The classes that define a *grinder*, a processing step on BIDS datasets,
and what runs one locally. Design: `docs/design/grinders-draft.md` of
brainspresso. It lives here until it moves to a repository of its own.

A grinder declares its inputs (brainfilter conditions) and outputs (how
their names derive from the inputs); a task runs in a *kitchen*, a
temporary folder that mirrors the datasets; tools run on the host or in
an image. A tool's program is either installed with it (the grinder only
knows its name), or a script shipped with the grinder
(`scripts = {"n4": files(__package__) / "n4.py"}`), copied into the
kitchen and run with an interpreter of the tool's environment.

```python
from braingrinder import (
    SESSION,
    BidsPath,
    Grinder,
    Input,
    Output,
    Tool,
    command,
)


class Upper(Tool):
    """A tool: `upper SRC DST`."""

    probe = ("upper", "--version")

    @command("upper")
    def run(self, src, dst):
        return [src, dst]


class Shout(Grinder):
    name = "shout"
    version = "0.1.0"
    level = SESSION
    tool = Upper()

    class Inputs:
        t1w: BidsPath = Input(datatype="anat", suffix="T1w")

    class Outputs:
        loud: BidsPath = Output(like="t1w", desc="loud")

    def process(self, kitchen, inputs, outputs):
        self.tool.run(inputs.t1w, outputs.loud)


report = Shout().grind("/data/ds")
```

Not here yet: tools in conda or Python environments, Python functions
run through the runner, BIDS Apps, several stages, deviations, and
everything brainspresso adds (records, plans, clusters).
