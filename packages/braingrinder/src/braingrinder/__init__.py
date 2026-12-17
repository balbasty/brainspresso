"""
Grinders: processing steps on BIDS datasets, as classes.

See `docs/design/grinders-draft.md` in brainspresso. The public API:

* `Config`: the options of a grinder (a frozen dataclass);
* `SESSION`, `SUBJECT`, `DATASET`, `Unit`: levels and units;
* `Input`, `Output`, `Claim`: declarations of inputs and outputs;
* `Stage`, `Grinder`, `Resources`, `Blocked`;
* `Tool`, `command`, `Script`, `ImageRecipe`, `Installation`, `install`;
* `Host`, `Image`: environments;
* `Kitchen`: the temporary folder of a task;
* `grind`, `run_task`, `Report`: running locally.
"""

from brainfilter import BidsPath

from braingrinder.config import Config
from braingrinder.declare import Claim, Input, Output
from braingrinder.environments import Environment, Host, Image, ToolError
from braingrinder.kitchen import Kitchen
from braingrinder.run import Report, TaskResult, grind, run_task
from braingrinder.stage import Blocked, Grinder, Resources, Stage
from braingrinder.tools import (
    ImageRecipe,
    Installation,
    NoInstallation,
    Script,
    Tool,
    command,
    install,
)
from braingrinder.units import DATASET, SESSION, SUBJECT, Unit, find_units

__all__ = [
    "DATASET",
    "SESSION",
    "SUBJECT",
    "BidsPath",
    "Blocked",
    "Claim",
    "Config",
    "Environment",
    "Grinder",
    "Host",
    "Image",
    "ImageRecipe",
    "Input",
    "Installation",
    "Kitchen",
    "NoInstallation",
    "Output",
    "Report",
    "Resources",
    "Script",
    "Stage",
    "TaskResult",
    "Tool",
    "ToolError",
    "Unit",
    "command",
    "find_units",
    "grind",
    "install",
    "run_task",
]
