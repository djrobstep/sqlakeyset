#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "tomlkit>=0.15.2",
# ]
# ///
from pathlib import Path
from time import time

import tomlkit

p = Path("pyproject.toml")
pyproject = tomlkit.parse(p.read_text())

v = pyproject["project"]["version"]
parts = v.split(".")[:2]
parts.append(str(int(time())))

pyproject["project"]["version"] = ".".join(parts)

p.write_text(tomlkit.dumps(pyproject))
