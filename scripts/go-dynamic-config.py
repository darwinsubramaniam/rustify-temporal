"""Merge Go dynamic config overrides into a base dynamic config file (used by scripts/go-server.sh).

    python3 scripts/go-dynamic-config.py BASE.yaml OVERRIDES.yaml OUT.yaml

Every top-level key OVERRIDES sets replaces the same key in BASE (its whole block); the other keys
of BASE are kept as they are.
"""

import re
import sys

KEY = re.compile(r"^([A-Za-z0-9_.]+):")


def merge(base: str, extra: str) -> str:
    over = {m.group(1) for line in extra.splitlines() if (m := KEY.match(line))}
    kept, skip = [], False
    for line in base.splitlines():
        m = KEY.match(line)
        if m:
            skip = m.group(1) in over
        elif line and not line[0].isspace() and not line.startswith("#"):
            skip = False
        if not skip:
            kept.append(line)
    return "\n".join(kept).rstrip("\n") + "\n\n# Overrides (GO_DYNAMIC_CONFIG)\n" + extra


if __name__ == "__main__":
    base, extra, out = sys.argv[1:4]
    with open(base) as b, open(extra) as e:
        text = merge(b.read(), e.read())
    with open(out, "w") as o:
        o.write(text)
