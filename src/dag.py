"""Pure DAG logic: no AWS, no Databricks. Unit-test friendly."""

BAD = {"FAILED", "CANCELED", "SKIPPED"}
TERMINAL = BAD | {"SUCCEEDED"}


def deps_of(step: dict) -> list[str]:
    return [d for d in step.get("depends_on", []) if d]  # tolerates [""]


def validate(steps: dict[str, dict]) -> None:
    """`steps` must contain enabled steps only, so a dependency on a disabled step is an error."""
    if not steps:
        raise ValueError("pipeline has no enabled steps")
    for sid, s in steps.items():
        for d in deps_of(s):
            if d not in steps:
                raise ValueError(f"{sid} depends on unknown or disabled step {d}")
    done, path = set(), set()

    def visit(n):
        if n in path:
            raise ValueError(f"cycle through {n}")
        if n not in done:
            path.add(n)
            for d in deps_of(steps[n]):
                visit(d)
            path.discard(n)
            done.add(n)

    for n in steps:
        visit(n)


def plan(steps: dict[str, dict], status: dict[str, str]) -> tuple[list[str], list[str]]:
    """Return (ready, skip) among PENDING steps."""
    ready, skip = [], []
    for sid, s in steps.items():
        if status[sid] != "PENDING":
            continue
        dep_states = [status[d] for d in deps_of(s)]
        if any(x in BAD for x in dep_states):
            skip.append(sid)
        elif all(x == "SUCCEEDED" for x in dep_states):
            ready.append(sid)
    return ready, skip


def descendants(steps: dict[str, dict], sid: str) -> list[str]:
    out, frontier = [], [sid]
    while frontier:
        cur = frontier.pop()
        kids = [s for s, d in steps.items() if cur in deps_of(d) and s not in out]
        out += kids
        frontier += kids
    return out
