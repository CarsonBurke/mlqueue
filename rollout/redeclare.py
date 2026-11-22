#!/usr/bin/env -S python3 -I
"""Copy the declarations of queued or held gpuscope/cpujob jobs into mlq.

Under controlled admission mlq charges a never-measured command its own
declarations; jobs queued before the switch carry theirs only as wrapper
arguments (`gpuscope --mem 6G --vram 8 --`, `cpujob --mem 4G --threads 4 --`).
This prints the `mlq set-resources` call for each; `--apply` runs them.
"""
import json
import subprocess
import sys


def flag(args: list[str], name: str) -> str | None:
    """The value after `name`, up to the wrapper's `--`."""
    end = args.index("--") if "--" in args else len(args)
    for i in range(end - 1):
        if args[i] == name:
            return args[i + 1]
    return None


def declarations(argv: list[str]) -> list[str]:
    for i, arg in enumerate(argv):
        tail = argv[i + 1:]
        if arg.endswith("/gpuscope") or arg == "gpuscope":
            out = []
            if (mem := flag(tail, "--mem")) is not None:
                out += ["--memory", mem]
            if (vram := flag(tail, "--vram")) is not None:
                out += ["--vram", f"{vram}G"]
            return out
        if arg.endswith("/cpujob") or arg == "cpujob":
            out = ["--vram", "0"]
            if (mem := flag(tail, "--mem")) is not None:
                out += ["--memory", mem if mem[-1:].isalpha() else f"{mem}G"]
            if (threads := flag(tail, "--threads")) is not None:
                out += ["--cpus", threads]
            return out
    return []


def main() -> int:
    apply = "--apply" in sys.argv[1:]
    status = json.loads(subprocess.run(["mlq", "status", "--json"], capture_output=True, text=True,
                                       check=True).stdout)
    for job in status["jobs"]:
        if job["state"] not in ("queued", "held"):
            continue
        argv = json.loads(subprocess.run(["mlq", "show", str(job["id"]), "--json"], capture_output=True,
                                         text=True, check=True).stdout).get("args", [])
        # The wrapper may sit inside a `bash -c` string: split it too.
        words = [w for a in argv for w in a.split()]
        if not (declared := declarations(words)):
            continue
        call = ["mlq", "set-resources", str(job["id"]), *declared]
        print(" ".join(call))
        if apply:
            subprocess.run(call, check=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
