"""Run one finite evaluation action in the isolated server QA checkout."""

import argparse
import shlex

from deploy import sources
from remote_project import ROOT, command, connect, qa_stage

VERIFIED_ENTRY = """import hashlib,sys
from pathlib import Path
expected, filename, *arguments = sys.argv[1:]
root=Path.cwd()
path=root/filename
if root!=Path(arguments[-1]) or path.resolve()!=path or path.parent!=root/'scripts' or not path.is_file():
 raise SystemExit('Invalid staged evaluation entry')
data=path.read_bytes()
if hashlib.sha256(data).hexdigest()!=expected:
 raise SystemExit('Evaluation entry changed; refresh the QA stage')
sys.argv=[str(path),*arguments]
sys.path[0]=str(path.parent)
exec(compile(data,str(path),'exec'),{'__name__':'__main__','__file__':str(path)})
"""


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("mode")
    args = parser.parse_args()
    stage = qa_stage(ROOT)
    agent_mode = args.mode.startswith("agent_")
    program = "scripts/evaluate_infra_agents.py" if agent_mode else "scripts/evaluate_pilot_infra.py"
    mode = args.mode.removeprefix("agent_") if agent_mode else args.mode
    expected = sources().get(program)
    if not expected:
        raise ValueError("Evaluation entry is absent from the reviewed release")
    client, _ = connect()
    try:
        argv = [".venv/bin/python", "-c", VERIFIED_ENTRY, expected, program, mode, "--root", stage]
        command(client, "cd " + shlex.quote(stage) + " && PYTHONPATH=src " + shlex.join(argv))
    finally:
        client.close()


if __name__ == "__main__":
    main()
