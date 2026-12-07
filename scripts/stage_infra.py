"""Copy source to an isolated QA root; never switch the user's running Host."""

import argparse
import json
import uuid

from deploy import prepare_release
from remote_project import REMOTE, ROOT, connect


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--copy-runtime-env', action='store_true',
                        help='Copy the target host’s private Docker and model settings into this QA directory')
    args = parser.parse_args()
    stage = REMOTE + "/.local/infra-qa-" + uuid.uuid4().hex[:10]
    names, bundle = prepare_release()
    client, _ = connect()
    sftp = client.open_sftp()
    sftp.get_channel().settimeout(60)
    try:
        remote_tar = stage + ".tar.gz"
        with sftp.file(remote_tar, "wb") as output:
            output.write(bundle.getvalue())
        program = """import hashlib,os,shutil,tarfile
from pathlib import Path
root=Path(PROJECT_ROOT);stage=Path(STAGE)
assert stage.parent==root/'.local' and stage.resolve()==stage and not stage.exists()
stage.mkdir();(stage/'.local').mkdir()
with tarfile.open(str(stage)+'.tar.gz') as tar:
 expected=EXPECTED
 for item in tar.getmembers():
  p=stage/item.name
  assert item.isfile() and item.name in expected and p.resolve().is_relative_to(stage)
  data=tar.extractfile(item).read();assert hashlib.sha256(data).hexdigest()==expected.pop(item.name)
  p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(data)
 assert not expected,'Incomplete source archive'
(stage/'.venv').symlink_to(root/'.venv',target_is_directory=True)
(stage/'harness/runtime/node_modules').symlink_to(root/'harness/runtime/node_modules',target_is_directory=True)
if COPY_RUNTIME_ENV:
 for name in ['docker.env','glm.env']:
  src=root/'.local'/name
  if not src.exists(): continue
  assert src.is_file() and src.resolve()==src,'Invalid private runtime settings'
  dst=stage/'.local'/name
  with src.open('rb') as source, os.fdopen(os.open(dst,os.O_WRONLY|os.O_CREAT|os.O_EXCL,0o600),'wb') as target:
   shutil.copyfileobj(source,target)
print(stage)
"""
        program = f"PROJECT_ROOT={REMOTE!r}\nSTAGE={stage!r}\nEXPECTED={names!r}\nCOPY_RUNTIME_ENV={args.copy_runtime_env!r}\n" + program
        stdin, stdout, stderr = client.exec_command("python3 -E -", timeout=60)
        stdin.write(program)
        stdin.channel.shutdown_write()
        out, err = stdout.read().decode(), stderr.read().decode()
        if stdout.channel.recv_exit_status():
            raise RuntimeError(err[:1000])
        print(out.strip())
        local = ROOT / ".local/infra-stage.json"
        local.write_text(json.dumps({"stage": stage}), encoding="utf-8")
    finally:
        sftp.close()
        client.close()


if __name__ == "__main__":
    main()
