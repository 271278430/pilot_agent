"""Refresh the isolated Infra QA sources with a hash-checked tar frame."""

from pathlib import PurePosixPath

from deploy import prepare_release
from remote_project import REMOTE, ROOT, connect, qa_stage


def main():
    stage = qa_stage(ROOT)
    names, bundle = prepare_release()
    client, _ = connect()
    sftp = client.open_sftp()
    sftp.get_channel().settimeout(60)
    try:
        with sftp.file(stage + ".tar.gz", "wb") as f:
            f.write(bundle.getvalue())
        # Sources only; QA state, assets, credentials and native Sessions stay.
        program = """import hashlib,json,tarfile
from pathlib import Path
stage=Path(STAGE)
assert stage.parent==Path(QA_ROOT) and stage.resolve()==stage and stage.is_dir()
expected=EXPECTED
count=0
with tarfile.open(str(stage)+'.tar.gz') as tar:
 for item in tar.getmembers():
  p=stage/item.name
  assert item.isfile() and item.name in expected and p.resolve().is_relative_to(stage)
  data=tar.extractfile(item).read();assert hashlib.sha256(data).hexdigest()==expected.pop(item.name)
  if not p.exists() or p.read_bytes()!=data:
   p.parent.mkdir(parents=True,exist_ok=True);p.write_bytes(data);count+=1
 assert not expected,'Incomplete source archive'
print(json.dumps({'stage':str(stage),'changed':count}))
"""
        qa_root = str(PurePosixPath(REMOTE) / ".local")
        program = f"STAGE={stage!r}\nQA_ROOT={qa_root!r}\nEXPECTED={names!r}\n" + program
        stdin, stdout, stderr = client.exec_command("python3 -E -", timeout=90)
        stdin.write(program)
        stdin.channel.shutdown_write()
        output, error = stdout.read().decode(), stderr.read().decode()
        if stdout.channel.recv_exit_status():
            raise RuntimeError(error[:1000])
        print(output)
    finally:
        sftp.close()
        client.close()


if __name__ == "__main__":
    main()
