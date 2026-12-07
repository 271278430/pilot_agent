"""Manifest-based Pilot release with external preimages and guarded cleanup.

Plan compares a reviewed manifest. Apply backs up changed files, stages the
same scanned bytes, checks native Sessions and refreshes the Pilot Host.
"""
import argparse
import hashlib
import io
import json
import os
import re
import stat
import subprocess
import tarfile
import uuid
from contextlib import ExitStack, closing
from datetime import datetime
from pathlib import Path, PurePosixPath

import check_publication
from remote_project import REMOTE, ROOT, connect

SOURCE_DIRS = ('src', 'harness/plugin', 'harness/runtime/plugins', 'prompts', 'docker',
               'skills', 'scripts', 'evals', 'tests', 'agent_checks', 'model_tests', 'tasks')
SOURCE_FILES = ('pyproject.toml', 'requirements.lock', 'README.md', 'AGENTS.md',
                'CHANGELOG.md', '.gitignore', 'harness/runtime/package.json',
                'harness/runtime/package-lock.json', 'harness/runtime/workspaces.mjs')
SOURCE_FILES += ('.github/workflows/ci.yml', 'setup.cfg', 'THIRD_PARTY_NOTICES.md',
                 '.gitattributes', '.env.example', 'infra.env.example')
PUBLIC_DOCS = {
    'README.md', 'SECURITY.md', 'CAPABILITIES.md', 'CURRENT_GUIDE.md', 'DEVELOPMENT.md',
    'DEVELOPMENT_LOG.md', 'PLAN.md', 'ARCHITECTURE.md', 'PILOT_ARCHITECTURE_MAP.md',
    'PILOT_RESOURCES_AND_AUTHORITY.md', 'PILOT_ENGINE_SOURCE.md',
    'assets/README.md', 'assets/architecture.svg', 'assets/preview.webp', 'assets/workflow.gif',
    'architecture/README.md', 'architecture/system.svg', 'architecture/context.svg',
    'architecture/collaboration.svg', 'architecture/entry.svg', 'architecture/execution.svg',
    'architecture/tools_system.svg', 'architecture/model_access.svg', 'architecture/memory.svg',
    'architecture/loop.svg', 'architecture/intent_routing.svg', 'architecture/governance.svg',
}
EXCLUDED = {'node_modules', '__pycache__', '.local', 'runs', '.git'}
DELETE_DIRS = {'src', 'scripts', 'docs', 'tests', 'web', 'collab_web'}


def valid_delete(name):
    if not isinstance(name, str) or not name or not name.isprintable() or '\\' in name or ':' in name:
        return False
    path = PurePosixPath(name)
    return (path.as_posix() == name and not path.is_absolute() and '..' not in path.parts
            and len(path.parts) > 1 and path.parts[0] in DELETE_DIRS
            and not (set(path.parts) & EXCLUDED) and not path.name.endswith('.env')
            and not check_publication.check_blob(name, b''))


def release_path(name):
    return (name in SOURCE_FILES or name.startswith(tuple(folder + '/' for folder in SOURCE_DIRS))
            or name.startswith('docs/') and name[5:] in PUBLIC_DOCS)


def worktree_bytes(root, name):
    path = root / name
    if path.resolve(strict=True) != path or not stat.S_ISREG(path.lstat().st_mode):
        raise ValueError('A release source is not a regular in-project file')
    before = path.stat()
    with path.open('rb') as stream:
        opened = os.fstat(stream.fileno())
        if not os.path.samestat(before, opened):
            raise ValueError('A release source changed while opening it')
        data = stream.read()
        after = os.fstat(stream.fileno())
    if (path.resolve(strict=True) != path or not os.path.samestat(after, path.lstat())
            or len(data) != before.st_size or before.st_mtime_ns != after.st_mtime_ns
            or opened.st_ctime_ns != after.st_ctime_ns or before.st_size != after.st_size):
        raise ValueError('A release source changed while reading it')
    return data


def prepare_release(*, archive=True, cleanup=None):
    """Freeze reviewed working-tree bytes. Only staged, portable source paths are eligible."""
    root = ROOT.resolve()
    try:
        top = subprocess.check_output(['git', 'rev-parse', '--show-toplevel'], cwd=root,
                                      stderr=subprocess.DEVNULL).decode('utf-8').rstrip('\r\n')
        if Path(top).resolve() != root:
            raise ValueError('A release requires the project Git root')
        ignored = subprocess.check_output(['git', 'ls-files', '-z', '--cached', '--ignored', '--exclude-standard'],
                                          cwd=root, stderr=subprocess.DEVNULL).split(b'\0')
        if any(release_path(raw.decode('utf-8')) for raw in ignored if raw):
            raise ValueError('An indexed release path is ignored by Git')
        try:
            markers = check_publication.publication_markers(root)
        except Exception:
            raise ValueError('Cannot verify the local publication policy') from None
        manifest = {}
        bundle = io.BytesIO() if archive else None
        with ExitStack() as stack:
            tar = stack.enter_context(tarfile.open(fileobj=bundle, mode='w:gz')) if archive else None
            entries = [entry for entry in check_publication.index_entries(root) if release_path(entry[0])]
            blobs = stack.enter_context(closing(check_publication.index_blobs(root, entries)))
            for name, staged in blobs:
                path = PurePosixPath(name)
                if (not name.isprintable() or ':' in name or '\\' in name or '..' in path.parts
                        or path.as_posix() != name or path.is_absolute() or path.name.endswith('.env')
                        or set(path.parts) & EXCLUDED or path.suffix == '.pyc'
                        or any(part.endswith('.egg-info') for part in path.parts)):
                    raise ValueError('An indexed release path is protected')
                if check_publication.public_scan_findings(name, staged, *markers):
                    raise ValueError('Publication scan rejected indexed release content')
                data = worktree_bytes(root, name)
                if check_publication.public_scan_findings(name, data, *markers):
                    raise ValueError('Publication scan rejected working-tree release content')
                manifest[name] = hashlib.sha256(data).hexdigest()
                if tar is not None:
                    member = tarfile.TarInfo(name)
                    member.size = len(data)
                    tar.addfile(member, io.BytesIO(data))
        if not manifest:
            raise ValueError('No indexed release sources to publish')
        metadata = {'sources': manifest, **(cleanup or {})}
        manifest_bytes = json.dumps(metadata, ensure_ascii=False).encode('utf-8')
        if check_publication.public_scan_findings('manifest.json', manifest_bytes, *markers):
            raise ValueError('Publication scan rejected release metadata')
        if bundle is not None:
            bundle.seek(0)
        return manifest, bundle
    except (OSError, subprocess.SubprocessError, UnicodeError):
        raise ValueError('The release sources could not be verified') from None


def sources():
    return prepare_release(archive=False)[0]


REMOTE_PROGRAM = r'''
import hashlib,importlib.util,json,os,shutil,subprocess,tarfile,uuid
from pathlib import Path
from urllib.parse import urlsplit,urlunsplit
import httpx
from pilot_apps.store import AppStore,source_hash
from pilot_projects.store import ProjectStore

root=Path(PROJECT_ROOT)
assert root.resolve()==root
def target(name):
 p=root/name
 assert not Path(name).is_absolute() and '..' not in Path(name).parts
 assert p.resolve().is_relative_to(root),name
 for part in [p,*list(p.parents)]:
  if part==root: break
  assert not part.is_symlink(),name
 return p
def digest(p): return hashlib.sha256(p.read_bytes()).hexdigest()
def snapshot():
 store=AppStore(root)
 with store.db.connect() as db:
  ids=[row['id'] for row in db.execute('SELECT id FROM applications ORDER BY id').fetchall()]
 apps=[store.get(id) for id in ids]
 assert not any(a.status=='running' for a in apps),'Delivery is running'
 entry=urlsplit(json.loads((root/'.local/harness-web/entry.json').read_text())['url'])
 login=urlunsplit((entry.scheme,'127.0.0.1:18888',entry.path,entry.query,entry.fragment))
 with httpx.Client(follow_redirects=True,timeout=30) as c:
  c.get(login).raise_for_status()
  r=c.post('http://127.0.0.1:18888/api/session/list',json={'type':'client-request',
   'rpcId':uuid.uuid4().hex,'method':'session/list','payload':{'args':{'_request':{}}}}).json()['result']
  assert r['ok']
  items=r['value']['items']
  assert not any(row.get('running') for row in items),'Native Session is running'
 app_rows=[]
 for a in apps:
  candidate=a.state.get('candidate') or {}
  cid=candidate.get('id')
  folder=root/'runs/apps'/a.id/'candidates'/str(cid)
  app_rows.append({'id':a.id,'status':a.status,'candidate':cid,
   'declared_sha256':candidate.get('source_sha256'),
   'actual_sha256':source_hash(folder) if cid and folder.is_dir() else None,
   'model_identity':(a.state.get('model') or {}).get('identity')})
 with store.db.connect() as db:
  legacy=db.execute('SELECT id FROM conversations ORDER BY id').fetchall()
 return {'applications':sorted(app_rows,key=lambda a:a['id']),
  'sessions':sorted(row['sessionId'] for row in items),
  'legacy': [row['id'] for row in legacy],
  'projects':sorted(row.id for row in ProjectStore(root).list())}

manifest=json.loads(Path(MANIFEST).read_text())
for name in manifest['delete']:
 parts=Path(name).parts
 assert parts and parts[0] in {'src','scripts','docs','tests','web','collab_web'},name
 assert not set(parts)&{'node_modules','__pycache__','.local','runs','.git'},name
 assert not Path(name).name.endswith('.env') and Path(name).suffix not in {'.key','.pem','.p12'},name
changed=[name for name,sha in manifest['sources'].items()
 if not target(name).is_file() or digest(target(name))!=sha]
deleted=[name for name in manifest['delete'] if target(name).is_file()]
for name in deleted: assert name not in manifest['sources'],name
for proc in Path('/proc').iterdir():
 if not proc.name.isdecimal(): continue
 try:
  cmd=(proc/'cmdline').read_bytes().replace(b'\0',b' ').decode(errors='replace')
  cwd=(proc/'cwd').resolve()
 except (FileNotFoundError,PermissionError,ProcessLookupError): continue
 assert not any(str(root/name) in cmd or (cwd==root and name in cmd)
  for name in deleted),'Retired file still used by a process'
 if str(root) in cmd or cwd.is_relative_to(root):
  for module in manifest.get('retired_modules',[]):
   assert ('-m '+module+' ') not in cmd,'Retired module still used by a process'
before=snapshot()
result={'changed':changed,'delete':deleted,'before':before}
if APPLY:
 if importlib.util.find_spec('pip') is None:
  installer=subprocess.run([str(root/'.venv/bin/python'),'-m','ensurepip','--upgrade'],
   capture_output=True,text=True)
  assert installer.returncode==0,'Offline installer unavailable; no source files changed'
 if importlib.util.find_spec('setuptools') is None:
  build=subprocess.run([str(root/'.venv/bin/python'),'-m','pip','install','setuptools==80.9.0',
   '--no-deps','--disable-pip-version-check','--index-url','https://pypi.tuna.tsinghua.edu.cn/simple',
   '--retries','1','--timeout','10'],capture_output=True,text=True)
  assert build.returncode==0,'Build tooling unavailable; no source files changed'
 backup=Path(BACKUP)
 assert backup.parent==root.parent/'pilot-cleanup-backups' and not backup.exists()
 backup.mkdir(parents=True)
 preimages={}
 with tarfile.open(backup/'preimages.tar.gz','w:gz') as tar:
  for name in sorted(set(changed+deleted)):
   p=target(name)
   if p.exists():
    assert p.is_file(),name
    preimages[name]=digest(p)
    tar.add(p,arcname=name,recursive=False)
 (backup/'manifest.json').write_text(json.dumps({'preimages':preimages,**result},indent=2))
 stage=backup/'stage'
 stage.mkdir()
 with tarfile.open(BUNDLE) as tar:
  remaining=set(manifest['sources'])
  for item in tar.getmembers():
   assert item.isfile() and item.name in remaining,'Unexpected or duplicate source archive member'
   remaining.remove(item.name)
   p=stage/item.name;p.parent.mkdir(parents=True,exist_ok=True)
   p.write_bytes(tar.extractfile(item).read())
   assert digest(p)==manifest['sources'][item.name],item.name
  assert not remaining,'Incomplete source archive'
 assert snapshot()==before,'State changed while staging release'
 # Recheck all preimages before the first mutation; atomic per-file rename.
 for name,sha in preimages.items(): assert digest(target(name))==sha,name
 for name in changed:
  p=target(name);p.parent.mkdir(parents=True,exist_ok=True)
  temporary=p.with_name(p.name+'.pilot-release-tmp')
  assert not temporary.exists(),name
  shutil.copyfile(stage/name,temporary)
  os.replace(temporary,p)
 for name in deleted:
  target(name).unlink()
  p=Path(name)
  if p.suffix=='.py':
   cache=target(str(p.parent/'__pycache__'))
   if cache.is_dir():
    for stale in cache.glob(p.stem+'.*.pyc'): stale.unlink()
 # Only the two retired frontend trees contain reinstallable npm caches.
 result['removed_caches']=[]
 for name in ('web/node_modules','collab_web/node_modules'):
  p=target(name)
  if p.exists():
   assert p.is_dir()
   p.replace(backup/('retired-'+Path(name).parent.name+'-node_modules'))
   result['removed_caches'].append(name)
 for name in ('web','collab_web','src/pilot_workbench','docs/diagrams','docs/schemas','docs/references'):
  p=target(name)
  if p.exists():
   for directory in sorted([d for d in p.rglob('*') if d.is_dir()],key=lambda d:len(d.parts),reverse=True):
    if not directory.is_symlink() and not any(directory.iterdir()):directory.rmdir()
   if not any(p.iterdir()): p.rmdir()
 result['backup']=str(backup)
 result['after_files']=snapshot()
 assert result['after_files']==before,'Application/history identity drift'
 result['sha_verified']=all(digest(target(name))==sha for name,sha in manifest['sources'].items())
 assert result['sha_verified']
 (backup/'result.json').write_text(json.dumps(result,indent=2))
print(json.dumps(result))
'''


def remote(client, program):
    stdin, stdout, stderr = client.exec_command('cd ' + REMOTE + ' && .venv/bin/python -E -', timeout=300)
    stdin.write(program)
    stdin.channel.shutdown_write()
    output = stdout.read().decode()
    stderr.read()
    status = stdout.channel.recv_exit_status()
    if status:
        raise RuntimeError('Remote release check failed (exit ' + str(status) + ')')
    return json.loads(output)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--apply', action='store_true')
    parser.add_argument('--cleanup-plan', type=Path)
    parser.add_argument('--report-dir', type=Path, help='Task-scoped release evidence under reports/')
    parser.add_argument('--backup-dir', type=Path, help='Local rollback archive directory (default: .local/release-backups)')
    args = parser.parse_args()
    stamp = datetime.now().strftime('%Y%m%d-%H%M%S') + '-' + uuid.uuid4().hex[:8]
    report = (ROOT / (args.report_dir or Path('reports/releases') / stamp)).resolve()
    if not report.is_relative_to(ROOT / 'reports'):
        raise ValueError('Release reports must stay under reports/')
    requested_backup = Path(os.path.abspath(ROOT / (args.backup_dir or Path('.local/release-backups'))))
    local_backups = requested_backup.resolve()
    if (requested_backup.is_relative_to(ROOT) or local_backups.is_relative_to(ROOT)) and not (
        requested_backup.is_relative_to(ROOT / '.local') and local_backups.is_relative_to(ROOT / '.local')
    ):
        raise ValueError('In-project backups must stay under .local/')
    raw = json.loads(args.cleanup_plan.read_text(encoding='utf-8')) if args.cleanup_plan else {'delete': []}
    delete, modules = raw.get('delete'), raw.get('retired_modules', [])
    if (not isinstance(delete, list) or not all(valid_delete(name) for name in delete)
            or not isinstance(modules, list) or not all(isinstance(m, str) and re.fullmatch(
                r'[A-Za-z_]\w*(?:\.[A-Za-z_]\w*)*', m, re.ASCII) for m in modules)):
        raise ValueError('Cleanup contains protected paths or invalid module names')
    cleanup = {'delete': delete, 'retired_modules': modules}
    names, data = prepare_release(archive=args.apply, cleanup=cleanup)
    if set(delete) & names.keys():
        raise ValueError('Cleanup overlaps release sources')
    manifest = {'sources': names, **cleanup}
    report.mkdir(parents=True, exist_ok=True)
    release_parent = PurePosixPath(REMOTE).parent
    incoming = str(release_parent / 'incoming' / ('pilot-release-' + stamp))
    backup = str(release_parent / 'pilot-cleanup-backups' / stamp)
    client, _ = connect()
    try:
        with client.open_sftp() as sftp:
            sftp.mkdir(incoming)
            with sftp.file(incoming + '/manifest.json', 'wb') as f:
                f.write(json.dumps(manifest, ensure_ascii=False).encode('utf-8'))
            if args.apply:
                sftp.putfo(data, incoming + '/source.tar.gz')
        settings = {'PROJECT_ROOT': REMOTE, 'MANIFEST': incoming + '/manifest.json', 'BUNDLE': incoming + '/source.tar.gz',
                    'BACKUP': backup, 'APPLY': args.apply}
        result = remote(client, '\n'.join(k + '=' + repr(v) for k, v in settings.items()) + '\n' + REMOTE_PROGRAM)
        filename = 'remote-applied.json' if args.apply else 'remote-plan.json'
        (report / filename).write_text(json.dumps(result, indent=2), encoding='utf-8')
        if args.apply:
            local_backups.mkdir(parents=True, exist_ok=True)
            with client.open_sftp() as sftp:
                sftp.get(backup + '/preimages.tar.gz', str(local_backups / ('preimages-' + stamp + '.tar.gz')))
            stdin, stdout, stderr = client.exec_command('cd ' + REMOTE + ' && .venv/bin/python scripts/pilot.py run --require-data-disk -- .venv/bin/python -m compileall -q src scripts && .venv/bin/python scripts/pilot.py run --require-data-disk -- .venv/bin/python -m pip install --no-index --no-deps --no-build-isolation -e . && bash scripts/harness-ui-rollout.sh', timeout=300)
            output, error = stdout.read().decode(), stderr.read().decode()
            status = stdout.channel.recv_exit_status()
            (report / 'rollout.log').write_text(output + error, encoding='utf-8')
            assert status == 0, 'Host refresh failed; inspect rollout.log and saved preimages'
        print(json.dumps({'changed': len(result['changed']), 'deleted': len(result['delete']),
                          'applied': args.apply, 'backup': result.get('backup'), 'report': filename}))
    finally:
        client.close()


if __name__ == '__main__':
    main()
