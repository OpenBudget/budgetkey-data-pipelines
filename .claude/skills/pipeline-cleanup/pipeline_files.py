"""Production's files of one pipeline, for removing or converting it. Reads only public data.

    info <pipeline>                   its steps, dependencies, files and their dates
    fetch <pipeline> <dir>            downloads its input files into <dir>/inputs and its output files into
                                      <dir>/production, in the same tree as /var/datapackages
                                      (--outputs-only, --inputs-only)
    run <pipeline> <dir> <name>       copies <dir>/inputs to <dir>/<name> and runs the pipeline there with dpp, instead
                                      of in /var/datapackages (--ref origin/master: that version of the code, and not
                                      the working tree). It has an empty database, <dir>/<name>/db.sqlite, or the one in
                                      --db postgresql://... (a temporary one, never production's)
    compare <old> <new>               compares two datapackage folders: resources, schema, and all the rows
                                      (--ignore field,field  --float-digits N)

<pipeline> is as in the status page: supports/supports-by-entity
"""
import argparse
import collections
import csv
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from email.utils import parsedate_to_datetime

STATUS = 'https://pipelines.obudget.org/api/raw/'
FILES = 'https://next.obudget.org/datapackages/'
ROOT = '/var/datapackages/'
PIPELINES = 'datapackage_pipelines_budgetkey/pipelines/'
csv.field_size_limit(sys.maxsize)


def open_url(url, method='GET'):
    request = urllib.request.Request(url, headers={'User-Agent': 'pipelines-check'}, method=method)
    return urllib.request.urlopen(request, timeout=120)


def open_data(folder, path, method='GET'):
    """A data file. Without a new address each time, the CDN may give a copy that is hours old"""
    return open_url('%s%s/%s?nocache=%s' % (FILES, folder, urllib.parse.quote(path), uuid.uuid4().hex), method)


def status(pipeline):
    return json.load(open_url(STATUS + pipeline))


def strings(value, key=''):
    if isinstance(value, dict):
        for k, v in value.items():
            yield from strings(v, k)
    elif isinstance(value, list):
        for v in value:
            yield from strings(v, key)
    elif isinstance(value, str):
        yield str(key), value


def clean(path):
    return re.sub(r'/?(datapackage\.json)?$', '', path)


def flow_sources(pipeline, steps):
    """The source of the pipeline's own Python steps, which may read and write files too"""
    for step in steps:
        parameters = step.get('parameters') or {}
        name = parameters.get('__flow') if step.get('run') == 'flow' else step.get('run')
        folder = PIPELINES + os.path.dirname(pipeline)
        path = os.path.normpath(os.path.join(folder, (name or '').replace('..', '../').replace('.', '/') + '.py'))
        for candidate in (path, os.path.join(folder, '%s.py' % name)):
            if os.path.isfile(candidate):
                with open(candidate) as f:
                    yield candidate, f.read()
                break


def files_of(pipeline, spec):
    """(inputs, outputs, unclear) folders under /var/datapackages"""
    inputs, outputs, unclear = set(), set(), set()
    steps = spec.get('pipeline') or []
    for step in steps:
        for key, value in strings(step.get('parameters') or {}):
            if value.startswith(ROOT):
                (outputs if key in ('out-path', 'out_path') else inputs).add(clean(value[len(ROOT):]))
            elif value.startswith('dependency://'):
                inputs.add(dependency(value[len('dependency://'):].strip()))
    for _, source in flow_sources(pipeline, steps):
        for before, path in re.findall(r'(.{0,80})/var/datapackages/([\w/.\-]+)', source):
            constant = re.match(r'(\w+) *= *[\'"]$', before)
            if constant:    # Look at where it's used
                before = ' '.join(re.findall(r'(\w+\()%s\b' % constant.group(1), source))
            target = outputs if 'dump_to_path(' in before else inputs if 'load(' in before else unclear
            target.add(clean(path))
    return inputs - outputs, outputs, unclear - inputs - outputs


def dependency(pipeline):
    """The folder that dependency://<pipeline> stands for"""
    pipeline = re.sub(r'^\./', '', pipeline)
    outputs = files_of(pipeline, status(pipeline)['pipeline'])[1]
    if len(outputs) != 1:
        raise SystemExit('Expected one output of %s, and found: %s' % (pipeline, sorted(outputs)))
    return outputs.pop()


def modified(folder):
    """When the data was written, or None. (datapackage.json is also written by runs that fail)"""
    try:
        package = json.load(open_url(FILES + folder + '/datapackage.json'))
        dates = [open_data(folder, path, 'HEAD').headers['Last-Modified']
                 for path in paths_of(package)]
        return max(map(parsedate_to_datetime, dates)) if dates else None
    except urllib.error.HTTPError:
        return None


def paths_of(package):
    for resource in package['resources']:
        path = resource['path']
        yield from ([path] if isinstance(path, str) else path)


def info(pipeline):
    data = status(pipeline)
    spec = data['pipeline']
    inputs, outputs, unclear = files_of(pipeline, spec)
    print('State:       ', data['state'])
    print('Schedule:    ', (spec.get('schedule') or {}).get('crontab'))
    print('Steps:       ', ', '.join(str((s.get('parameters') or {}).get('__flow') or s.get('run'))
                                     for s in spec.get('pipeline') or []))
    print('Depends on:  ', ', '.join(d.get('pipeline', '?') for d in spec.get('dependencies') or []) or 'nothing')
    for path, _ in flow_sources(pipeline, spec.get('pipeline') or []):
        print('Own code:    ', path)
    dates = {}
    for title, folders in (('Input', inputs), ('Output', outputs), ('In the code', unclear)):
        for folder in sorted(folders):
            dates[folder] = modified(folder)
            print('%-13s' % (title + ':'), folder, dates[folder].strftime('%Y-%m-%d %H:%M UTC') if dates[folder]
                  else 'NO FILES')
    tables = [t for s in spec.get('pipeline') or [] if isinstance((s.get('parameters') or {}).get('tables'), dict)
              for t in s['parameters']['tables']]
    print('Tables:      ', ', '.join(tables) or 'none in the YAML (check the code for dump_to_sql)')
    written = [dates[f] for f in outputs if dates[f]]
    newer = [f for f in inputs if dates[f] and written and dates[f] > min(written)]
    if newer:
        print('\nWARNING: newer than the output, so the output was made from other data:', ', '.join(sorted(newer)))
    return inputs, outputs


def download(folder, target):
    base = os.path.join(target, folder)
    os.makedirs(base, exist_ok=True)
    with open_url(FILES + folder + '/datapackage.json') as r:
        content = r.read()
    for path in paths_of(json.loads(content)):
        out = os.path.normpath(os.path.join(base, path))
        if not out.startswith(os.path.normpath(base) + os.sep):
            raise ValueError('Unexpected path in %s: %s' % (folder, path))
        os.makedirs(os.path.dirname(out), exist_ok=True)
        with open_data(folder, path) as r, open(out, 'wb') as f:
            shutil.copyfileobj(r, f)
        print('  %s (%.1f MB)' % (out, os.path.getsize(out) / 1e6))
    with open(os.path.join(base, 'datapackage.json'), 'wb') as f:
        f.write(content)


def fetch(pipeline, target, which):
    inputs, outputs = info(pipeline)
    print()
    for name, folders in (('inputs', inputs), ('production', outputs)):
        for folder in sorted(folders) if which in (None, name) else ():
            try:
                download(folder, os.path.join(target, name))
            except urllib.error.HTTPError as e:
                print('  %s: not available (%s)' % (folder, e))


def run(pipeline, target, name_of_run, ref, db=None):
    """Runs a copy of the code in which only this pipeline is defined, and the paths are of a local folder"""
    import yaml
    out = os.path.abspath(os.path.join(target, name_of_run))
    if name_of_run in ('inputs', 'production') or os.path.exists(out):
        raise SystemExit('Choose a name that is not in use: ' + out)
    shutil.copytree(os.path.join(target, 'inputs'), out)    # Copied, as some pipelines write over their input
    folder, name = os.path.split(pipeline)
    spec_path = os.path.join(PIPELINES, folder, 'pipeline-spec.yaml')
    with tempfile.TemporaryDirectory() as tree:
        # The tracked files only: `git add` new ones before running
        names = subprocess.run(['git', 'ls-tree', '-r', '--name-only', '-z', ref, PIPELINES.split('/')[0]] if ref else
                               ['git', 'ls-files', '-z', PIPELINES.split('/')[0]],
                               check=True, capture_output=True, text=True).stdout.split('\0')
        if ref:
            archive = subprocess.run(['git', 'archive', ref, PIPELINES.split('/')[0]], check=True, capture_output=True)
            subprocess.run(['tar', '-x', '-C', tree], input=archive.stdout, check=True)
        else:
            for path in filter(os.path.isfile, names):
                os.makedirs(os.path.dirname(os.path.join(tree, path)), exist_ok=True)
                shutil.copy(path, os.path.join(tree, path))
        with open(os.path.join(tree, spec_path)) as f:
            spec = yaml.safe_load(f)[name]
        spec.pop('schedule', None)
        spec.pop('dependencies', None)
        for path in filter(None, names):
            path = os.path.join(tree, path)
            if os.path.isfile(path) and path.endswith(('pipeline-spec.yaml', '.source-spec.yaml')):
                os.remove(path)
            elif path.endswith('.py') and os.path.isfile(path):
                with open(path) as f:
                    source = f.read()
                if ROOT[:-1] in source:
                    with open(path, 'w') as f:
                        f.write(source.replace(ROOT[:-1], out))
        with open(os.path.join(tree, spec_path), 'w') as f:
            text = yaml.dump({name: spec}, allow_unicode=True, sort_keys=False, width=10000)
            # There's no status to look them up in, as the other pipelines aren't here
            text = re.sub(r'dependency://([\w./\-]+)', lambda m: '%s%s/datapackage.json' % (ROOT, dependency(m[1])), text)
            f.write(text.replace(ROOT[:-1], out))
        db = db or 'sqlite:///' + os.path.join(out, 'db.sqlite')
        env = dict(os.environ, PYTHONPATH=tree, DPP_DB_ENGINE=db, DATAFLOWS_DB_ENGINE=db,
                   DPP_PROCESSOR_PATH=os.path.join(tree, PIPELINES.split('/')[0], 'processors'),
                   PATH=os.path.dirname(sys.executable) + os.pathsep + os.environ['PATH'])
        started = time.time()
        code = subprocess.run(['dpp', 'run', './' + os.path.dirname(spec_path) + '/' + name], cwd=tree, env=env).returncode
        print('%s in %.0f seconds. Files: %s' % ('Finished' if code == 0 else 'FAILED', time.time() - started, out))
        return code


def load_package(folder):
    with open(os.path.join(folder, 'datapackage.json')) as f:
        return json.load(f)


def rows_of(folder, resource, ignore, digits):
    path = resource['path'] if isinstance(resource['path'], str) else resource['path'][0]
    numbers = {f['name'] for f in resource['schema']['fields'] if f['type'] == 'number'}
    structured = {f['name'] for f in resource['schema']['fields'] if f['type'] in ('array', 'object')}
    with open(os.path.join(folder, path), newline='') as f:
        for row in csv.DictReader(f):
            for k in list(row):
                v = row[k]
                if k in ignore:
                    del row[k]
                elif v:
                    try:
                        if k in numbers:
                            row[k] = '%.*f' % (digits, float(v))
                        elif k in structured:
                            row[k] = json.dumps(json.loads(v), sort_keys=True, ensure_ascii=False)
                    except ValueError:    # Not a valid value: compare it as it is
                        pass
            yield tuple(sorted(row.items()))


def compare(old, new, ignore, digits, examples=5):
    same = True

    def differ(*args):
        nonlocal same
        same = False
        print('DIFFERENT:', *args)
    a, b = load_package(old), load_package(new)
    ra, rb = ({r['name']: r for r in p['resources']} for p in (a, b))
    if list(ra) != list(rb):
        differ('resources', list(ra), list(rb))
    for name in [n for n in ra if n in rb]:
        sa, sb = ra[name]['schema'], rb[name]['schema']
        fa, fb = ({f['name']: f for f in s['fields'] if f['name'] not in ignore} for s in (sa, sb))
        if list(fa) != list(fb):
            differ(name, 'fields', 'only in old: %s,' % [f for f in fa if f not in fb],
                   'only in new: %s' % [f for f in fb if f not in fa] if set(fa) != set(fb) else 'only the order')
        for f in fa:
            if f in fb and fa[f] != fb[f]:
                differ(name, 'field', fa[f], '->', fb[f])
        if (sa.get('primaryKey') or []) != (sb.get('primaryKey') or []):
            differ(name, 'primary key', sa.get('primaryKey'), sb.get('primaryKey'))
        old_rows, new_rows = (list(rows_of(d, r[name], ignore, digits)) for d, r in ((old, ra), (new, rb)))
        ca, cb = collections.Counter(old_rows), collections.Counter(new_rows)
        gone, added = ca - cb, cb - ca
        print('%s: %d rows in old, %d in new' % (name, len(old_rows), len(new_rows)))
        if gone or added:
            differ(name, '%d rows only in old, %d only in new' % (sum(gone.values()), sum(added.values())))
            for title, rows in (('old', gone), ('new', added)):
                for row in list(rows)[:examples]:
                    print('  only in %s: %s' % (title, json.dumps(dict(row), ensure_ascii=False)[:400]))
        elif old_rows != new_rows:
            print('  the same rows, in a different order')
    print('SAME' if same else 'NOT THE SAME')
    return same


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest='command', required=True)
    commands.add_parser('info').add_argument('pipeline')
    p = commands.add_parser('fetch')
    p.add_argument('pipeline')
    p.add_argument('dir')
    p.add_argument('--outputs-only', dest='which', action='store_const', const='production')
    p.add_argument('--inputs-only', dest='which', action='store_const', const='inputs')
    p = commands.add_parser('run')
    p.add_argument('pipeline')
    p.add_argument('dir')
    p.add_argument('name')
    p.add_argument('--ref')
    p.add_argument('--db')
    p = commands.add_parser('compare')
    p.add_argument('old')
    p.add_argument('new')
    p.add_argument('--ignore', default='')
    p.add_argument('--float-digits', type=int, default=6)
    args = parser.parse_args()
    if args.command == 'info':
        info(args.pipeline)
    elif args.command == 'fetch':
        fetch(args.pipeline, args.dir, args.which)
    elif args.command == 'run':
        sys.exit(run(args.pipeline, args.dir, args.name, args.ref, args.db))
    elif not compare(args.old, args.new, set(filter(None, args.ignore.split(','))), args.float_digits):
        sys.exit(1)
