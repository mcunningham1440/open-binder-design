"""Share predictor loads across up to five designs, retaining per-design/seed outputs."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import shlex
import shutil
import subprocess
import time

from evaluation.grade import digest, prediction_command, save, validate_seeds

DESIGNS_PER_BATCH = 5


def members(design):
    designs = design if isinstance(design, list) else [design]
    if (not 1 <= len(designs) <= DESIGNS_PER_BATCH
            or any(not isinstance(d, str) or not re.fullmatch(r'd\d{3}', d) for d in designs)
            or len(set(designs)) != len(designs)):
        raise ValueError('Expected one to five distinct evaluation designs')
    return designs


def identity(design, model, seeds):
    members(design)
    return {'designs' if isinstance(design, list) else 'design': design, 'model': model, 'seeds': seeds}


def batch_folder(root, design, model, batch):
    if not re.fullmatch(r'batch-[a-f0-9]{24}', batch):
        raise ValueError('Invalid batch identity')
    members(design)
    parent = Path(root) if isinstance(design, list) else Path(root) / design / model
    return parent / 'batches' / batch


def batch_id(design, model, seeds, attempt=0):
    return 'batch-' + hashlib.sha256(json.dumps([design, model, seeds, attempt]).encode()).hexdigest()[:24]


def native_pair(native, model):
    native = Path(native)
    paes = list(native.rglob('*full_data_sample_*.json' if model == 'protenix' else '*_pae.npz'))
    structures = list(native.rglob('*.cif'))
    if len(paes) != 1 or len(structures) != 1:
        raise ValueError('Expected one native structure/PAE pair')
    return structures[0], paes[0]


def route(root, design, model, seeds, batch, native=None):
    """Copy complete seed outputs atomically; retain every original batch artifact."""
    folder = Path(root) / design / model
    shared = native is not None
    native = Path(native) if shared else folder / 'batches' / batch / 'native'
    completed, missing = [], []
    for seed in seeds:
        if shared and model == 'protenix':
            sources = [p for p in (native / design / f'seed_{seed}').rglob('*') if p.is_file()]
        elif shared:
            pattern = re.compile(re.escape(f'{design}__{model}__s{seed}') + r'_x\d+(?:_|\.)')
            sources = [p for p in native.rglob('*') if p.is_file() and pattern.match(p.name)]
        elif model == 'protenix':
            sources = [p for p in native.rglob('*') if p.is_file() and f'seed_{seed}' in p.parts]
        else:
            sources = [p for p in native.rglob('*') if p.is_file() and re.search(r'__s' + str(seed) + r'_x\d+(?:_|\.)', p.name)]
        destination = folder / str(seed) / 'native'
        temporary = folder / str(seed) / ('.native-' + batch)
        if temporary.exists():
            shutil.rmtree(temporary)
        temporary.mkdir(parents=True)
        for source in sources:
            relative = source.relative_to(native)
            target = temporary / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)
        try:
            native_pair(temporary, model)
        except ValueError:
            missing.append(seed)
            shutil.rmtree(temporary)
            continue
        if destination.exists():
            existing = {p.relative_to(destination).as_posix(): digest(p) for p in destination.rglob('*') if p.is_file()}
            incoming = {p.relative_to(temporary).as_posix(): digest(p) for p in temporary.rglob('*') if p.is_file()}
            if existing != incoming:
                raise ValueError('Refusing to overwrite an existing prediction unit')
            shutil.rmtree(temporary)
        else:
            temporary.replace(destination)
        completed.append(seed)
    return {'completed': completed, 'missing': missing}


def collect(root, design, model, seeds, batch, returncode):
    expected = identity(design, model, seeds)
    folder = batch_folder(root, design, model, batch)
    receipt = folder / 'result.json'
    if not (folder / 'recipe.json').exists():
        return None
    recipe = json.loads((folder / 'recipe.json').read_text())
    if any(recipe.get(k) != v for k, v in expected.items()):
        raise ValueError('Batch collection identity changed')
    if receipt.exists():
        result = json.loads(receipt.read_text())
        if any(result.get(k) != v for k, v in expected.items()) or result['batch'] != batch:
            raise ValueError('Batch receipt identity changed')
        return result
    started_path = folder / 'started.json'
    started = json.loads(started_path.read_text()) if started_path.exists() else {'started_at': None}
    routed = ({'units': {d: route(root, d, model, seeds, batch, folder / 'native') for d in design}}
              if isinstance(design, list) else route(root, design, model, seeds, batch))
    result = {**routed, 'exit_code': returncode,
              'started_at': started['started_at'], 'finished_at': time.time(),
              'batch': batch, **expected,
              'source_sha256': digest(__file__)}
    save(receipt, result)
    return result


def run(root, design, model, seeds, batch, policy_file):
    policy = json.loads(Path(policy_file).read_text())
    validate_seeds(policy.get('seeds'))
    if not seeds or len(set(seeds)) != len(seeds) or any(s not in policy['seeds'] for s in seeds):
        raise ValueError('Batch seeds must be a nonempty subset of the saved seeds')
    designs = members(design)
    folder = batch_folder(root, design, model, batch)
    folder.mkdir(parents=True, exist_ok=True)
    recipe = {**identity(design, model, seeds), 'policy': policy}
    recipe_path, receipt = folder / 'recipe.json', folder / 'result.json'
    if recipe_path.exists() and json.loads(recipe_path.read_text()) != recipe:
        raise ValueError('Batch recipe changed')
    save(recipe_path, recipe)
    if receipt.exists():
        return collect(root, design, model, seeds, batch, 0)
    if (folder / 'started.json').exists():
        raise RuntimeError('Interrupted predictor process: preserve artifacts and use a new batch identity')
    inputs = []
    directory, args = None, None
    for member in designs:
        workdir, shell = prediction_command(root, member, model, seeds[0], policy).split('\n', 1)
        command = shlex.split(shell)
        source = Path(command[command.index('--input') + 1])
        item = json.loads(source.read_text())
        if len(item) != 1 or item[0].get('name' if model == 'protenix' else 'id') != member:
            raise ValueError('Predictor input design identity changed')
        if model != 'protenix':
            item[0]['seeds'] = seeds
        inputs.extend(item)
        command[command.index('--input') + 1] = str(folder / 'input.json')
        command[command.index('--out_dir') + 1] = str(folder / 'native')
        command[command.index('--seeds') + 1] = ','.join(map(str, seeds))
        if args is not None and (command != args or workdir != directory):
            raise ValueError('Cannot share a load across different predictor settings')
        directory, args = workdir, command
    if isinstance(design, list) and model == 'protenix':
        # Stock Protenix seeds once per JSON file, then iterates its designs.
        # Its directory interface loads the model once but calls infer_predict
        # separately for each singleton file, preserving per-design seed resets.
        (folder / 'inputs').mkdir(exist_ok=True)
        for item in inputs:
            save(folder / 'inputs' / (item['name'] + '.json'), [item])
        args[args.index('--input') + 1] = str(folder / 'inputs')
    else:
        save(folder / 'input.json', inputs)
    started = time.time()
    save(folder / 'started.json', {'started_at': started, 'command': args})
    result = subprocess.run(args, cwd=shlex.split(directory)[1])
    return collect(root, design, model, seeds, batch, result.returncode)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('root'); parser.add_argument('design'); parser.add_argument('model')
    parser.add_argument('batch'); parser.add_argument('seeds'); parser.add_argument('policy')
    parser.add_argument('--collect', action='store_true'); parser.add_argument('--exit-code', type=int, default=1)
    parser.add_argument('--design-batch', action='store_true', help='Comma-separated designs, at most five')
    args = parser.parse_args()
    design = args.design.split(',') if args.design_batch else args.design
    seeds = [int(s) for s in args.seeds.split(',')]
    result = (collect(args.root, design, args.model, seeds, args.batch, args.exit_code) if args.collect
              else run(args.root, design, args.model, seeds, args.batch, args.policy))
    print(json.dumps(result))
    missing = any(v['missing'] for v in result['units'].values()) if result and 'units' in result else result and result['missing']
    raise SystemExit(0 if args.collect or (not missing and result['exit_code'] == 0) else 1)
