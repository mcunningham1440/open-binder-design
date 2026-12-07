"""One fixed-seed FreeBindCraft trajectory, including low-confidence outputs.

Infrastructure control only. Transform the pinned entrypoint in memory; never
modify the image or the scientific agent's FreeBindCraft implementation.
"""
import hashlib
import math
from pathlib import Path
import sys

SOURCE_SHA256 = '919dd91af0e8a0c4e288ee14fedec547917189b9bd909721ee2aaa8ea35f665f'


def bounded_source(source):
    if hashlib.sha256(source).hexdigest() != SOURCE_SHA256:
        raise ValueError('Unexpected FreeBindCraft entrypoint; review the pinned control')
    text = source.decode()
    before = '### start design loop\nwhile True:'
    after = ('### One readiness attempt, independent of accepted/relaxed output counts.\n'
             'np.random.seed(0)\nfor _readiness_attempt in range(1):')
    seed = 'seed = int(np.random.randint(0, high=999999, size=1, dtype=int)[0])'
    if text.count(before) != 1 or text.count(seed) != 1:
        raise ValueError('FreeBindCraft readiness context is not unique')
    return text.replace(before, after).replace(seed, 'seed = 0')


def verify_outputs(root):
    paths = list(Path(root).glob('Trajectory/**/*.pdb'))
    if not paths:
        raise ValueError('No FreeBindCraft trajectory structure was generated')
    for path in paths:
        atoms = [line for line in path.read_text().splitlines() if line.startswith('ATOM  ')]
        if not atoms or not any(line[21:22] == 'B' for line in atoms):
            raise ValueError('Missing binder coordinates: ' + str(path))
        if any(not math.isfinite(float(line[start:start + 8]))
               for line in atoms for start in (30, 38, 46)):
            raise ValueError('Nonfinite FreeBindCraft coordinates: ' + str(path))
    return paths


if __name__ == '__main__':
    source = Path('/app/bindcraft.py')
    sys.path.insert(0, '/app')
    sys.argv[0] = str(source)
    exec(compile(bounded_source(source.read_bytes()), str(source), 'exec'),
         {'__name__': '__main__', '__file__': str(source)})
    verify_outputs('/workspace/design')
    print('One fixed-seed trajectory produced finite binder coordinates; confidence is not a readiness gate')
