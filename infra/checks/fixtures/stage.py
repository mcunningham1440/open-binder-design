"""Stage documented upstream fixtures and commands for infrastructure checks only."""
import copy
import json
from pathlib import Path
import shutil

def stage(root, checks, project):
    fixtures = checks / 'fixtures'
    fixtures.mkdir(parents=True, exist_ok=True)
    from infra.image.snapshot.runtime_assets import FIXTURES

    def asset(name):
        path = root / 'runtime-fixtures' / name
        return path if path.exists() else root / FIXTURES[name]

    sample = json.loads(asset('w4_public_slice.json').read_text())[0]
    sample['seeds'] = [0]
    sample['num_diffusion_samples'] = 1
    (fixtures / 'fast.json').write_text(json.dumps([sample], indent=2))
    full = copy.deepcopy(sample)
    full['sequences'][1]['msa'] = '/checks/fixtures/target.a3m'
    (fixtures / 'full_msa.json').write_text(json.dumps([full], indent=2))
    shutil.copyfile(asset('target.a3m'), fixtures / 'target.a3m')
    # Protenix fixture's alignment paths refer to the matching immutable image.
    protenix = asset('p199.json').read_text()
    (fixtures / 'protenix.json').write_text(protenix.replace('__KIT__', '/kit/protenix_v2/opt/forward/flashpairformer'))
    shutil.copyfile(project / 'infra/checks/fixtures/prediction_commands.md', fixtures / 'prediction_commands.md')
    shutil.copyfile(project / 'infra/checks/fixtures/normalize.py', checks / 'validate_prediction.py')
    shutil.copyfile(project / 'infra/checks/fixtures/freebindcraft.py', checks / 'freebindcraft.py')
    for path in [checks, *checks.rglob('*')]:
        path.chmod(0o755 if path.is_dir() else 0o644)
    print('Staged infrastructure fixtures, commands and validation helper for /checks')


if __name__ == '__main__':
    stage(Path('/opt/open-binder-design-models'), Path('/opt/open-binder-design/checks'), Path('/opt/open-binder-design/project'))
