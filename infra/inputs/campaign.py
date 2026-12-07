"""Stage the campaign's reading files from verified, complete source packages."""
from pathlib import Path
import shutil
import tempfile

from infra.inputs.config import load_plan, gpu_model
from infra.inputs.literature import verify as verify_literature
from infra.inputs.target import verify as verify_target


def stage(project: Path, destination: Path):
    plan = load_plan()
    target = project / 'targets' / plan['target']
    literature = project / 'campaign-literature'
    verify_target(target, plan['target'])
    verify_literature(literature)
    if destination.is_symlink() or destination.resolve().is_relative_to(project.resolve()):
        raise ValueError('Campaign data must be a separate managed directory')
    destination.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix='campaign-data-', dir=destination.parent) as temporary:
        staged = Path(temporary) / 'data'
        staged.mkdir()
        # Explicit selections keep evaluator settings, fixtures and archival metadata off /data.
        files = {
            'TOOLS.md': project / 'infra/runtime/docs/tools.md',
            'PREDICTION_IO.md': project / 'infra/runtime/docs/prediction_io.md',
            'target/scoring_construct.fasta': target / 'scoring_construct.fasta',
            'target/msa/scoring_construct.a3m': target / 'msa/scoring_construct.a3m',
            'target/msa/scoring_construct.meta.json': target / 'msa/scoring_construct.meta.json',
            'literature/INDEX.md': literature / 'INDEX.md',
        }
        if (target / 'scoring_assembly.json').exists():
            files['target/scoring_assembly.json'] = target / 'scoring_assembly.json'
        for name, source in files.items():
            output = staged / name
            output.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, output)
        tools = staged / 'TOOLS.md'
        tools.write_text(tools.read_text().replace('${gpu_model}', gpu_model(plan)))
        for name, source in {
            'target/uniprot': target / 'uniprot',
            'target/pdb': target / 'pdb',
            'literature/corpus': literature / 'corpus',
            'model-guides': project / 'agent/prompts/model-guides',
        }.items():
            shutil.copytree(source, staged / name)
        for path in [staged, *staged.rglob('*')]:
            path.chmod(0o755 if path.is_dir() else 0o644)
        # Replace rather than merge to remove previously staged policies and fixtures.
        if destination.exists():
            shutil.rmtree(destination)
        staged.replace(destination)
