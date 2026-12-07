"""Create an audited package-firewall Dockerfile overlay; preserve upstream sources."""
import hashlib
import json
from pathlib import Path
import shutil


def protected_dockerfile(context, dockerfile):
    context, dockerfile = Path(context), Path(dockerfile)
    source = dockerfile.read_text()
    guard = context / '.sfw'
    guard.mkdir(exist_ok=True)
    shutil.copy2('/usr/local/bin/sfw', guard / 'sfw')
    (guard / 'sfw').chmod(0o755)
    ignore = context / '.dockerignore'
    patterns = '\n.env\n.env.*\n**/.env*\n**/*.pem\n**/*.key\n**/*.crt\n**/credentials.json\n.git\n**/.git\n**/node_modules\n**/__pycache__\n.venv\n.open-binder-design\n.DS_Store\n'
    existing = ignore.read_text() if ignore.exists() else ''
    original = guard / 'dockerignore-original.json'
    if not original.exists():
        original.write_text(json.dumps({'exists': ignore.exists(), 'content': existing}))
    if patterns not in existing:
        ignore.write_text(existing + '\n# Open Binder Design build exclusions' + patterns)
    lines = []
    transport = "RUN set -e; for f in /etc/apt/sources.list /etc/apt/sources.list.d/*.list /etc/apt/sources.list.d/*.sources; do if [ -f \"$f\" ]; then sed -i 's|http://|https://|g' \"$f\"; fi; done"
    for line in source.splitlines():
        if line.startswith('SHELL '):
            shell = json.loads(line.removeprefix('SHELL '))
            line = 'SHELL ' + json.dumps(['/usr/local/bin/sfw', *shell])
        lines.append(line)
        if line.startswith('FROM '):
            lines += ['COPY .sfw/sfw /usr/local/bin/sfw', transport,
                      'SHELL ["/usr/local/bin/sfw", "/bin/sh", "-c"]']
    digest = hashlib.sha256(source.encode()).hexdigest()
    out = guard / (digest[:16] + '.Dockerfile')
    out.write_text('\n'.join(lines) + '\n')
    out.with_suffix('.json').write_text(json.dumps({
        'source': str(dockerfile.relative_to(context)), 'source_sha256': digest,
        'overlay_sha256': hashlib.sha256(out.read_bytes()).hexdigest(),
        'sfw_sha256': hashlib.sha256((guard / 'sfw').read_bytes()).hexdigest(),
        'purpose': 'Package firewall and HTTPS transport only; scientific pins unchanged',
    }, indent=2) + '\n')
    return out


if __name__ == '__main__':
    import sys
    if sys.argv[1] == '--restore-ignore':
        context = Path(sys.argv[2])
        original = json.loads((context / '.sfw/dockerignore-original.json').read_text())
        ignore = context / '.dockerignore'
        if original['exists']:
            ignore.write_text(original['content'])
        else:
            ignore.unlink(missing_ok=True)
    else:
        print(protected_dockerfile(sys.argv[1], sys.argv[2]))
