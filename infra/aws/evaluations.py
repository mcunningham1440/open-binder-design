"""Operator staging, explicit legacy import and reconciliation of final evaluations."""
import csv
import hashlib
import json
from pathlib import PurePosixPath
import re
import tarfile
import tempfile
import statistics

import boto3

from infra.runtime.evaluation import request as requests
from infra.inputs.config import ROOT


def copy_artifact(s3, ref, bucket):
    source_bucket, key = requests.location(ref)
    if source_bucket == bucket:
        return ref
    with tempfile.TemporaryFile() as stream:
        digest = hashlib.sha256()
        from infra.runtime.retained import get_object
        with get_object(s3, Bucket=source_bucket, Key=key)['Body'] as body:
            for chunk in iter(lambda: body.read(8 * 1024**2), b''):
                digest.update(chunk)
                stream.write(chunk)
        if digest.hexdigest() != ref['sha256']:
            raise ValueError('Source evaluation artifact checksum mismatch')
        stream.seek(0)
        target = 'jobs/evaluation-imports/' + ref['sha256']
        s3.upload_fileobj(stream, bucket, target)
    checked = hashlib.sha256()
    with s3.get_object(Bucket=bucket, Key=target)['Body'] as body:
        for chunk in iter(lambda: body.read(8 * 1024**2), b''):
            checked.update(chunk)
    if checked.hexdigest() != ref['sha256']:
        raise ValueError('Staged evaluation artifact checksum mismatch')
    return {'artifact': f's3://{bucket}/{target}', 'sha256': ref['sha256']}


def stage_queue(state, s3, bucket, save):
    if state.get('evaluation_inputs_archive'):
        return
    owner = state['plan']['thread'] + ':' + state['plan_sha256']
    entries = state.setdefault('evaluation_entries', [])
    items = state['plan']['evaluation_queue']
    for index, item in enumerate(items):
        if index < len(entries) and entries[index].get('staged'):
            continue
        request = requests.validate(json.loads(requests.read(s3, item['request'])))
        if request['target'] != item['target'] or request['science'] != requests.science(ROOT):
            raise ValueError('Queue target or scientific code differs from frozen request')
        origin_bucket, _ = requests.location(item['request'])
        current, _ = requests.ownership(s3, origin_bucket, request)
        if (current or {}).get('result', {}).get('status') == 'completed':
            raise ValueError('Evaluation is already complete; use its saved results')
        checkpoint_ref = (current or {}).get('checkpoint')
        if index == len(entries):
            entries.append(dict(request=request, request_ref=item['request'], checkpoint_ref=checkpoint_ref,
                                additional_seconds_per_design=item.get('additional_seconds_per_design', 0), owner=owner))
            save(state)
        entry = entries[index]
        if entry['request_ref'] != item['request']:
            raise ValueError('Frozen evaluation queue changed')
        # Conditional ownership is persisted before acquisition. A retry adopts
        # only this exact frozen owner; another deployment cannot run these units.
        entry['claim'] = requests.claim(s3, origin_bucket, request, owner, entry['checkpoint_ref'])
        save(state)
        checkpoint = json.loads(requests.read(s3, entry['checkpoint_ref'])) if entry['checkpoint_ref'] else None
        if checkpoint and (checkpoint['request_id'] != request['id'] or not checkpoint.get('quiesced')):
            raise ValueError('Invalid continuation checkpoint')
        entry['checkpoint'] = checkpoint
        refs = [request['submission'], request['inputs'], item['request']]
        if checkpoint:
            refs.append(checkpoint['archive'])
        entry['artifacts'] = {ref['sha256']: copy_artifact(s3, ref, bucket) for ref in refs}
        entry['local_request_ref'] = entry['artifacts'][item['request']['sha256']]
        entry['staged'] = True
        save(state)
    # Preserve the operator's configured order, including continuations.
    state['evaluation_inputs_archive'] = requests.put(s3, bucket, 'jobs/evaluation-queues', requests.encoded(entries))
    save(state)


def reconcile(run_dir, *, ledger=False):
    """Release claims only after the exact owner's terminal cleanup is verified."""
    frozen = json.loads((run_dir / 'shakeout.json').read_text())
    s3 = boto3.client('s3', region_name=frozen['plan']['region'])
    if not frozen.get('lifecycle'):
        acquisition = run_dir / 'campaign.json'
        acquired = json.loads(acquisition.read_text()) if acquisition.exists() else {}
        if (frozen['phase'] != 'waiting' or frozen.get('attempts') or frozen.get('acquiring_subnet')
                or acquired.get('outputs')):
            raise ValueError('Without terminal cleanup only a never-acquired queue can release its claims')
        for entry in frozen.get('evaluation_entries', []):
            bucket, _ = requests.location(entry['request_ref'])
            current, etag = requests.ownership(s3, bucket, entry['request'])
            if not entry.get('claim'):
                # Configuration may have stopped at a conflicting claim, or
                # lost the reply after our conditional write. Release only our
                # exact frozen owner; leave another deployment untouched.
                if not current or current.get('owner') != entry['owner']:
                    continue
                if current.get('checkpoint') != entry['checkpoint_ref']:
                    raise ValueError('Uncertain claim checkpoint changed')
                entry['claim'] = current
            released = {**entry['claim'], 'owner': None}
            if current == released:
                continue
            if current != entry['claim']:
                raise ValueError('Evaluation ownership changed')
            s3.put_object(Bucket=bucket, Key=requests.owner_key(entry['request']), Body=requests.encoded(released), IfMatch=etag)
        frozen.update(phase='failed', last_error='Evaluation queue explicitly released before acquisition')
        (run_dir / 'shakeout.json').write_bytes(requests.encoded(frozen))
        print('Released never-acquired evaluation queue; preserve its records before reconfiguration')
        return
    owner = frozen['lifecycle']
    with s3.get_object(Bucket=owner['bucket'], Key=owner['receipt_key'])['Body'] as body:
        final = json.loads(body.read())
    if (final['lifecycle']['id'] != owner['id'] or final['plan'] != frozen['plan']
            or not final.get('cleanup_verified') or not final.get('controller_stopped')):
        raise ValueError('Evaluation reconciliation requires verified terminal cleanup')
    results = final.get('evaluation_result', {}).get('results', {})
    reconciled = []
    if final.get('finish_mode') == 'deferred':
        request = requests.validate(json.loads(requests.read(s3, final['evaluation_request'])))
        reconciled.append({'campaign': request['campaign'], 'request': final['evaluation_request'],
                           'result': {'status': 'pending'}})
    for entry in final.get('evaluation_entries', []):
        request = requests.validate(entry['request'])
        result = results.get(request['id'])
        if result is None:
            raise ValueError('Missing evaluation queue result')
        ref = result.get('checkpoint') or entry.get('checkpoint_ref')
        if ref:
            checkpoint = json.loads(requests.read(s3, ref))
            if checkpoint['request_id'] != request['id'] or not checkpoint.get('quiesced'):
                raise ValueError('Checkpoint identity/quiescence mismatch')
        origin_bucket, _ = requests.location(entry['request_ref'])
        current, etag = requests.ownership(s3, origin_bucket, request)
        released = dict(owner=None, generation=entry['claim']['generation'], checkpoint=ref,
                        result=result, cleanup=f's3://{owner["bucket"]}/{owner["receipt_key"]}')
        if current != released:
            if current != entry['claim']:
                raise ValueError('Evaluation ownership changed; refusing to overwrite later progress')
            s3.put_object(Bucket=origin_bucket, Key=requests.owner_key(request), Body=requests.encoded(released), IfMatch=etag)
        reconciled.append({'campaign': request['campaign'], 'result': result, 'request': entry['request_ref']})
    path = run_dir / 'evaluation-reconciliation.json'
    path.write_bytes(requests.encoded(reconciled))
    if ledger:
        update_ledger(reconciled)
    print(json.dumps(reconciled, indent=2))


def update_ledger(items):
    """Keep original launch/clocks/cleanup; append evaluation evidence to that row."""
    path = ROOT / 'campaigns.csv'
    with path.open(newline='') as stream:
        reader = csv.DictReader(stream)
        fields, rows = reader.fieldnames, list(reader)
    for item in items:
        found = [r for r in rows if r['Run ID'] == item['campaign']]
        if len(found) != 1:
            raise ValueError('Reconciliation requires one existing original campaign ledger row')
        row, result = found[0], item['result']
        scores = result.get('scores') or {}
        row['Status'] = 'completed' if result['status'] == 'completed' else 'design complete; evaluation pending'
        row['Metric basis / caveats'] = ('Portable final evaluation; ' + result['status'] +
            '. Original design clocks and cleanup retained. Per-unit hardware is in the checkpoint; '
            'mixed GPU results are not claimed numerically equivalent. ' +
            ('Combined score undefined under the frozen DockQ policy.' if scores.get('undefined_dockq') else ''))
        for column in ('Median ipSAE', 'Maximum ipSAE', 'Median DockQ', 'Diversity score', 'Final overall score'):
            row[column] = ''
        if scores.get('predictions_complete'):
            row['Median ipSAE'] = scores.get('report_ipsae_median') if scores.get('report_ipsae_median') is not None else ''
            row['Maximum ipSAE'] = scores.get('report_ipsae_max') if scores.get('report_ipsae_max') is not None else ''
            row['Diversity score'] = scores['diversity_factor']
            dockq = [sum(d['models'][m]['dockq'] for m in ('fast', 'full', 'protenix')) / 3
                     for d in scores['designs'] if d['valid'] and len(d.get('models', {})) == 3
                     and all(d['models'][m].get('dockq') is not None for m in ('fast', 'full', 'protenix'))]
            if dockq and not scores.get('undefined_dockq'):
                row['Median DockQ'] = statistics.median(dockq)
            if scores.get('prompt_score') is not None:
                row['Final overall score'] = scores['prompt_score']
        evidence = result.get('checkpoint') or item['request']
        old = [v.strip() for v in row['Evidence'].split(';') if v.strip()]
        if evidence['artifact'] not in old:
            old.append(evidence['artifact'])
        row['Evidence'] = '; '.join(old)
        if scores:
            valid = sum(bool(d.get('valid')) for d in scores.get('designs', []))
            row['Evaluator coverage'] = f"{valid * 15 - len(scores.get('missing_predictions', []))}/{valid * 15} requested valid-design units"
    temporary = path.with_suffix('.tmp')
    with temporary.open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rows)
    temporary.replace(path)


def import_legacy(spec_path, output):
    """Explicit replacement fields create a new audited request, never alter archives.

    The JSON spec supplies plan, submission, policy, seeds and source_science.
    Overrides are a field->replacement map plus a nonempty reason. Replacements
    never confer ownership of a still-running original evaluation.
    """
    spec = json.loads(spec_path.read_text())
    overrides = spec.get('overrides', {})
    allowed = {'policy', 'seeds', 'source_science', 'submission', 'runtime', 'target_hashes'}
    if set(overrides) - allowed or (overrides and not spec.get('override_reason', '').strip()):
        raise ValueError('Import overrides need named replacement fields and an explicit reason')
    selected = {**spec, **overrides}
    plan = selected['plan']
    if selected['source_science'] != requests.science(ROOT):
        raise ValueError('Use the original scientific checkout, or explicitly override source_science')
    target = ROOT / 'targets' / plan['target']
    target_hashes = {p.relative_to(target).as_posix(): requests.sha(p.read_bytes()) for p in target.rglob('*') if p.is_file()}
    if selected['target_hashes'] != target_hashes:
        raise ValueError('Reviewed target/MSA differs from original inputs; supply an explicit target_hashes override')
    if not selected.get('runtime') and 'runtime' not in overrides:
        raise ValueError('Missing image/weight evidence requires an explicit runtime override')
    from evaluation.grade import validate_seeds
    validate_seeds(selected['seeds'])  # Overrides supply actual seeds; never silently draw them.
    s3 = boto3.client('s3', region_name=plan['region'])
    prior = json.loads(requests.read(s3, spec['evaluation_state'])) if spec.get('evaluation_state') else None
    if prior:
        for field, original in [('policy', prior['policy']), ('seeds', prior.get('seeds')),
                                ('submission', prior['submission_archive'])]:
            if field not in overrides and selected[field] != original:
                raise ValueError('Legacy ' + field + ' differs from saved evidence; name the override explicitly')
    # Original stopped/terminal evidence is mandatory even with scientific overrides.
    receipt = json.loads(requests.read(s3, selected['cleanup_receipt']))
    if (receipt['plan']['thread'] != plan['thread'] or not receipt.get('cleanup_verified')
            or not receipt.get('controller_stopped')):
        raise ValueError('Legacy import requires verified original cleanup')
    request = requests.create(s3, selected['bucket'], plan, selected['submission'], ROOT,
        seeds=selected['seeds'], policy=selected['policy'], runtime=selected.get('runtime'),
        provenance={'legacy_import': spec,
                    'comparability': 'explicitly overridden' if overrides else 'original scientific settings'})
    ref = requests.put(s3, selected['bucket'], 'jobs/evaluation-requests', requests.encoded(request))
    if prior and not overrides:
        checkpoint = import_checkpoint(s3, request, prior)
        checkpoint_ref = requests.put(s3, selected['bucket'], 'jobs/evaluation-checkpoint-records', requests.encoded(checkpoint))
        owner, etag = requests.ownership(s3, selected['bucket'], request)
        value = {'owner': None, 'generation': 0, 'checkpoint': checkpoint_ref}
        if owner is not None and owner != value:
            raise ValueError('Imported evaluation already has newer ownership/progress')
        if owner is None:
            s3.put_object(Bucket=selected['bucket'], Key=requests.owner_key(request), Body=requests.encoded(value), IfNoneMatch='*')
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(requests.encoded(ref))
    print(json.dumps(ref, indent=2))


def import_checkpoint(s3, request, prior):
    """Index verified legacy native bytes; retain original timers and failure evidence."""
    if not prior.get('archive') or prior.get('status') not in ('completed', 'incomplete', 'failed'):
        raise ValueError('Legacy continuation requires an archived terminal evaluation')
    bucket, key = requests.location(prior['archive'])
    files, prepared, seen = {}, None, set()
    with tempfile.TemporaryFile() as stream:
        checksum = hashlib.sha256()
        with s3.get_object(Bucket=bucket, Key=key)['Body'] as body:
            for chunk in iter(lambda: body.read(8 * 1024**2), b''):
                checksum.update(chunk); stream.write(chunk)
        if checksum.hexdigest() != prior['archive']['sha256']:
            raise ValueError('Legacy prediction archive checksum mismatch')
        stream.seek(0)
        with tarfile.open(fileobj=stream, mode='r:gz') as archive:
            for member in archive:
                name = PurePosixPath(member.name)
                if name.is_absolute() or '..' in name.parts:
                    raise ValueError('Unsafe legacy archive path')
                if not name.parts or name.parts[0] != 'evaluation' or member.isdir():
                    continue
                if not member.isfile() or str(name) in seen:
                    raise ValueError('Legacy evaluation contains links or duplicate paths')
                seen.add(str(name))
                if str(name) == 'evaluation/submission.json':
                    if member.size > 8 * 1024**2:
                        raise ValueError('Unexpectedly large legacy submission metadata')
                    prepared = json.load(archive.extractfile(member))
                match = re.fullmatch(r'evaluation/(d\d{3})/(fast|full|protenix)/(\d+)/native/(.+)', str(name))
                if match:
                    design, model, seed, _ = match.groups()
                    unit = f'{design}-{model}-{seed}'
                    if int(seed) not in request['seeds'] or prior.get('jobs', {}).get(unit, {}).get('state') != 'succeeded':
                        continue
                    digest = hashlib.sha256()
                    with archive.extractfile(member) as source:
                        for chunk in iter(lambda: source.read(1024**2), b''):
                            digest.update(chunk)
                    files.setdefault(unit, {})[str(name)] = digest.hexdigest()
    if not prepared or prepared['policy'] != {**request['policy'], 'seeds': request['seeds']}:
        raise ValueError('Legacy archive policy/seeds do not match the saved evaluation')
    for unit, paths in files.items():
        model = unit.split('-')[1]
        if (sum(p.endswith('.cif') for p in paths) != 1 or
                sum(bool(re.search(r'full_data_sample_.*\.json$', p)) if model == 'protenix'
                    else p.endswith('_pae.npz') for p in paths) != 1):
            raise ValueError('Legacy successful-unit receipt lacks a complete native pair')
    finished = prior.get('finished_at') or prior['archive'].get('finalized_at')
    if not finished or not prior.get('started_at') or finished < prior['started_at']:
        raise ValueError('Legacy continuation needs original clock evidence')
    return dict(request_id=request['id'], campaign=request['campaign'], archive=prior['archive'], quiesced=True,
        allocated_seconds=prior['budget_seconds'], spent_seconds=finished - prior['started_at'],
        units={key: {'files': value, 'provenance': {'legacy_archive': prior['archive'], 'hardware': 'see original run evidence'}}
               for key, value in files.items()},
        failure_counts={key: 2 for key, value in prior.get('jobs', {}).items() if value.get('state') == 'failed'},
        legacy_state_status=prior['status'])
