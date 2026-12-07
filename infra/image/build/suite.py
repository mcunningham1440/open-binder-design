"""Build the report's agent tool environments, record each failure, and fetch pinned assets.

Run on the prepared EC2 host. Installation is not GPU validation; separate status fields
make partial completion visible. Heavy assets stay on the model EBS disk.
"""
from concurrent.futures import ThreadPoolExecutor
import json
import sqlite3
from pathlib import Path
import subprocess
import time
import zipfile
from infra.image.build.protect_build import protected_dockerfile
from infra.inputs.config import load_plan

ROOT=Path('/opt/open-binder-design-models')
PROJECT=Path('/opt/open-binder-design/project')
SPEC=json.loads((PROJECT/'infra/image/build/suite.json').read_text())
LOGS=ROOT/'suite/logs'
LOGS.mkdir(parents=True,exist_ok=True)


def run(args, log, timeout=14400):
    subprocess.run(args,stdout=log,stderr=subprocess.STDOUT,check=True,timeout=timeout)


# The H100-only recipe emits sm_90 wheels. The upstream dual-architecture
# recipe also emits sm_80 cubins, compatible with the L40S's sm_89 device.
# Dependency versions and source pins stay identical.
EF2_STACK='img_ef2inv_a100' if load_plan()['instance_type']=='g6e.2xlarge' else 'img_ef2inv'
DOCKERFILES={}


def prepare(name):
    previous=ROOT/'suite'/(name+'.json')
    if previous.exists():
        saved=json.loads(previous.read_text())
        if saved.get('prepared') and (name!='ef2inv' or saved.get('stack')==EF2_STACK):
            if subprocess.run(['docker','image','inspect',saved['image_id']],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL).returncode==0:
                print(name+': reusing prepared image and weights',flush=True)
                return saved
    result={'model':name,'started_at':time.time(),'build':'pending','weights':'pending','gpu_validation':'not_run'}
    image='open-binder-design-'+name+':pinned'
    result['image']=image
    logpath=LOGS/(name+'-prepare.log')
    with logpath.open('a') as log:
        try:
            context=ROOT/'upstream'
            dockerfile=DOCKERFILES[name]
            if name=='freebindcraft':
                context=ROOT/'freebindcraft'
            build_args=['--build-arg','STACK='+EF2_STACK] if name=='ef2inv' else []
            if name=='ef2inv':result['stack']=EF2_STACK
            run(['docker','build','--progress','plain','--build-arg','BUILD_JOBS=4',*build_args,
                 '--label','open-binder-design.upstream='+SPEC['upstream_commit'],
                 '-f',str(dockerfile),'-t',image,str(context)],log)
            result['build']='passed'
            result['image_id']=subprocess.check_output(['docker','image','inspect','--format','{{.Id}}',image],text=True).strip()
            if name != 'freebindcraft':
                args=['docker','run','--rm','-v',str(ROOT/'weights')+':/weights']
                for key,value in SPEC['models'][name]['env'].items():args += ['-e',key+'='+value]
                args += [image,'sfw','bash','run.sh','install','--weights',SPEC['models'][name]['weights']]
                run(args,log,7200)
            # FreeBindCraft's own Dockerfile installs AF2 parameters into the image.
            result['weights']='passed'
            with (LOGS/(name+'-packages.txt')).open('w') as packages:
                run(['docker','run','--rm',image,'python','-c','import importlib.metadata as m; print(chr(10).join(sorted(str(d.metadata.get("Name"))+"=="+d.version for d in m.distributions())))'],packages,120)
            result['prepared']=True
        except Exception as exc:
            result['prepared']=False;result['error']=str(exc)
        result['finished_at']=time.time()
        (ROOT/'suite'/(name+'.json')).write_text(json.dumps(result,indent=2)+'\n')
        print(json.dumps(result),flush=True)
    return result


if __name__=='__main__':
    import argparse
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('--models',nargs='*');p.add_argument('--workers',type=int,default=2);p.add_argument('--ef2-stack',choices=['img_ef2inv','img_ef2inv_a100'],default=EF2_STACK);a=p.parse_args()
    EF2_STACK=a.ef2_stack
    db=ROOT/'campaigns/state.sqlite'
    if db.exists():
        with sqlite3.connect(db) as conn:
            active=conn.execute('SELECT thread FROM campaigns WHERE deadline>? AND thread NOT IN (SELECT thread FROM finals)',(time.time(),)).fetchall()
        if active:raise ValueError('Finish/finalize active campaigns before preparing model images')
    models=a.models or list(SPEC['models'])
    assert set(models)<=set(SPEC['models'])
    subprocess.run(['git','-C',str(ROOT/'upstream'),'sparse-checkout','add',*list(SPEC['models'])],check=True)
    assert subprocess.check_output(['git','-C',str(ROOT/'upstream'),'rev-parse','HEAD'],text=True).strip()==SPEC['upstream_commit']
    for name in models:
        if name=='freebindcraft':
            if not (ROOT/'freebindcraft/.git').exists():
                subprocess.run(['git','clone','https://github.com/cytokineking/FreeBindCraft.git',str(ROOT/'freebindcraft')],check=True)
            subprocess.run(['git','-C',str(ROOT/'freebindcraft'),'checkout','--detach',SPEC['freebindcraft_commit']],check=True)
        else:
            archive=ROOT/'upstream/_jitcache'/(name+'-empty-jit.tar')
            subprocess.run(['tar','-cf',str(archive),'--files-from','/dev/null'],check=True)
    for name in models:
        context=ROOT/'freebindcraft' if name=='freebindcraft' else ROOT/'upstream'
        dockerfile=context/'Dockerfile' if name=='freebindcraft' else context/name/'environment/Dockerfile'
        DOCKERFILES[name]=protected_dockerfile(context,dockerfile)
    with ThreadPoolExecutor(max_workers=a.workers) as pool:
        results=list(pool.map(prepare,models))
    # ColabFold's example installs only its selected model family. FreeBindCraft's
    # pinned image includes all AF2 families; expose those offline to both tools.
    fbc=ROOT/'suite/freebindcraft.json'
    if set(models)&{'freebindcraft','colabfold'} and fbc.exists():
        state=json.loads(fbc.read_text())
        if state.get('prepared'):
            destination=ROOT/'weights/af2_params/params';destination.mkdir(parents=True,exist_ok=True)
            container=subprocess.check_output(['docker','create',state['image_id']],text=True).strip()
            try:subprocess.run(['docker','cp',container+':/app/params/.',str(destination)],check=True)
            finally:subprocess.run(['docker','rm',container],check=True,stdout=subprocess.DEVNULL)
            for index in range(1,6):
                for suffix in ('','_ptm'):
                    with zipfile.ZipFile(destination/f'params_model_{index}{suffix}.npz') as archive:
                        assert archive.namelist() and archive.testzip() is None,'Invalid AF2 parameter archive'
            (destination/'download_finished.txt').touch()
    (ROOT/'suite/preparation.json').write_text(json.dumps(results,indent=2)+'\n')
    raise SystemExit(0 if all(r['prepared'] for r in results) else 1)
