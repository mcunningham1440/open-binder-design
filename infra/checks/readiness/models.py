"""Run real small GPU workloads; installation/import checks never count as validation."""
import argparse
import fcntl
import hashlib
import json
from pathlib import Path
import subprocess
import time

ROOT=Path('/opt/open-binder-design-models');PROJECT=Path('/opt/open-binder-design/project')
# Stock routes avoid silently claiming the optimized H100 kernels work on another GPU.
COMMANDS={
'proteinmpnn': '''cd /kit/proteinmpnn
bash run.sh design --config h100 --mode off --variant soluble --input "$MPNN_DIR/inputs/PDB_monomers/pdbs" --out /workspace/soluble --seed 37 --num_seq_per_target 1 --batch_size 1
bash run.sh design --config h100 --mode off --variant vanilla --input "$MPNN_DIR/inputs/PDB_monomers/pdbs" --out /workspace/vanilla --seed 37 --num_seq_per_target 1 --batch_size 1''',
'colabfold': '''cd /kit/colabfold
bash run.sh pred --config h100 --mode off tests/inputs/1BRS_AD.a3m /workspace/af2 --num-recycle 1 --num-models 1 --num-seeds 1
python - <<'MONOMER'
from pathlib import Path
seq=next(line for line in Path('tests/inputs/1BRS_AD.a3m').read_text().splitlines() if line and not line.startswith(('#','>')))[:110]
Path('/workspace/monomer.a3m').write_text('>query\\n'+seq+'\\n')
MONOMER
bash run.sh pred --config h100 --mode off /workspace/monomer.a3m /workspace/af2-monomer --model-type alphafold2_ptm --num-recycle 1 --num-models 1 --num-seeds 1''',
'boltz2': '''cd /kit/boltz2
bash run.sh pred --config h100 --mode off --input inputs/1BRS_barnase_barstar.yaml --out_dir /workspace/boltz --recycling_steps 1 --sampling_steps 20 --diffusion_samples 1 --write_full_pae --no_kernels''',
'chai1': '''cd /kit/chai1
bash run.sh pred --config h100 --mode off --seed 42 --input opt/forward/fast_inference/tests/public_inputs/1BRS_1to1.fasta --out_dir /workspace/chai --num-diffn-samples 1 --num-trunk-recycles 1 --num-diffn-timesteps 20''',
'protenix_v1': '''cd /kit/protenix_v1
python - <<'INPUT'
import json,pathlib
m=json.load(open('/checks/fixtures/protenix.json'))
for i,entity in enumerate(m[0]['sequences']):
 c=entity['proteinChain'];c['count']=1
 d=pathlib.Path('/workspace/msa')/str(i);d.mkdir(parents=True)
 (d/'non_pairing.a3m').write_text('>query\\n'+c['sequence']+'\\n')
 c['msa']={'precomputed_msa_dir':str(d),'pairing_db':'uniref100'}
json.dump(m,open('/workspace/input.json','w'))
INPUT
bash run.sh pred --config h100 --mode off --input /workspace/input.json --out_dir /workspace/protenix --seeds 0 --cycle 1 --step 20 --sample 1 --use_msa true --use_template false --need_atom_confidence true''',
'ef2inv': '''cd /kit/ef2inv
bash run.sh design --config h100 --mode off --target-name pd-l1 --binder-len 40 --seed 0 --out /workspace/design''',
'complexa': '''cd /kit/complexa
python - <<'INPUT'
import json,os
json.dump({'02_PDL1':{'source':'bindcraft_targets','target_filename':'PD-L1','target_path':os.environ['LOCAL_CODE_PATH']+'/assets/target_data/bindcraft_targets/PD-L1.pdb','target_input':'A1-115','hotspot_residues':['A37','A39','A49','A98'],'binder_length':[40,40],'pdb_id':None}},open('/workspace/input.json','w'))
INPUT
bash run.sh design --config h100 --mode off --input /workspace/input.json --out /workspace/design -- ++generation.search.algorithm=single-pass ++generation.reward_model=null ++generation.dataloader.dataset.nres.nsamples=1 ++seed=5''',
'pxdesign': '''cd /kit/pxdesign
python - <<'INPUT'
import json,pathlib
m=json.load(open('opt/forward/hoist/inputs/tasks_3targets.json'))[:1]
m[0]['condition']['structure_file']=str(pathlib.Path(m[0]['condition']['structure_file']).resolve())
json.dump(m,open('/workspace/input.json','w'))
INPUT
bash run.sh design --config h100 --mode off -i /workspace/input.json -o /workspace/design --seeds 101 --N_sample 1 --N_step 20 --use_fast_ln false''',
'rfdiffusion3': '''cd /kit/rfdiffusion3
mkdir -p /workspace/docs
 tar -xzf stock/foundry-4010e3e.tar.gz -C /workspace/docs foundry-4010e3e2/models/rfd3/docs
python - <<'INPUT'
import json,pathlib
p=pathlib.Path('/workspace/docs/foundry-4010e3e2/models/rfd3/docs/examples/protein_binder_design.json')
m=json.load(p.open())['pdl1'];m['input']=str((p.parent/m['input']).resolve());m['contig']='40-40,/0,A17-131'
json.dump({'pdl1':m},open('/workspace/input.json','w'))
INPUT
bash run.sh design --config h100 --mode off inputs=/workspace/input.json out_dir=/workspace/design n_batches=1 diffusion_batch_size=1 seed=101 inference_sampler.num_timesteps=20''',
'freebindcraft': '''cd /app
python - <<'INPUT'
import json
m=json.load(open('settings_target/PDL1.json'));m.update(design_path='/workspace/design',starting_pdb='/app/example/PDL1.pdb',lengths=[40,40],number_of_final_designs=1)
json.dump(m,open('/workspace/target.json','w'))
a=json.load(open('settings_advanced/default_4stage_multimer.json'))
a.update(soft_iterations=3,temporary_iterations=2,hard_iterations=1,greedy_iterations=1,max_trajectories=1,enable_mpnn=False,enable_rejection_check=False,remove_unrelaxed_trajectory=False,remove_unrelaxed_complex=False,save_design_animations=False,save_design_trajectory_plots=False,optimise_beta=False)
json.dump(a,open('/workspace/advanced.json','w'))
INPUT
python -u /checks/freebindcraft.py --settings /workspace/target.json --advanced /workspace/advanced.json --filters /app/settings_filters/default_filters.json --no-pyrosetta --no-plots --no-animations''',

}


def validate(name):
 from infra.runtime import readiness as ready
 inputs=ready.tool_inputs(name)
 previous=ready.cached_tool(name, inputs)
 if previous:
  print(name+': reusing verified acquisition receipt',flush=True)
  return previous
 spec=json.loads((PROJECT/'infra/image/build/suite.json').read_text())
 status=ROOT/'suite'/(name+'.json');state=json.loads(status.read_text())
 if not state.get('prepared'):raise ValueError('Not prepared: '+name)
 command=COMMANDS[name];stamp=str(time.time_ns());out=ROOT/'suite/validation'/name/stamp;out.mkdir(parents=True)
 log=out/'run.log';container='obd-validate-'+name
 host_gib=int(next(line.split()[1] for line in Path('/proc/meminfo').read_text().splitlines() if line.startswith('MemTotal:')))/1024**2
 memory_gib=max(4,int(host_gib*.8))
 args=['docker','run','--name',container,'--gpus','all','--network','none','--cap-drop','ALL','--security-opt','no-new-privileges','--pids-limit','1024','--memory',str(memory_gib)+'g','--shm-size','2g','-v','/opt/open-binder-design/data:/data:ro','--mount','type=bind,src=/opt/open-binder-design/checks,dst=/checks,readonly','-v',str(ROOT/'weights')+':/weights:ro','-v',str(out)+':/workspace','-e','HF_HUB_OFFLINE=1','-e','TRANSFORMERS_OFFLINE=1','-e','MAX_JOBS=4']
 for key,value in spec['models'][name]['env'].items():args+=['-e',key+'='+value]
 args += [state['image_id'],'bash','-e','-c',command]
 result={'inputs':inputs,'started_at':time.time(),'command':command,'image_id':state['image_id'],'host_memory_limit_gib':memory_gib,
  'gpu':subprocess.check_output(['nvidia-smi','--query-gpu=name,memory.total,driver_version','--format=csv,noheader'],text=True).strip()}
 try:
  with log.open('w') as stream:r=subprocess.run(args,stdout=stream,stderr=subprocess.STDOUT,timeout=600 if name=='freebindcraft' else 3600)
  result['exit_code']=r.returncode
 except subprocess.TimeoutExpired:result['exit_code']=124
 finally:subprocess.run(['docker','rm','-f',container],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL)
 files=[p for p in out.rglob('*') if p.is_file() and (p.suffix in ('.cif','.pdb','.fa','.fasta') or p.name.endswith('.cif.gz')) and 'docs' not in p.parts and p.stat().st_size>100]
 # Actual nonempty generated structures/sequences are required, not just process exit.
 result['artifacts']=[{'path':str(p.relative_to(out)),'bytes':p.stat().st_size,'sha256':hashlib.sha256(p.read_bytes()).hexdigest()} for p in files]
 result['passed']=result['exit_code']==0 and bool(files);result['finished_at']=time.time()
 (out/'validation.json').write_text(json.dumps(result,indent=2)+'\n')
 state['gpu_validation']='passed' if result['passed'] else 'failed';state['validation_evidence']=str(out/'validation.json')
 status.write_text(json.dumps(state,indent=2)+'\n');print(name+': '+state['gpu_validation'],flush=True)
 return result

if __name__=='__main__':
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('models',nargs='+');a=p.parse_args()
 with (ROOT/'suite/gpu-validation.lock').open('a') as lock:
  fcntl.flock(lock,fcntl.LOCK_EX)
  active=subprocess.check_output(['docker','ps','--filter','label=open-binder-design.campaign','--format','{{.Names}}'],text=True)
  if any(name.startswith('obd-job-') for name in active.splitlines()):raise ValueError('Campaign GPU job is active; validate outside campaigns')
  results=[validate(name) for name in a.models]
 raise SystemExit(0 if all(r['passed'] for r in results) else 1)
