"""Expose prepared, GPU-validated environments and authored campaign guides."""
import json
from pathlib import Path
import subprocess
from infra.inputs.literature import stage
from infra.inputs.campaign import stage as stage_campaign

root=Path('/opt/open-binder-design-models');project=Path('/opt/open-binder-design/project')
(root/'suite').mkdir(parents=True,exist_ok=True)
spec=json.loads((project/'infra/image/build/suite.json').read_text());registry={'models':{}}
for name,item in spec['models'].items():
 file=root/'suite'/(name+'.json');state=json.loads(file.read_text()) if file.exists() else {}
 passed=state.get('gpu_validation')=='passed'
 if state.get('prepared') and passed:
  registry['models'][name]={'image_id':state['image_id'],'env':item['env'],'gpu_validated':passed}
try:
 registry['cpu_image']=subprocess.check_output(['docker','image','inspect','--format','{{.Id}}','open-binder-design-analysis:pinned'],text=True,stderr=subprocess.DEVNULL).strip()
except subprocess.CalledProcessError:
 # Exports saved by immutable ID may restore without a human-readable tag.
 identity=root/'images/suite-analysis.image-id'
 if identity.exists():
  image=identity.read_text().strip()
  registry['cpu_image']=subprocess.check_output(['docker','image','inspect','--format','{{.Id}}',image],text=True).strip()
  subprocess.run(['docker','tag',image,'open-binder-design-analysis:pinned'],check=True)
(root/'suite/registry.json').write_text(json.dumps(registry,indent=2)+'\n')
stage(project/'campaign-literature', root/'literature')
stage_campaign(project, Path('/opt/open-binder-design/data'))
print('Exposed:',','.join(registry['models']));print('CPU image:',registry.get('cpu_image','baseline'))
