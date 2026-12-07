"""Audit an unattended thread: timing on every model turn and traced recovery outcomes."""
import argparse
import asyncio
from datetime import datetime,timedelta,timezone
import json
import os
from pathlib import Path
import re
from dotenv import load_dotenv
from langsmith import Client

async def audit(thread):
 if not re.fullmatch(r'[A-Za-z0-9_-]{1,64}',thread):raise ValueError('Invalid thread')
 load_dotenv(Path(__file__).resolve().parents[2]/'.env');client=Client()
 project=client.read_project(project_name=os.environ.get('LANGSMITH_PROJECT','open-binder-design'))
 runs=[]
 async for run in client.runs.query(project_ids=[str(project.id)],page_size=100,min_start_time=datetime.now(timezone.utc)-timedelta(days=2),filter=f'and(eq(metadata_key,"thread_id"),eq(metadata_value,"{thread}"))',selects=['id','name','run_type','start_time','end_time','error','inputs','outputs','metadata','trace_id','is_root','app_path']):runs.append(run)
 models=sorted([r for r in runs if r.run_type.lower()=='llm'],key=lambda r:r.start_time)
 assert models,'No model traces'
 timers=[];starts=set()
 for r in models:
  text=json.dumps(r.inputs);assert text.count('</run_timer>')+text.count('</thread_timer>')==1,str(r.id)
  elapsed=float(re.search(r'Time elapsed: ([0-9.]+)',text)[1]);remaining=float(re.search(r'Time remaining: ([0-9.]+)',text)[1])
  old_budget=re.search(r'Time budget: ([0-9.]+)',text)
  budget=float(old_budget[1] if old_budget else r.metadata['time_budget_seconds'])
  # Rounded seconds can differ by one; historical timers used milliseconds.
  assert abs(elapsed+remaining-budget)<=(1 if '</run_timer>' in text else .003)
  timers.append(dict(run_id=str(r.id),elapsed=elapsed,remaining=remaining,budget=budget,ended=bool(r.end_time),error=bool(r.error)))
  if r.metadata and 'timer_started_at' in r.metadata:starts.add(r.metadata['timer_started_at'])
 assert len(starts)==1 and len({t['budget'] for t in timers})==1
 assert [t['elapsed'] for t in timers]==sorted(t['elapsed'] for t in timers)
 roots=[r for r in runs if r.is_root and r.name=='open-binder-design']
 evidence=dict(thread=thread,runs=len(runs),model_calls=len(models),timer_started_at=next(iter(starts)),timers=timers,tool_names=sorted({r.name for r in runs if r.run_type.lower()=='tool'}),roots=[dict(id=str(r.id),ended=bool(r.end_time),error=r.error,url=('https://smith.langchain.com'+r.app_path if r.app_path and not r.app_path.startswith('https://') else r.app_path)) for r in roots])
 model_traces={str(r.trace_id) for r in models}
 evidence['gpu_runs']=[]
 for r in runs:
  if r.name!='gpu.execute':continue
  detail=client.read_run(r.id)
  evidence['gpu_runs'].append(dict(id=str(r.id),trace_id=str(r.trace_id),parent_run_id=str(detail.parent_run_id),ended=bool(r.end_time),error=r.error,linked_to_agent=bool(detail.parent_run_id) and str(r.trace_id) in model_traces))
 p=Path('.open-binder-design')/(thread+'-traces.json');p.write_text(json.dumps(evidence,indent=2,default=str)+'\n')
 print(json.dumps({k:v for k,v in evidence.items() if k not in ('timers','roots')},indent=2));print('First/last timer:',timers[0],timers[-1]);print('Root completion/errors:',[(r['ended'],bool(r['error'])) for r in evidence['roots']]);print('Evidence:',p)

if __name__=='__main__':
 p=argparse.ArgumentParser(description=__doc__);p.add_argument('thread');a=p.parse_args();asyncio.run(audit(a.thread))
