"""Explicit protein-complex inputs and token-based PAE normalization for ESMFold2/Protenix.

One chain entry per physical copy, explicit binder/target roles, no inferred atom
counts or arbitrary chain sorting. Non-protein constructs are rejected until their
predictor-specific tokenization is supported. Native tools remain available.
"""
import argparse
import hashlib
import json
from pathlib import Path
import re
import shutil

import numpy as np
from evaluation.ipsae import calculate_ipsae

AA=set('ACDEFGHIKLMNPQRSTVWY')


def read_manifest(path):
    path=Path(path);m=json.loads(path.read_text())
    if not re.fullmatch(r'[A-Za-z0-9_-]{1,100}',m['name']):raise ValueError('Invalid complex name')
    chains=m['chains'];ids=[c['id'] for c in chains]
    if not chains or len(ids)!=len(set(ids)):raise ValueError('Each physical chain needs a unique ID')
    for c in chains:
        if not re.fullmatch(r'[A-Za-z][A-Za-z0-9_]*',c['id']):raise ValueError('Invalid chain ID')
        if c.get('type','protein')!='protein':raise ValueError('This adapter supports protein chains only; do not omit required cofactors')
        if not c['sequence'] or set(c['sequence'])-AA:raise ValueError('Use canonical protein sequences without gaps')
        if c['role'] not in ('binder','target'):raise ValueError('Specify binder or target for every chain')
        if c.get('msa'):
            p=Path(c['msa']);p=p if p.is_absolute() else path.parent/p
            c['msa']=str(p.resolve());validate_msa(p,c['sequence'])
    if {c['role'] for c in chains}!={'binder','target'}:raise ValueError('Both binder and target chains are required')
    seeds=m.get('seeds',[0])
    if not seeds or any(type(s)!=int or s<0 for s in seeds) or len(seeds)!=len(set(seeds)):raise ValueError('Seeds must be unique nonnegative integers')
    m['seeds']=seeds
    return m


def validate_msa(path,sequence):
    rows=[];current=''
    for line in Path(path).read_text().splitlines():
        if line.startswith('#') or not line.strip():continue
        if line.startswith('>'):
            if current:rows.append(current);current=''
        else:current+=line.strip()
    if current:rows.append(current)
    aligned=[''.join(x for x in row if not x.islower() and x!='.') for row in rows]
    if not aligned or aligned[0].replace('-','')!=sequence:raise ValueError(f'MSA query does not match sequence: {path}')
    if any(len(row)!=len(sequence) for row in aligned):raise ValueError(f'MSA has invalid aligned length: {path}')


def prepare(manifest,output,query_only=False):
    m=read_manifest(manifest)
    if not query_only and any(c['role']=='target' and not c.get('msa') for c in m['chains']):
        raise ValueError('Target MSA required; --query-only explicitly labels a limited smoke run')
    out=Path(output).resolve();out.mkdir(parents=True,exist_ok=False)
    for c in m['chains']:
        d=out/'msa'/c['id'];d.mkdir(parents=True)
        msa=d/'non_pairing.a3m'
        if c.get('msa'):shutil.copyfile(c['msa'],msa)
        elif c['role']=='target' and not query_only:
            raise ValueError('Target MSA required; --query-only explicitly labels a limited smoke run')
        else:msa.write_text('>'+c['id']+'\n'+c['sequence']+'\n')
        c['msa']=str(msa)
        c['msa_sha256']=hashlib.sha256(msa.read_bytes()).hexdigest()
    m['query_only_requested']=query_only
    (out/'complex.json').write_text(json.dumps(m,indent=2)+'\n')
    for variant in ('fast','full_msa'):
        sequences=[{'type':'protein','id':c['id'],'sequence':c['sequence'],
                    'msa':None if variant=='fast' else c['msa']} for c in m['chains']]
        (out/(variant+'.json')).write_text(json.dumps([{'id':m['name'],'sequences':sequences,
            'seeds':m['seeds'],'num_diffusion_samples':1}],indent=2)+'\n')
    # One entity entry per chain keeps physical-copy identity explicit in inputs.
    protenix=[{'proteinChain':{'sequence':c['sequence'],'count':1,'msa':{
        'precomputed_msa_dir':str(Path(c['msa']).parent),'pairing_db':'uniref100'}}} for c in m['chains']]
    (out/'protenix.json').write_text(json.dumps([{'name':m['name'],'sequences':protenix}],indent=2)+'\n')
    print(out/'complex.json')


def structure_chains(path):
    from Bio.PDB.MMCIF2Dict import MMCIF2Dict
    from Bio.SeqUtils import seq1
    data=MMCIF2Dict(str(path))
    required=['_atom_site.label_asym_id','_atom_site.label_seq_id','_atom_site.label_comp_id']
    if any(k not in data for k in required):raise ValueError('mmCIF must carry label_asym_id, label_seq_id and residue names')
    model=data.get('_atom_site.pdbx_PDB_model_num',['1']*len(data[required[0]]))
    residues={}
    for chain,index,name,mod in zip(*(data[k] for k in required),model):
        if mod!='1' or index in ('.','?'):continue
        residues.setdefault(chain,{})
        n=int(index);one=seq1(name,undef_code='X')
        if n in residues[chain] and residues[chain][n]!=one:raise ValueError('Conflicting residue identity')
        residues[chain][n]=one
    return {chain:''.join(v[i] for i in sorted(v)) for chain,v in residues.items()}


def normalize(manifest,kind,pae_file,structure,chain_map,output):
    m=read_manifest(manifest);mapping=json.loads(Path(chain_map).read_text());by_id={c['id']:c for c in m['chains']}
    # Mapping is explicit provenance: predictor asymmetry ID -> input chain AND
    # output mmCIF label chain. Never guess it from chain ordering or PDB atom counts.
    if set(x['input_chain'] for x in mapping.values())!=set(by_id):raise ValueError('Mapping must cover every input chain')
    if len(mapping)!=len(by_id):raise ValueError('Mapping must be one-to-one for physical chains')
    coordinates=structure_chains(structure)
    for item in mapping.values():
        if coordinates.get(item['structure_chain'])!=by_id[item['input_chain']]['sequence']:
            raise ValueError('Output structure sequence/chain does not match the declared construct')
    if set(coordinates)!=set(x['structure_chain'] for x in mapping.values()):
        raise ValueError('Unexpected or missing protein chains in output structure')
    if kind=='esmfold2':
        with np.load(pae_file,allow_pickle=False) as r:
            pae=r['pae'];asym=r['asym_id'];types=r['mol_type']
        if types.shape!=asym.shape or np.any(types!=0):raise ValueError('Non-protein tokens require a supported explicit adapter')
    else:
        r=json.loads(Path(pae_file).read_text());pae=np.asarray(r['token_pair_pae']);asym=np.asarray(r['token_asym_id'])
        # Protenix full_data includes atom->token indices; validate basic consistency,
        # while token_asym_id, not atoms, supplies PAE row labels.
        atom_idx=np.asarray(r['atom_to_token_idx'])
        if atom_idx.size==0 or atom_idx.min()<0 or atom_idx.max()>=len(asym):raise ValueError('Invalid atom-to-token metadata')
    if asym.ndim!=1 or pae.shape!=(len(asym),len(asym)) or not np.isfinite(pae).all() or np.any(pae<0):
        raise ValueError('Invalid PAE matrix or token metadata')
    if set(map(str,asym.tolist()))!=set(mapping):raise ValueError('Every predictor token chain needs an explicit mapping')
    labels=[mapping[str(i)]['input_chain'] for i in asym.tolist()]
    for chain,c in by_id.items():
        if labels.count(chain)!=len(c['sequence']):raise ValueError('Token count differs from declared protein sequence')
    targets=[c['id'] for c in m['chains'] if c['role']=='target']
    scores={c['id']:calculate_ipsae(pae,labels,c['id'],targets) for c in m['chains'] if c['role']=='binder'}
    # Multiple copies: each binder is scored against the union of target chains;
    # the worst copy is the conservative primary value, retaining all directions.
    summary={'name':m['name'],'kind':kind,'pae_shape':list(pae.shape),'finite':True,
        'mapping':mapping,'binder_scores':scores,'ipsae_min':min(s['ipsae_min'] for s in scores.values()),
        'aggregation':'minimum across binder copies; each copy uses minimum direction against target union',
        'source_sha256':{str(p):hashlib.sha256(Path(p).read_bytes()).hexdigest() for p in (manifest,pae_file,structure,chain_map)}}
    out=Path(output);out.mkdir(parents=True,exist_ok=False)
    shutil.copyfile(structure,out/'structure.cif')
    # Portable PDB export uses label chain IDs. Longer IDs remain in mmCIF.
    if all(len(c)==1 for c in coordinates):
        from Bio.PDB import MMCIFParser,PDBIO
        from Bio.PDB.PDBExceptions import PDBIOException
        parsed=MMCIFParser(QUIET=True,auth_chains=False,auth_residues=False).get_structure(m['name'],str(structure))
        writer=PDBIO();writer.set_structure(parsed)
        try:
            writer.save(str(out/'structure.pdb'))
            p=out/'structure.pdb';p.write_text('HEADER    VALIDATED PREDICTION\n'+p.read_text())
            summary['pdb_export']='structure.pdb; label_asym_id chain IDs preserved'
        except PDBIOException as exc:
            (out/'structure.pdb').unlink(missing_ok=True)
            summary['pdb_export']='unavailable: '+str(exc)+'; use structure.cif'
    else:summary['pdb_export']='unavailable: multi-character chain IDs; use structure.cif'
    np.save(out/'pae.npy',pae);(out/'chains.json').write_text(json.dumps(labels)+'\n')
    (out/'validation.json').write_text(json.dumps(summary,indent=2)+'\n');print(json.dumps(summary,indent=2))


def main():
    p=argparse.ArgumentParser(description=__doc__);s=p.add_subparsers(dest='operation',required=True)
    a=s.add_parser('prepare');a.add_argument('manifest');a.add_argument('output');a.add_argument('--query-only',action='store_true')
    a=s.add_parser('normalize');a.add_argument('manifest');a.add_argument('kind',choices=['esmfold2','protenix']);a.add_argument('pae');a.add_argument('structure');a.add_argument('chain_map');a.add_argument('output')
    a=p.parse_args()
    if a.operation=='prepare':prepare(a.manifest,a.output,a.query_only)
    else:normalize(a.manifest,a.kind,a.pae,a.structure,a.chain_map,a.output)


if __name__=='__main__':main()
