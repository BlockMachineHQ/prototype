import datetime,json,pathlib,re,sys
P=pathlib.Path(__file__).parent
def metrics(label,host):
 return {k:float(v) for k,v in (line.rsplit(' ',1) for line in (P/f'{label}-{host}.prom').read_text().splitlines())}
def identity(label,host): return json.loads((P/f'{label}-{host}.json').read_text())
def window(host,start,end):
 a,b=metrics(start,host),metrics(end,host)
 ia,ib=identity(start,host),identity(end,host)
 dt=(datetime.datetime.fromisoformat(ib['utc'])-datetime.datetime.fromisoformat(ia['utc'])).total_seconds()
 result={'seconds':dt,'identity_stable':all(ia[k]==ib[k] for k in ('pid','exe_stat','revision')),'gauges':{},'deltas':{},'exclusive':{}}
 names=['bm_bank_slot','bm_tip_slot','bm_ingest_live_tip_slot','bm_replay_shadow_processed_slot','bm_replay_executed_frontier','bm_replay_lag_slots','bm_replay_cluster_confirmed_tip','bm_replay_cluster_finalized_tip','bm_replay_applied_root_lead_slots','bm_replay_oracle_reconciled_frontier','bm_replay_frozen_bank_count','bm_replay_frontier_stall_seconds','bm_replay_gossip_retained_entries','bm_replay_retained_bytes','bm_bankhash_computed_pending','bm_bankhash_oldest_unreconciled_slot','bm_bankhash_oracle_floor_slot','bm_overlay_flush_error']
 for n in names:
  if n in a and n in b: result['gauges'][n]=[a[n],b[n]]
 for n in sorted(a.keys()&b.keys()):
  if n.startswith(('bm_bankhash_','bm_votelistener_','bm_replay_commitment_','bm_replay_vote_candidates_','bm_replay_retained_bytes_owner','bm_replay_gossip_capacity','bm_replay_wall_attempts','bm_replay_cost_admission','bm_replay_slots_total')):
   result['deltas'][n]={'start':a[n],'end':b[n],'delta':b[n]-a[n]}
 for scope in ('feed','candidate','parent','slot','root','root_write','verify'):
  stages={}
  for n in a.keys()&b.keys():
   if n.startswith('bm_replay_wall_stage_ns_total{') and f'scope="{scope}"' in n:
    stages[re.search('stage="([^"]+)"',n)[1]]=(b[n]-a[n])/1e9
  total=sum(stages.values())
  result['exclusive'][scope]={'seconds':total,'stages':{k:{'seconds':v,'percent':100*v/total if total else None} for k,v in sorted(stages.items(),key=lambda kv:-kv[1])}}
 processed='bm_replay_shadow_processed_slot'; tip='bm_tip_slot'
 result['processed_per_sec']=(b[processed]-a[processed])/dt
 result['tip_per_sec']=(b[tip]-a[tip])/dt
 result['processed_gap']=[a[tip]-a[processed],b[tip]-b[processed]]
 result['shred_processed_gap']=[a['bm_ingest_live_tip_slot']-a[processed],b['bm_ingest_live_tip_slot']-b[processed]]
 return result
end=sys.argv[1]
out={host:window(host,'t0',end) for host in ('p1','a1')}
if end=='t10':
 out['second_half']={host:window(host,'t5','t10') for host in ('p1','a1')}
(P/f'{end}-analysis.json').write_text(json.dumps(out,indent=2)+'\n')
for h in ('p1','a1'):
 x=out[h]
 print(h,'seconds',round(x['seconds'],3),'processed/s',round(x['processed_per_sec'],3),'tip/s',round(x['tip_per_sec'],3),'gap',x['processed_gap'])
 print('feed',x['exclusive']['feed'])
 print('correctness',{k:v for k,v in x['deltas'].items() if k.startswith('bm_bankhash_') and 'intake' not in k})
 if end=='t10':
  print('SECOND HALF',out['second_half'][h]['processed_per_sec'],out['second_half'][h]['tip_per_sec'])
  print('GAUGES',x['gauges'])
  print('INTAKE',{k:v for k,v in x['deltas'].items() if 'votelistener' in k or 'intake_total' in k or 'commitment' in k or 'owner="gossip"' in k or 'cost_admission' in k})
  print('SLOT',x['exclusive']['slot'])
  ident=identity(end,h)
  print('SAFETY',ident['status'],ident.get('meminfo'),ident.get('memory_events'),ident.get('fatal_series'),ident.get('log_alerts'))
