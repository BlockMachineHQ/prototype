#!/usr/bin/env python3
import collections
import importlib.util
import json
from pathlib import Path
import re
import sys

sys.dont_write_bytecode = True

P = Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location('analyze', '/home/bm/prototype/ops/profile-replay-analyze.py')
a = importlib.util.module_from_spec(spec)
spec.loader.exec_module(a)
cpu, cw = a.perf_script(P/'cpu.data', cpu=True)
a.demangle(cpu)
switch, sw = a.perf_script(P/'switch.data', cpu=False)
a.demangle(switch)
meta = json.loads((P/'cpu.json').read_text())
names = {int(t): s.split('(',1)[1].rsplit(')',1)[0] for t,s in meta['start']['threads'].items()}
cpu = [e for e in cpu if e['pid'] == 1767955]
total = sum(e['period'] for e in cpu)
patterns = {
 'vote_listener': r'vote_listener',
 'vote_evidence_all': r'vote_listener|CommitmentTracker|::commitment::|::vote_tally::|::oracle::|::bankhash::|BankVoteLockouts|::shadow::|admit_gossip|add_gossip_votes|UnfrozenGossip|unfrozen_gossip',
 'vote_tally_oracle': r'::vote_tally::|::oracle::|::bankhash::',
 'shadow_vote_fork_choice': r'BankVoteLockouts|::shadow::',
 'gossip_parking': r'admit_gossip|add_gossip_votes|UnfrozenGossip|unfrozen_gossip',
 'commitment': r'CommitmentTracker|commitment::',
 'pressure_reservation': r'RetainedBudget|RetainedCharge|reserve_below_as|reserve_retained|retained::',
 'retained_release': r'RetainedReservation.*drop|drop.*RetainedReservation',
 'prune': r'::prune|::set_root|apply_root',
 'sort': r'::sort|sort_unstable|driftsort|quicksort|ipnsort',
 'locks': r'futex|Mutex|RwLock|lock_contended|parking_lot|lock_slow',
 'native_cache': r'ProgramCache|loaded_programs::|program_loader|program_cache_entry',
 'jit': r'JitCompiler|jit_compile',
 'svm_execution': r'load_and_execute_sanitized|execute_and_commit_entry|execute_entry_timeline|InvokeContext|process_instruction|solana_svm::',
 'native_scheduler': r'solana_unified_scheduler|SchedulingStateMachine|SchedulingLogic|unified_scheduler_logic',
}
weights = collections.Counter()
inclusive = collections.Counter()
leaves = collections.Counter()
roles = collections.Counter()
for e in cpu:
    weight=e['period']; frames=e['stack']; joined='\n'.join(frames)
    for name,pattern in patterns.items():
        if re.search(pattern,joined): weights[name]+=weight
    for f in set(frames): inclusive[f]+=weight
    leaf=frames[0] if frames else '[missing]'
    leaves[leaf]+=weight
    if '[unknown]' in leaf or leaf=='[missing]': weights['unresolved_leaf']+=weight
    roles[names.get(e['tid'],e['comm'])]+=weight

sm = json.loads((P/'switch.json').read_text())
targets={int(t) for section in ['start','end'] for t in sm[section]['threads']}
initial_targets=set(targets)
targets.update(e['tid'] for e in switch if e['pid']==1767955)
rx=re.compile(r'prev_comm=(.*?) prev_pid=(\d+) prev_prio=\d+ prev_state=(\S+) ==> next_comm=(.*?) next_pid=(\d+)')
off={}; running={}; offstacks=collections.Counter(); states=collections.Counter(); runtime=collections.Counter()
matched=collections.Counter(); count=0
for e in switch:
    m=rx.search(e['trace'])
    if not m: continue
    prev,nxt=int(m[2]),int(m[5]); t=e['t']
    if prev in targets:
        if prev in running:
            begin,name=running.pop(prev); runtime[name]+=t-begin
        off[prev]=(t,m[3],tuple(e['stack']),m[1])
        count+=1
    if nxt in targets:
        running[nxt]=(t,m[4])
        if nxt in off:
            begin,state,frames,name=off.pop(nxt); duration=t-begin
            states[state]+=duration
            offstacks[(name,state,*frames)]+=duration
            joined='\n'.join(frames)
            for category,pattern in patterns.items():
                if re.search(pattern,joined): matched[category]+=duration
            if 'futex' in joined: matched['futex_any']+=duration
            if not frames: matched['missing_stack']+=duration

def ranked(counter):
    return [[k,v,100*v/total] for k,v in counter.most_common()]
result=dict(cpu=dict(samples=len(cpu), period_ns=total, first_ns=cpu[0]['t'],last_ns=cpu[-1]['t'],
    inclusive_categories=ranked(weights),roles=ranked(roles),inclusive_symbols=ranked(inclusive),leaves=ranked(leaves), warnings=cw),
    switch=dict(events=len(switch),target_switchouts=count, first_ns=switch[0]['t'],last_ns=switch[-1]['t'],
    target_threads=len(targets), trace_identified_additional_threads=len(targets-initial_targets),
    completed_running_ns=dict(runtime),completed_offcpu_ns_by_switchout_state=dict(states),
    inclusive_offcpu_stack_ns=dict(matched),
    offcpu_stacks=[[list(k),v] for k,v in offstacks.most_common()],
    censored_off_intervals=len(off),censored_running_intervals=len(running),warnings=sw,
    limits='Completed switch-out to switch-in intervals only. Without wakeups, S/D intervals include runnable delay. Overlapping thread time is not process wall.'))
(P/'stack-analysis.json').write_text(json.dumps(result,indent=2))
print(json.dumps(dict(cpu_samples=len(cpu),cpu_weight_ns=total,cpu_categories=ranked(weights), cpu_roles=ranked(roles),
                     switch_events=len(switch),switch_states_ns=dict(states),offcpu_stack_ns=dict(matched)),indent=2))
