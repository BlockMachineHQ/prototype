import pathlib
import subprocess
OUT=pathlib.Path(__file__).parent
REPO=OUT.parents[2]
ranges={
 'lib/replay/src/commitment.rs':[(391,410),(590,610),(650,690)],
 'lib/replay/src/feed.rs':[(1370,1390),(1585,1605),(2600,2640)],
 'lib/replay/src/observer_root.rs':[(437,476)],
 'bin/bm/src/vote_listener.rs':[(284,318)],
 'lib/replay/src/oracle.rs':[(466,525),(566,585)],
}
parts=[]
for rev in ['7e0679d','a5769c']:
 for path,spans in ranges.items():
  text=subprocess.check_output(['git','-C',str(REPO),'show',f'{rev}:{path}'],text=True).splitlines()
  parts.append(f'\n## {rev}:{path}\n')
  for lo,hi in spans:
   parts.extend(f'{i+1}: {text[i]}' for i in range(lo-1,hi))
parts.append('\n## Exact revision diff (commitment fix)\n')
parts.append(subprocess.check_output(['git','-C',str(REPO),'diff','7e0679d','a5769c','--','lib/replay/src/commitment.rs'],text=True))
(OUT/'source-evidence.txt').write_text('\n'.join(parts)+'\n')
print('Saved pinned source excerpts and commitment diff')
