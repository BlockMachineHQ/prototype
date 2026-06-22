#!/usr/bin/env bash
# Analyze per-slot replay time from bm-run.log "slot replayed" lines.
set -u
L="$HOME/bm-run.log"
echo "=== cores ==="; nproc
echo "=== per-slot replay timing ==="
grep -a "slot replayed" "$L" | sed 's/\x1b\[[0-9;]*m//g' | awk '
function tsec(s,  a,b,c){ split(s,a,"T"); split(a[2],b,"Z"); split(b[1],c,":"); return c[1]*3600+c[2]*60+c[3] }
{
  tx=0
  for(i=1;i<=NF;i++){ if($i ~ /^transactions=/){ split($i,d,"="); tx=d[2] } }
  sec=tsec($1)
  if(prev!=""){ dt=sec-prev; if(dt<0) dt+=86400;
    n++; sum+=dt; if(dt>max)max=dt;
    txsum+=tx;
    if(tx<200){ ln++; lsum+=dt }
    else if(tx>1200){ hn++; hsum+=dt; htx+=tx }
  }
  prev=sec
}
END{
  if(n>0){
    printf "slots=%d  span=%.0fs  mean=%.3fs/slot  (%.2f sl/s)  max=%.2fs  mean_tx=%.0f\n", n, sum, sum/n, n/sum, max, txsum/n
    if(ln>0) printf "  empty-ish (tx<200):  n=%d  mean=%.3fs/slot\n", ln, lsum/ln
    if(hn>0) printf "  heavy (tx>1200):     n=%d  mean=%.3fs/slot  mean_tx=%.0f  -> %.2f ms/tx\n", hn, hsum/hn, htx/hn, 1000*hsum/htx
  }
}'
echo "=== disk (1s sample) ==="
iostat -dx 1 2 2>/dev/null | tail -n +$(($(iostat -dx 1 1 2>/dev/null | wc -l)+1)) | grep -vE '^$' | head -12 || echo "iostat unavailable"
echo "=== mem ==="
free -g | head -2
