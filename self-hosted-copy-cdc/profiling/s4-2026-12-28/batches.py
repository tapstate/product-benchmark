# usage: python3 -I batches.py RUN_DIR WINDOWS (server-relative 5 s window starts, comma separated)
# SRS append batches (srs_events inserts) and events in given server-relative 5 s windows
import gzip,json,sys,os,datetime
R=sys.argv[1].rstrip('/'); L=os.path.basename(R).split('---')[1]; W={int(w) for w in sys.argv[2].split(',')}
T0=json.load(open(f"{R}/{L}/summary.json"))['startEpochMs']
n=e=0
for l in gzip.open(f"{R}/nodes/store/probe/{L}/profile.jsonl.gz",'rt'):
    if 'srs_events' not in l or '"insert"' not in l: continue
    x=json.loads(l)
    if not (x.get('ns','').endswith('.srs_events') and x.get('op')=='insert'): continue
    t=datetime.datetime.fromisoformat(x['ts']['$date'].replace('Z','+00:00')).timestamp()*1000-T0
    if int(t//5000)*5 in W: n+=1;e+=x.get('ninserted',0)
s=5*len(W);print(L,'windows',sorted(W),'batches',n,'events',e,'events/batch %.0f'%(e/n),'ms/batch %.1f'%(s*1000/n),'events/s %.0f'%(e/s))
