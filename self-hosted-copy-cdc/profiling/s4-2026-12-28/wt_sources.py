# usage: python3 -I wt_sources.py RUN_DIR
# per 5 s from server start: WT block bytes written, checkpoint bytes, log bytes, cache bytes written, dirty, eviction by server/workers, vs disk MB/s
import json,sys,os
R=sys.argv[1].rstrip('/'); L=os.path.basename(R).split('---')[1]
s=json.load(open(f"{R}/{L}/summary.json")); T0=s['startEpochMs']; M=s['matchEpochMs']
X=[json.loads(l) for l in open(f"{R}/nodes/store/probe/{L}/ss.jsonl") if l.startswith('{')]
def at(t): return [x for x in X if x['t']<=t][-1]
g=lambda x,a,k:x.get(a,{}).get(k,0)
print('win | blockMB ckptBlockMB logMB cacheWrittenMB | dirtyMB(end) | evictSrv evictWrk appEvict_us | reconciledMB')
for w in range(0,int((M-T0)/1000)+1,5):
    a=at(T0+w*1000);b=at(T0+(w+5)*1000)
    d=lambda A,k:(g(b,A,k)-g(a,A,k))
    print('+%2d | %6.1f %6.1f %6.1f %6.1f | %6.0f | %6d %6d %8d | %6.1f'%(w,d('wtBlock','bytes written')/1e6,d('wtBlock','bytes written for checkpoint')/1e6,d('wtLog','log bytes written')/1e6,d('wtCache','bytes written from cache')/1e6,g(b,'wtCache','tracked dirty bytes in the cache')/1e6,d('wtCache','evict page attempts by eviction server'),d('wtCache','evict page attempts by eviction worker threads'),d('wtCache','application thread time evicting (usecs)'),d('wtCheckpoint','number of bytes reconciled')/1e6))
