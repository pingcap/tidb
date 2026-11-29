#!/usr/bin/env python3
"""Go ownership audit: every Mutex / RwLock / RefCell field of a Rust struct
on the statement path, against the Go field of the same struct.

Go hands a pointer to one goroutine at a time where Rust's ownership rules
push a port toward `Arc<Mutex<_>>`; a lock Go does not take is a structural
mismatch (register rows T26-T33). Classes:
  GO_LOCKED            Go guards the field (sync.Mutex/RWMutex/atomic, or a
                       `mu struct{...}` block): a lock is Go's shape.
  GO_PLAIN             Go holds the field unlocked: a candidate. Check the
                       Go struct's lock discipline (a struct-level mutex or a
                       sync.Map is still Go's lock).
  GO_STRUCT_NO_FIELD*  the Go struct exists without the field.
  NO_GO_STRUCT         a Rust-only struct: read both sides.

Usage: go-lock-audit.py [--check] [GO_PKG_DIR] [CRATE ...]   (run from rust/crates)

--check is the gate's ratchet: every GO_PLAIN `Struct.field` must be listed
in go-lock-audit.allow (one per line, `Struct.field  why`), and every listed
one must still exist. A new lock Go does not take fails the gate; so does a
fixed one left in the list.
"""
import collections, json, os, re, sys

ARGS = [a for a in sys.argv[1:] if a != '--check']
CHECK = '--check' in sys.argv[1:]
GO = ARGS[0] if ARGS else os.path.expanduser('~/projects/tidb-wt/gomaster/pkg')
CRATES = ARGS[1:] or sorted(d for d in os.listdir('.') if d.startswith(('tidb-executor', 'tidb-chunk', 'tidb-memory', 'tidb-expr', 'tidb-table', 'tidb-store-driver-txn', 'tidb-kv', 'tidb-txnkv', 'tidb-sessionctx', 'tidb-variable', 'tidb-distsql', 'tidb-copr', 'tidb-unistore', 'tidb-cteutil', 'tidb-sqlkiller', 'tidb-execdetails', 'tidb-tblctx', 'tidb-session')))
rows=[]
rows=[]
for c in CRATES:
    for d,_,fs in os.walk(c+'/src'):
        for f in fs:
            if not f.endswith('.rs') or f.startswith('tests_') or f.endswith('_test.rs') or f=='tests.rs': continue
            p=os.path.join(d,f); s=open(p).read()
            cut=re.search(r'\n#\[cfg\(test\)\]\s*\n(pub(\(crate\))? )?mod tests', s)
            if cut: s=s[:cut.start()]
            for m in re.finditer(r'\n(?:pub(?:\([^)]*\))? )?struct (\w+)(?:<[^>{]*>)?\s*\{(.*?)\n\}', s, re.S):
                name=m.group(1); body=m.group(2)
                for fm in re.finditer(r'\n\s*(?:pub(?:\([^)]*\))? )?(\w+):\s*([^\n]*(?:Mutex|RwLock|RefCell)<[^\n]*),', body):
                    line=s[:m.start()].count('\n')+2+body[:fm.start()].count('\n')+1
                    rows.append((c,name,fm.group(1),fm.group(2).strip(),f'{p}:{line}'))
gostructs=collections.defaultdict(list)
for d,_,fs in os.walk(GO):
    for f in fs:
        if not f.endswith('.go') or f.endswith('_test.go'): continue
        p=os.path.join(d,f)
        try: s=open(p).read()
        except: continue
        for m in re.finditer(r'\ntype (\w+) struct \{', s):
            # brace match
            i=m.end(); depth=1
            while i<len(s) and depth:
                if s[i]=='{': depth+=1
                elif s[i]=='}': depth-=1
                i+=1
            gostructs[m.group(1).lower()].append((p,s[m.end():i-1]))
def norm(x): return x.replace('_','').lower()
def go_field(body, field):
    # returns (found, locked, context)
    lines=body.split('\n')
    stack=[]  # track nested struct blocks with mutex
    blocks=[]
    # find field line
    fn=norm(field)
    for idx,l in enumerate(lines):
        t=l.strip()
        m=re.match(r'(\w+)\s+(.*)',t)
        if not m: continue
        if norm(m.group(1))==fn or (fn.endswith('s') and norm(m.group(1))==fn[:-1]):
            typ=m.group(2)
            locked=bool(re.search(r'sync\.(RW)?Mutex|atomic\.|atomicutil|syncutil',typ))
            # inside a nested block having a Mutex?
            depth=0; j=idx
            while j>=0:
                tj=lines[j]
                depth+=tj.count('}')-tj.count('{')
                if depth<0:
                    # block opener at j; check the block for sync.Mutex
                    k=j; d2=0; blk=[]
                    while k<len(lines):
                        blk.append(lines[k]); d2+=lines[k].count('{')-lines[k].count('}')
                        if d2<=0 and k>j: break
                        k+=1
                    if re.search(r'sync\.(RW)?Mutex',''.join(blk)): locked=True
                    break
                j-=1
            return True,locked,typ[:60]
    return False,False,''
out=collections.defaultdict(list)
for c,struct,field,typ,loc in rows:
    cands=gostructs.get(struct.lower(),[])
    if not cands:
        out['NO_GO_STRUCT'].append((loc,struct,field,typ,'')); continue
    res=None
    for p,b in cands:
        f,l,t=go_field(b,field)
        if f: res=(l,t,p,b); break
    if not res:
        anymu=any(re.search(r'sync\.(RW)?Mutex',b) for p,b in cands)
        out['GO_STRUCT_NO_FIELD'+('_STRUCT_HAS_MUTEX' if anymu else '')].append((loc,struct,field,typ,'')); continue
    l,t,p,b=res
    out['GO_LOCKED' if l else 'GO_PLAIN'].append((loc,struct,field,typ,t))
if CHECK:
    allow_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'go-lock-audit.allow')
    allowed = {}
    for line in open(allow_path):
        line = line.strip()
        if line and not line.startswith('#'):
            allowed[line.split()[0]] = line
    found = {}
    for loc, st, f, typ, gt in out['GO_PLAIN']:
        found.setdefault(f'{st}.{f}', (loc, typ, gt))
    new = sorted(k for k in found if k not in allowed)
    stale = sorted(k for k in allowed if k not in found)
    for k in new:
        loc, typ, gt = found[k]
        print(f'NEW lock Go does not take: {loc}  {k}: {typ[:70]}   || Go: {gt}')
    for k in stale:
        print(f'STALE allow entry (no longer found): {k}')
    if new or stale:
        print(f'go-lock-audit: {len(new)} new, {len(stale)} stale; see scripts/go-lock-audit.allow')
        sys.exit(1)
    print(f'go-lock-audit: {len(found)} GO_PLAIN fields, all allowed')
    sys.exit(0)
for k,v in out.items(): print(k,len(v))
print('\n=== GO_PLAIN ===')
for loc, st, f, typ, gt in out['GO_PLAIN']:
    print(f'{loc}  {st}.{f}: {typ[:70]}   || Go: {gt}')
print('\n=== NO_GO_STRUCT / GO_STRUCT_NO_FIELD ===')
for k in ('NO_GO_STRUCT', 'GO_STRUCT_NO_FIELD', 'GO_STRUCT_NO_FIELD_STRUCT_HAS_MUTEX'):
    for loc, st, f, typ, _ in out[k]:
        print(f'{k[:14]:14} {loc}  {st}.{f}: {typ[:80]}')
