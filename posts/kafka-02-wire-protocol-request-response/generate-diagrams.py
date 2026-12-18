#!/usr/bin/env python3
"""Generate dependency-free SVGs; labels are protocol explanations, not captures."""
from pathlib import Path
from html import escape
import textwrap

OUT = Path(__file__).parent / 'diagrams'
OUT.mkdir(exist_ok=True)
STYLE = '''<style>
:root { color-scheme: light dark; --bg:#fbf9f4; --ink:#1f1d1a; --muted:#69635a; --line:#a3401a; --box:#f3efe6; }
@media (prefers-color-scheme:dark) { :root { --bg:#191918; --ink:#eee9df; --muted:#c0b9ad; --line:#eea27c; --box:#282724; } }
.bg { fill:var(--bg) } .box { fill:var(--box);stroke:var(--muted) }
text { fill:var(--ink);font:21px system-ui,sans-serif } .small { font-size:20px;fill:var(--muted) }
.line { stroke:var(--line);stroke-width:2;fill:none } .life { stroke:var(--muted);stroke-dasharray:4 4;fill:none }
</style>'''

def save(name,title,desc,height,body):
    svg=f'''<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 420 {height}" role="img" aria-labelledby="title desc">
<title id="title">{escape(title)}</title><desc id="desc">{escape(desc)}</desc>{STYLE}
<defs><marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0 0L10 5L0 10Z" style="fill:var(--line)"/></marker></defs>
<rect class="bg" width="420" height="{height}"/>{body}</svg>'''
    (OUT/f'{name}.svg').write_text(svg+'\n')

def lines(text,x,y,width=32,cls=''):
    out=[]
    for i,line in enumerate(textwrap.wrap(text,width=width,break_long_words=False)):
        out.append(f'<text x="{x}" y="{y+i*26}" text-anchor="middle" class="{cls}">{escape(line)}</text>')
    return ''.join(out)

def flow(name,title,rows):
    y=18; body=''
    for i,(heading,detail) in enumerate(rows):
        n=max(1,len(textwrap.wrap(detail,34,break_long_words=False)))
        heading_lines=max(1,len(textwrap.wrap(heading,32,break_long_words=False)))
        h=24+26*heading_lines+26*n
        body+=f'<rect class="box" x="12" y="{y}" width="396" height="{h}" rx="4"/>'
        body+=lines(heading,210,y+25)+lines(detail,210,y+27+26*heading_lines,34,'small')
        y+=h
        if i<len(rows)-1:
            body+=f'<path class="line" d="M210 {y}v30" marker-end="url(#arrow)"/>';y+=34
    save(name,title,'; '.join(h+': '+d for h,d in rows),y+18,body)

def sequence(name,title,left,right,events):
    height=90+len(events)*100
    body=lines(left,85,30,18)+lines(right,335,30,18)
    body+=f'<path class="life" d="M45 65v{height-80}M375 65v{height-80}"/>'
    for i,(direction,label) in enumerate(events):
        y=105+i*100
        body+=lines(label,210,y-15,32)
        a,b=(45,375) if direction=='>' else (375,45)
        body+=f'<path class="line" d="M{a} {y+30}H{b}" marker-end="url(#arrow)"/>'
    save(name,title,'; '.join(('Client sends ' if d=='>' else 'Broker returns ')+s for d,s in events),height,body)

# Direct branches avoid suggesting that bootstrap forwards through the brokers.
body = '<path class="line" d="M210 130v18H18V620"/>'
body += '<rect class="box" x="12" y="18" width="396" height="112" rx="4"/>'
body += lines('Producer and analytics-group',210,48)
body += lines('Direct connections to brokers',210,83,32,'small')
for y, heading, detail in [
 (175,'Broker 1 — bootstrap','orders-1 leader; orders-0,2 follower'),
 (347,'Broker 2 — coordinator example','orders-2 leader; orders-0,1 follower'),
 (519,'Broker 3','orders-0 leader; orders-1,2 follower')]:
    body += f'<path class="line" d="M18 {y+65}H40" marker-end="url(#arrow)"/>'
    body += f'<rect class="box" x="40" y="{y}" width="368" height="138" rx="4"/>'
    heading_count = len(textwrap.wrap(heading,29,break_long_words=False))
    detail_y = y + 44 + 26 * heading_count
    body += lines(heading,224,y+30,29)+lines(detail,224,detail_y,29,'small')
body += '<rect class="box" x="12" y="705" width="396" height="170" rx="4"/>'
body += lines('KRaft control plane',210,738)
body += lines('Three voters; one active controller. Roles can share the broker machines.',210,778,33,'small')
save('topology','One topic, three partition leaders','Clients connect directly to each broker. Each broker leads one orders partition and follows the other two. The KRaft control plane is a separate logical role.',895,body)
flow('request-frame','Kafka request framing',[
 ('INT32 length prefix','Bytes after this field; excludes its own four bytes'),
 ('INT16 API key + INT16 version','Select operation and body schema'),
 ('INT32 correlation ID','Identify request on this connection'),
 ('NULLABLE_STRING client ID','INT16 byte length, even in header v2'),
 ('Header tags — header v2 only','Unsigned-varint count, then tag ID, size and bytes'),
 ('Request body','Schema selected by API key and API version')])
flow('response-frame','Kafka response framing',[
 ('INT32 length prefix','Bytes after this field'),
 ('INT32 correlation ID','Look up outstanding request state'),
 ('Header tags — header v1 only','Header v0 has no tags; ApiVersions responses use v0'),
 ('Response body','Decode using stored API key and version')])
flow('hex-request','ApiVersions v0: sixteen bytes',[
 ('00–03   00 00 00 0C','INT32 length = 12'),('04–05   00 12','INT16 API key = 18'),
 ('06–07   00 00','INT16 API version = 0'),('08–11   00 00 00 2A','INT32 correlation ID = 42'),
 ('12–15   00 02 63 31','STRING length = 2, client ID = c1; body is empty')])
sequence('bootstrap','Bootstrap and metadata discovery','Client','Broker 1',[
 ('>','Open TCP connection'),('>','ApiVersions v0, correlation 42'),('<','API version ranges'),
 ('>','Metadata v7: orders'),('<','Broker endpoints + partition leaders')])
flow('producer','Producer routes one batch',[
 ('Producer → bootstrap broker','ApiVersions, then Metadata for orders'),
 ('Producer selects orders-0','Explicit partition, key hash or partitioner'),
 ('Routing lookup → Broker 3','orders-0 leader is broker ID 3'),
 ('Producer → Broker 3','Open TCP, negotiate APIs, Produce v8'),
 ('Broker 3 → Producer','Partition error and base offset, unless acks=0')])
flow('classic-consumer','Classic consumer request destinations',[
 ('Consumer → any broker','Metadata; FindCoordinator for analytics-group'),
 ('Consumer → Broker 2 coordinator','JoinGroup; consumer leader computes assignment; SyncGroup distributes it'),
 ('Consumer → Broker 2 coordinator','OffsetFetch: committed orders-0 position'),
 ('Consumer → Broker 3 data leader','ListOffsets if reset needed; Fetch from chosen offset'),
 ('Consumer → Broker 2 coordinator','Heartbeat and OffsetCommit; LeaveGroup on departure')])
sequence('modern-consumer','Modern group coordination','Consumer','Coordinator',[
 ('>','ConsumerGroupHeartbeat v1: epoch 0 + subscription'),
 ('<','Member epoch + assignment + heartbeat interval'),
 ('>','Revoke or acquire partitions; report owned set'),
 ('<','Reconciled assignment / next member epoch'),
 ('>','Periodic heartbeats; epoch -1 to leave')])
flow('coordinator','Resolve analytics-group coordinator',[
 ('analytics-group','Java String.hashCode() = -609982088'),
 ('Utils.abs(hash) % 3','Internal offsets partition count is 3 in this lab; result = 2'),
 ('__consumer_offsets-2','Find its current partition leader'),
 ('Example: Broker 2','FindCoordinator returns coordinator endpoint; actual leader can differ')])
sequence('fetch-ready','Fetch returns when enough data arrives','Consumer','Data broker',[
 ('>','t=0: Fetch; min 1024 B, wait 500 ms'),
 ('<','t=200 ms: eligible data reaches 1500 B; respond'),
 ('>','Next Fetch advances the offset')])
sequence('fetch-timeout','Fetch returns when its wait expires','Consumer','Data broker',[
 ('>','t=0: Fetch; min 1024 B, wait 500 ms'),
 ('<','t≈500 ms: only 200 B eligible; return available data'),
 ('>','Next Fetch; broker may wait again')])
flow('failure','Reroute after partition leadership changes',[
 ('orders-0 → Broker 3, epoch 8','Producer / consumer caches this route'),
 ('Broker 3 fails','Socket failure or request timeout'),
 ('KRaft elects Broker 1 as leader','Assume broker 1 is an eligible in-sync replica'),
 ('Client → surviving broker','Metadata refresh: orders-0 → Broker 1, epoch 9'),
 ('Client → Broker 1','Connect if needed; retry subject to deadline and retry safety')])

# Catch wrapped labels colliding in a text column before publishing generated SVGs.
import xml.etree.ElementTree as ET
for file in OUT.glob('*.svg'):
    root = ET.parse(file).getroot()
    columns = {}
    for node in root.findall('{http://www.w3.org/2000/svg}text'):
        columns.setdefault(node.attrib['x'], []).append(float(node.attrib['y']))
    for positions in columns.values():
        positions.sort()
        assert all(b-a >= 26 for a,b in zip(positions,positions[1:])), file
