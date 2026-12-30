"""Buzzer Quiz Live - single-process FastAPI service."""
import asyncio
import csv
import hmac
import io
import json
import logging
import os
import re
import secrets
import time
import unicodedata
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlsplit

from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, Response

BASE = Path(__file__).resolve().parent
DATA = Path(os.getenv("BUZZER_DATA", str(BASE / "buzzer_data.json")))
PIN = os.getenv("QUIZ_PIN", "1234")
MAX_PLAYERS = 80
log = logging.getLogger("buzzer")
players = {}
question = 1
attempt = 0
phase = "idle"
duration = 10
start = deadline = 0.0
entries = []
excluded = set()
history = []
event = {"seq": 0, "kind": "idle", "text": "In attesa del conduttore"}
events = []
session = secrets.token_hex(8)
clients = {}
dirty = asyncio.Event()
lock = asyncio.Lock()
login_limits = {}

def normalize(name):
    s = unicodedata.normalize("NFKD", name).casefold()
    return " ".join("".join(c for c in s if not unicodedata.combining(c)).split())

def load():
    global players, question, attempt, history, session
    try:
        d = json.loads(DATA.read_text(encoding="utf-8"))
        players = d["players"]
        question = int(d.get("question", 0)) + 1
        attempt = int(d.get("attempt", 0))
        history = d.get("history", [])
        if d.get("entries"):
            history.append({"question":d.get("question",1),"attempt":d.get("attempt",0),"entries":d["entries"]})
        session = d.get("session", session)
    except FileNotFoundError:
        pass
    except Exception:
        log.exception("Impossibile caricare il salvataggio")

def save():
    try:
        DATA.parent.mkdir(parents=True, exist_ok=True)
        tmp = DATA.with_suffix(".tmp")
        tmp.write_text(json.dumps({"players":players,"question":question,"attempt":attempt,"history":history,"entries":entries,"session":session},ensure_ascii=False),encoding="utf-8")
        tmp.replace(DATA)
    except OSError:
        log.exception("Salvataggio non riuscito; esportare il CSV dalla regia")

def announce(kind, text):
    event.update(seq=event["seq"]+1, kind=kind, text=text)
    events.append(dict(event))
    del events[:-20]
    dirty.set()

def active():
    return next((r for r in entries if r["status"]=="waiting"),None) if phase!="solved" else None

def archive():
    if entries:
        history.append({"question":question,"attempt":attempt,"entries":[dict(r) for r in entries]})
        if len(history)>300:
            del history[:-300]

def close_if_expired(now):
    global phase
    if phase=="open" and now>=deadline:
        phase="closed"
        announce("timeout","Tempo scaduto")
        save()
        return True
    return False

def snapshot():
    now=time.monotonic()
    close_if_expired(now)
    online={c["pid"] for c in clients.values() if c["pid"]}
    rankings=[]
    pos=0
    for i,r in enumerate(entries):
        if r["status"]!="wrong": pos+=1
        rankings.append({**r,"position":i+1,"queue":pos if r["status"]!="wrong" else None})
    scores=sorted([{"id":pid,"name":p["name"],"score":p["score"],"online":pid in online} for pid,p in players.items()],key=lambda p:(-p["score"],normalize(p["name"])))
    return {"type":"state","session":session,"question":question,"attempt":attempt,"phase":phase,"remaining":max(0,deadline-now) if phase=="open" else 0,"duration":duration,"entries":rankings,"excluded":list(excluded),"current":active()["id"] if active() else None,"event":dict(event),"events":list(events),"count":len(players),"online":len(online),"scores":scores}

def push(c, data):
    if c["queue"].full():
        # A non-reading peer must not block the rest of the room.
        c["stalled"]=True
        return
    c["queue"].put_nowait(data)

async def sender(ws,c):
    try:
        while True:
            data=await c["queue"].get()
            await asyncio.wait_for(ws.send_json(data),timeout=4)
    except (Exception, asyncio.CancelledError):
        try: await ws.close()
        except Exception: pass

async def publish_loop():
    while True:
        try:
            await asyncio.wait_for(dirty.wait(), timeout=0.25)
        except asyncio.TimeoutError:
            pass
        await asyncio.sleep(.025)
        dirty.clear()
        if not clients:
            close_if_expired(time.monotonic())
            continue
        s=snapshot()
        for ws,c in list(clients.items()):
            if c["stalled"]:
                asyncio.create_task(ws.close())
                continue
            if c["role"]=="player":
                own=next((x for x in s["entries"] if x["id"]==c["pid"]),None)
                push(c,{k:v for k,v in s.items() if k not in ("scores","entries","excluded","current")} | {"own":own,"excluded":c["pid"] in excluded,"current":s["current"]==c["pid"],"score":players.get(c["pid"],{}).get("score",0)})
            elif c["role"] in ("host","screen"):
                push(c,s)
            # Unidentified sockets get only their connection greeting.

@asynccontextmanager
async def lifespan(app):
    load()
    task=asyncio.create_task(publish_loop())
    yield
    task.cancel()
    save()

app=FastAPI(lifespan=lifespan)

@app.get("/")
@app.get("/screen")
@app.get("/host")
async def home():
    return FileResponse(BASE/"index.html",headers={"Cache-Control":"no-store"})

@app.get("/health")
async def health():
    return {"ok":True,"version":"2.0"}

@app.get("/qr.png")
async def qr(request:Request):
    # Prefer the exact website seen by the browser, including HTTPS behind Render.
    origin=request.query_params.get("origin","")
    u=urlsplit(origin)
    if u.scheme not in ("http","https") or u.netloc.lower()!=request.url.netloc.lower() or u.path not in ("","/") or u.query or u.fragment:
        origin=os.getenv("RENDER_EXTERNAL_URL",str(request.base_url)).rstrip("/")
    url=origin.rstrip("/")+"/"
    out=io.BytesIO()
    try:
        import qrcode
        img=qrcode.make(url)
    except ImportError:
        # Alternative encoder for local environments where ReportLab is installed.
        from reportlab.graphics.barcode.qrencoder import QRCode,QRErrorCorrectLevel
        from PIL import Image,ImageDraw
        q=QRCode(None,QRErrorCorrectLevel.M)
        q.addData(url);q.make()
        grid=q.modules;n=len(grid);scale=10
        img=Image.new("RGB",((n+8)*scale,(n+8)*scale),"white")
        draw=ImageDraw.Draw(img)
        for y,row in enumerate(grid):
            for x,black in enumerate(row):
                if black:draw.rectangle(((x+4)*scale,(y+4)*scale,(x+5)*scale-1,(y+5)*scale-1),fill="black")
    img.save(out,format="PNG")
    return Response(out.getvalue(),media_type="image/png",headers={"Cache-Control":"no-store"})

def csv_cell(v):
    s=str(v)
    return "'"+s if s.startswith(("=","+","-","@","\t","\r")) else s

def export_csv():
    b=io.StringIO()
    w=csv.writer(b,delimiter=";")
    w.writerow(["Nome","Punti"])
    for p in sorted(players.values(),key=lambda x:(-x["score"],normalize(x["name"]))):
        w.writerow([csv_cell(p["name"]),p["score"]])
    w.writerow([])
    w.writerow(["Domanda","Tentativo","Nome","Tempo (ms)","Esito"])
    for a in history+[{"question":question,"attempt":attempt,"entries":entries}]:
        for r in a["entries"]:
            w.writerow([a["question"],a["attempt"],csv_cell(r["name"]),r["ms"],r["status"]])
    return "\ufeff"+b.getvalue()

def handle_host(m,c):
    global phase,question,attempt,duration,start,deadline,entries,excluded,session,history
    action=m.get("type")
    # Stale clicks/requests can never affect another attempt or candidate.
    if action not in ("export","new_session","remove") and m.get("attempt")!=attempt:
        return "Comando superato: riprova."
    close_if_expired(time.monotonic())
    if action in ("open","reopen"):
        if (action=="open" and phase!="idle") or (action=="reopen" and phase not in ("closed","idle")):
            return "Chiudi prima il buzzer o avvia una nuova domanda."
        if action=="reopen" and phase=="idle":
            return "Apri prima il buzzer."
        try: sec=int(m.get("seconds",10))
        except (ValueError,TypeError): return "Durata non valida."
        archive()
        entries=[]
        attempt+=1
        duration=max(5,min(60,sec))
        start=time.monotonic()
        deadline=start+duration
        phase="open"
        announce("open","BUZZER APERTO!" if action=="open" else "NUOVO TENTATIVO!")
        save()
    elif action=="close":
        if phase!="open": return "Buzzer già chiuso."
        phase="closed"
        announce("close","Buzzer chiuso");save()
    elif action in ("wrong","correct"):
        r=active()
        if phase not in ("open","closed") or not r or m.get("id")!=r["id"]:
            return "Non è il concorrente in turno."
        phase="closed"
        if action=="wrong":
            r["status"]="wrong"; excluded.add(r["id"])
            announce("wrong",r["name"]+" · risposta errata")
        else:
            r["status"]="correct"
            players[r["id"]]["score"]+=1
            phase="solved"
            announce("correct",r["name"]+" · risposta esatta!")
        save()
    elif action=="new":
        archive()
        phase="idle"; question+=1; attempt+=1; entries=[]; excluded=set()
        announce("new","Nuova domanda")
        save()
    elif action=="reset":
        if phase=="solved": return "Passa alla nuova domanda: il punto è già assegnato."
        archive()
        phase="idle"; attempt+=1; entries=[]; excluded=set()
        announce("new","Domanda azzerata")
        save()
    elif action=="remove":
        pid=m.get("id")
        if phase=="open": return "Chiudi prima il buzzer."
        if not isinstance(pid,str) or pid not in players: return "Concorrente non trovato."
        if any(r["id"]==pid for r in entries): return "Passa alla nuova domanda prima di rimuoverlo."
        players.pop(pid); excluded.discard(pid)
        for cc in clients.values():
            if cc["pid"]==pid:
                cc["pid"]=None;cc["role"]="unknown";push(cc,{"type":"invalid","message":"Registrazione rimossa dalla regia."})
        save();dirty.set()
    elif action=="new_session":
        players.clear(); question=1; attempt+=1; phase="idle"; entries=[]; excluded=set(); history=[]
        session=secrets.token_hex(8)
        for cc in clients.values():
            if cc["role"]=="player":
                cc["role"]="unknown";cc["pid"]=None;push(cc,{"type":"invalid","message":"Nuova serata: registrati di nuovo."})
        announce("new","Nuova serata");save()
    elif action=="export": push(c,{"type":"export","csv":export_csv()})
    else: return "Comando sconosciuto."
    return None

@app.websocket("/ws")
async def socket(ws:WebSocket):
    # Same-origin WebSockets only, when the browser supplies an Origin.
    origin=ws.headers.get("origin")
    if origin and urlsplit(origin).netloc.lower()!=ws.headers.get("host","").lower():
        await ws.close(code=1008);return
    if len(clients)>=180:
        await ws.close(code=1013);return
    await ws.accept()
    c={"role":"unknown","pid":None,"queue":asyncio.Queue(maxsize=32),"stalled":False}
    clients[ws]=c
    task=asyncio.create_task(sender(ws,c))
    push(c,{"type":"hello","version":"2.0"})
    try:
        while True:
            raw=await ws.receive_text()
            arrival=time.monotonic()
            if len(raw)>4096:
                await ws.close(code=1009);break
            try: m=json.loads(raw)
            except ValueError: continue
            if not isinstance(m,dict):continue
            typ=m.get("type")
            async with lock:
                if typ=="screen":
                    c.update(role="screen",pid=None);dirty.set()
                elif typ=="host":
                    ip=ws.client.host if ws.client else "unknown"
                    now=time.monotonic()
                    tries=[t for t in login_limits.get(ip,[]) if now-t<60]
                    login_limits[ip]=tries
                    if len(tries)>=10:
                        push(c,{"type":"error","message":"Troppi tentativi. Attendi un minuto."});continue
                    if not hmac.compare_digest(str(m.get("pin","")).encode(),PIN.encode()):
                        tries.append(now)
                        push(c,{"type":"error","message":"PIN errato."});continue
                    c.update(role="host",pid=None);push(c,{"type":"host_ok"});dirty.set()
                elif typ=="join":
                    token=m.get("token")
                    pid=next((pid for pid,p in players.items() if isinstance(token,str) and hmac.compare_digest(p["token"].encode(),token.encode())),None)
                    if not pid:
                        if token:
                            push(c,{"type":"invalid","message":"Registrazione non trovata. Inserisci il nome."});continue
                        name=" ".join(str(m.get("name","")).split())[:36]
                        if len(normalize(name))<2 or any(unicodedata.category(x).startswith("C") for x in name):
                            push(c,{"type":"error","message":"Inserisci un nome valido (minimo 2 caratteri)."});continue
                        if any(normalize(p["name"])==normalize(name) for p in players.values()):
                            push(c,{"type":"error","message":"Nome già utilizzato. Scegline uno diverso."});continue
                        if len(players)>=MAX_PLAYERS:
                            push(c,{"type":"error","message":"La sala è piena (80 partecipanti)."});continue
                        if phase=="open":
                            push(c,{"type":"error","message":"Attendi la fine del countdown per registrarti."});continue
                        pid=secrets.token_hex(12)
                        players[pid]={"name":name,"token":secrets.token_hex(24),"score":0}
                        save()
                    c.update(role="player",pid=pid)
                    p=players[pid]
                    push(c,{"type":"joined","id":pid,"name":p["name"],"token":p["token"]});dirty.set()
                elif typ=="buzz" and c["role"]=="player" and c["pid"] in players:
                    pid=c["pid"]
                    close_if_expired(arrival)
                    if phase!="open" or m.get("attempt")!=attempt or arrival>=deadline:
                        push(c,{"type":"error","message":"Buzzer chiuso o nuovo tentativo."});continue
                    if pid in excluded:
                        push(c,{"type":"error","message":"Sei escluso da questa domanda."});continue
                    if any(r["id"]==pid for r in entries):
                        push(c,{"type":"error","message":"Prenotazione già registrata."});continue
                    ms=max(0,round((arrival-start)*1000))
                    entries.append({"id":pid,"name":players[pid]["name"],"ms":ms,"status":"waiting"})
                    n=len(entries)
                    push(c,{"type":"buzz_ok","ms":ms,"position":n,"attempt":attempt})
                    if n<=3: announce("buzz"+str(n),players[pid]["name"]+" ha prenotato!")
                    else: dirty.set()
                elif c["role"]=="host":
                    err=handle_host(m,c)
                    if err:push(c,{"type":"error","message":err})
                else:
                    push(c,{"type":"error","message":"Accedi prima."})
    except (WebSocketDisconnect, RuntimeError):
        pass
    finally:
        clients.pop(ws,None);task.cancel();dirty.set()
