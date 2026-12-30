import asyncio, json, os, time, uuid
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse, Response
app=FastAPI()
players={}; sockets={}; ranking=[]; scores={}; deadline=0; opened=0
PIN=os.getenv("QUIZ_PIN","1234")
async def broadcast():
    data=json.dumps(dict(count=len(players),ranking=ranking,scores=scores,open=time.monotonic()<deadline,remaining=max(0,deadline-time.monotonic())))
    for ws in list(sockets):
        try: await ws.send_text(data)
        except: sockets.pop(ws,None)
@app.get("/")
async def home(): return HTMLResponse(open("index.html",encoding="utf-8").read())
@app.websocket("/ws")
async def ws_endpoint(ws:WebSocket):
    global deadline,opened,ranking
    await ws.accept()
    pid=None
    try:
        while True:
            m=await ws.receive_json()
            if m.get("type")=="join":
                if m.get("host") and m.get("pin")!=PIN: continue
                pid=uuid.uuid4().hex; sockets[ws]=pid
                if not m.get("host"): players[pid]=str(m.get("name",""))[:40]; scores.setdefault(pid,0)
                await ws.send_json({"id":pid,"name":players.get(pid),"host":bool(m.get("host") and m.get("pin")==PIN)})
            elif pid and m.get("type")=="buzz" and pid in players and time.monotonic()<deadline and not any(x["id"]==pid for x in ranking):
                ranking.append(dict(id=pid,name=players[pid],ms=round((time.monotonic()-opened)*1000)))
            elif pid and m.get("pin")==PIN:
                if m.get("type")=="open":
                    ranking=[]; opened=time.monotonic(); deadline=opened+max(5,min(30,int(m.get("seconds",10))))
                elif m.get("type")=="reset": deadline=0; ranking=[]
                elif m.get("type")=="block": deadline=0
                elif m.get("type")=="point" and m.get("id") in scores: scores[m["id"]]+=1
            await broadcast()
    except WebSocketDisconnect: pass
    finally:
        sockets.pop(ws,None)
        if pid in players: players.pop(pid)
        await broadcast()
@app.on_event("startup")
async def ticker():
    async def loop():
        while True:
            await asyncio.sleep(.2)
            await broadcast()
    asyncio.create_task(loop())
