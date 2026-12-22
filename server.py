import asyncio, os, re, secrets, json
from pathlib import Path
from aiohttp import web, WSMsgType

rooms = {}
async def home(req):
    return web.FileResponse(Path(__file__).with_name("index.html"), headers={"Cache-Control":"no-store"})

async def relay(req):
    if req.headers.get('Origin') not in ('https://'+req.host, 'http://'+req.host):
        raise web.HTTPForbidden()
    w = web.WebSocketResponse(heartbeat=20, max_msg_size=524288)
    await w.prepare(req)
    host, guests, key, room = None, None, None, None
    try:
        init = await w.receive_json(timeout=8)
        if not isinstance(init,dict): return w
        room = init.get('room')
        if not isinstance(room,str) or not re.fullmatch('yanibu-[a-hj-np-z2-9]{6}',room): return w
        if init.get('op')=='host':
            if room in rooms:
                await w.send_json(dict(op='error',type='unavailable-id'))
                return w
            host, guests = w, {}
            rooms[room] = (host,guests)
            await w.send_json(dict(op='open'))
        elif init.get('op')=='join':
            if room not in rooms:
                await w.send_json(dict(op='error',type='missing'))
                return w
            host, guests = rooms[room]
            if len(guests)>=12:
                await w.send_json(dict(op='error',type='full'))
                return w
            key = secrets.token_hex(12)
            guests[key] = w
            await host.send_json(dict(op='link',key=key))
            await w.send_json(dict(op='link',key=key))
        else: return w
        async for msg in w:
            if msg.type != WSMsgType.TEXT: break
            m = json.loads(msg.data)
            if not isinstance(m,dict): break
            dest = key if key else m.get('key')
            if not isinstance(dest,str): continue
            target = host if key else guests.get(dest)
            if target is None or target.closed: continue
            if m.get('op')=='close':
                if key: break
                await target.close()
            elif m.get('op')=='data' and isinstance(m.get('data'),dict):
                try:
                    await target.send_json(dict(op='data',key=dest,data=m['data']))
                except ConnectionError:
                    if key: break
    except (ConnectionError,ValueError,TypeError,asyncio.TimeoutError,RecursionError):
        pass
    finally:
        if host is w:
            rooms.pop(room,None)
            await asyncio.gather(*(s.close() for s in list(guests.values())),return_exceptions=True)
        elif key:
            guests.pop(key,None)
            if not host.closed:
                try: await host.send_json(dict(op='close',key=key))
                except ConnectionError: pass
        await w.close()
    return w

app=web.Application()
app.router.add_get('/',home)
app.router.add_get('/index.html',home)
app.router.add_get('/relay',relay)
if __name__=='__main__':
    web.run_app(app,port=int(os.environ.get('PORT','8080')),host='0.0.0.0',access_log=None)
