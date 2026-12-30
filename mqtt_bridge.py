# VNDirect MQTT -> WebSocket bridge for stock-terminal.html
# Run: py mqtt_bridge.py
# Local websocket: ws://localhost:8788
import asyncio, json, re, threading, time
import paho.mqtt.client as mqtt
import websockets

HOST = 'price-streaming-free.vndirect.com.vn'
PORT = 443
PATH = '/mqtt'
USERNAME = '1d84f25b561f2575'
WS_HOST = '127.0.0.1'
WS_PORT = 8788

clients = set()
loop = None
state = {}  # latest decoded SMA/SBA by symbol
counts = {'mqtt': 0, 'decoded': 0, 'sent': 0}

def decode_text(s):
    return ''.join(chr(ord(ch) + (i % 5)) for i, ch in enumerate(s))

def decode_payload(payload):
    if '|' not in payload or ':' not in payload:
        return []
    room = payload[payload.index('|') + 1:payload.index(':')]
    out = []
    for item in re.findall(r'"(.*?)"', payload):
        fields = decode_text(item).split('|')
        if fields and fields[0]:
            out.append((room, fields))
    return out

def num(a, i, default=0.0):
    try:
        return float(a[i]) if i < len(a) and a[i] != '' else default
    except (ValueError, TypeError):
        return default

def send_ws(obj):
    if loop is None:
        return
    payload = json.dumps(obj, ensure_ascii=False, separators=(',', ':'))
    asyncio.run_coroutine_threadsafe(broadcast(payload), loop)

async def broadcast(payload):
    dead = []
    for ws in list(clients):
        try:
            await ws.send(payload)
            counts['sent'] += 1
        except Exception:
            dead.append(ws)
    for ws in dead:
        clients.discard(ws)

async def ws_handler(ws):
    clients.add(ws)
    print(f'[WS] HTML kết nối; clients={len(clients)}', flush=True)
    try:
        async for _ in ws:
            pass
    finally:
        clients.discard(ws)
        print(f'[WS] HTML ngắt; clients={len(clients)}', flush=True)

def emit_sp(code, price, qty, high=0, low=0, ref=0, volume=0, foreign_buy=0, foreign_sell=0):
    # Legacy SP layout consumed by stock-terminal.html's existing onMsg()
    a = [''] * 23
    a[0] = '10'; a[2] = time.strftime('%H:%M:%S'); a[3] = code; a[5] = 'ST'
    a[8] = str(ref or ''); a[9] = ''
    a[11] = str(price); a[12] = str(qty)
    a[13] = str(high or ''); a[14] = str(low or '')
    a[15] = ''; a[16] = ''; a[17] = ''
    a[18] = str(volume or ''); a[19] = str(foreign_buy or ''); a[20] = str(foreign_sell or '')
    send_ws({'type':'SP', 'data':'|'.join(a)})

def handle_fields(room, a, topic):
    counts['decoded'] += 1
    typ = a[0]
    # Market index message: decoded fields include MI, floorCode, time, advance, unchanged,
    # decline, predicted/previous index, current index, volume, value, ...
    if typ == 'MI' and len(a) >= 9:
        code = a[1]
        # Adapt to legacy HTML MI array: index 0=market code, 12=current index, 13=previous index.
        m = [''] * 14
        m[0] = code
        m[7] = str(num(a, 7))
        m[12] = str(num(a, 8))
        m[13] = str(num(a, 7))
        send_ws({'type':'MI', 'data':'|'.join(m)})
        return
    # Stock order book
    if typ == 'SBA' and len(a) >= 16:
        code = a[1]
        # SBA layout: bid prices x3, bid quantities x3, ask prices x3, ask quantities x3
        st = state.setdefault(code, {})
        st['book'] = a
        ba = [''] * 20
        ba[0] = time.strftime('%H:%M:%S'); ba[1] = code
        for i, src in enumerate((4,5,6)):
            ba[2+i*2] = a[src]
        for i, src in enumerate((7,8,9)):
            ba[3+i*2] = a[src]
        for i, src in enumerate((10,11,12)):
            ba[8+i*2] = a[src]
        for i, src in enumerate((13,14,15)):
            ba[9+i*2] = a[src]
        ba[14] = str(st.get('volume', 0))
        send_ws({'type':'BA', 'data':'|'.join(ba)})
        return
    # Stock summary / current quote
    if typ == 'SMA' and len(a) >= 12:
        code = a[1]
        st = state.setdefault(code, {})
        st.update({'high':num(a,6), 'low':num(a,7), 'value':num(a,8), 'volume':num(a,9),
                   'price':num(a,10), 'qty':num(a,11), 'foreign_buy':num(a,14), 'foreign_sell':num(a,15)})
        emit_sp(code, st['price'], st['qty'], st['high'], st['low'], volume=st['volume'],
                foreign_buy=st.get('foreign_buy',0), foreign_sell=st.get('foreign_sell',0))
        return
    # Individual trade: ST, symbol, time, floor, match price, quantity, side
    if typ == 'ST' and len(a) >= 6:
        code = a[1]
        st = state.setdefault(code, {})
        price, qty = num(a,4), num(a,5)
        if price > 0:
            st['price'], st['qty'] = price, qty
            emit_sp(code, price, qty, st.get('high',0), st.get('low',0), volume=st.get('volume',0),
                    foreign_buy=st.get('foreign_buy',0), foreign_sell=st.get('foreign_sell',0))
        return

def on_connect(client, userdata, flags, reason_code, properties):
    print('[MQTT] Kết nối:', reason_code, flush=True)
    if reason_code == 0:
        # Broad topic filters receive stock summaries/order books, trades and market indices.
        client.subscribe([('MI/+', 0), ('+/+', 0), ('T/+/+', 0)])
        print('[MQTT] Đã đăng ký MI/+, +/+, T/+/+', flush=True)

def on_message(client, userdata, msg):
    counts['mqtt'] += 1
    raw = msg.payload.decode('utf-8', errors='replace')
    for room, fields in decode_payload(raw):
        handle_fields(room, fields, msg.topic)
    if counts['mqtt'] % 100 == 0:
        print(f"[DATA] MQTT={counts['mqtt']} decoded={counts['decoded']} WS-sent={counts['sent']}", flush=True)

def mqtt_thread():
    c = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id=f'vndirect-bridge-{int(time.time())}',
                    protocol=mqtt.MQTTv5, transport='websockets')
    c.username_pw_set(USERNAME)
    c.ws_set_options(path=PATH)
    c.tls_set()
    c.on_connect = on_connect
    c.on_message = on_message
    c.connect(HOST, PORT, keepalive=30)
    c.loop_forever()

async def main():
    global loop
    loop = asyncio.get_running_loop()
    threading.Thread(target=mqtt_thread, daemon=True).start()
    async with websockets.serve(ws_handler, WS_HOST, WS_PORT):
        print(f'[WS] Bridge sẵn sàng tại ws://localhost:{WS_PORT}', flush=True)
        print('Mở stock-terminal.html, bấm Realtime và nhập ws://localhost:8788', flush=True)
        await asyncio.Future()

if __name__ == '__main__':
    asyncio.run(main())
