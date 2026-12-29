import websocket

URL = "wss://price-cmc-04.vndirect.com.vn/realtime/websocket"

def on_open(ws):
    print("Da ket noi WebSocket VNDirect!")

def on_message(ws, message):
    print("Du lieu:", message)

def on_error(ws, error):
    print("Loi:", error)

def on_close(ws, code, msg):
    print("Da dong ket noi:", code, msg)

ws = websocket.WebSocketApp(
    URL,
    on_open=on_open,
    on_message=on_message,
    on_error=on_error,
    on_close=on_close
)

ws.run_forever(ping_interval=30, ping_timeout=10)