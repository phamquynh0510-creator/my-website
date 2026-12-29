# Cài: pip install websockets   |   Chạy: python ws_relay.py   ->  trong trang nhập ws://localhost:8788
# Relay chuyển tiếp hai chiều tới WebSocket VNDirect, không gửi header Origin của trình duyệt.
import asyncio, websockets
UP = "wss://price-cmc-04.vndirect.com.vn/realtime/websocket"
async def handler(client):
    async with websockets.connect(UP) as up:
        async def a():
            async for m in client: await up.send(m)
        async def b():
            async for m in up: await client.send(m)
        await asyncio.wait([asyncio.create_task(a()), asyncio.create_task(b())], return_when=asyncio.FIRST_COMPLETED)
async def main():
    async with websockets.serve(handler, "127.0.0.1", 8788):
        print("Relay tại ws://localhost:8788 (Ctrl+C để dừng)")
        await asyncio.Future()
asyncio.run(main())
