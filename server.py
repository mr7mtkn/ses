import asyncio
import json
import os
import struct
from http import HTTPStatus
import websockets

MAX_USERS = 10
PORT = int(os.environ.get("PORT", 10000))

clients = {}
next_id = 1


async def health_check(path, request_headers):
    """Render'ın sağlık kontrolü (HTTP GET) için 200 OK döner."""
    if request_headers.get("Upgrade", "").lower() != "websocket":
        return HTTPStatus.OK, [], b"Sesli Sohbet Sunucusu Aktif\n"


async def broadcast_users():
    names = [c["name"] for c in clients.values()]
    payload = b"U" + json.dumps(names).encode("utf-8")
    dead = []
    for ws in list(clients.keys()):
        try:
            await ws.send(payload)
        except Exception:
            dead.append(ws)
    for ws in dead:
        clients.pop(ws, None)


async def handler(websocket):
    global next_id
    try:
        async for message in websocket:
            if not isinstance(message, (bytes, bytearray)) or not message:
                continue
            pkt_type = message[0:1]

            if pkt_type == b"J":
                if len(clients) >= MAX_USERS and websocket not in clients:
                    await websocket.send(b"F")
                    await websocket.close()
                    return
                client_name = message[1:].decode("utf-8", errors="ignore").strip() or "Misafir"
                cid = next_id
                next_id = (next_id % 65000) + 1
                clients[websocket] = {"id": cid, "name": client_name}
                await websocket.send(b"W" + struct.pack("!H", cid))
                await broadcast_users()

            elif pkt_type == b"P":
                if len(message) >= 11:
                    await websocket.send(b"R" + message[3:11])

            elif pkt_type == b"V":
                if websocket not in clients:
                    continue
                targets = [ws for ws in list(clients.keys()) if ws != websocket]
                if targets:
                    await asyncio.gather(
                        *(ws.send(message) for ws in targets),
                        return_exceptions=True,
                    )
    except Exception:
        pass
    finally:
        if websocket in clients:
            clients.pop(websocket, None)
            await broadcast_users()


async def main():
    async with websockets.serve(
        handler,
        "0.0.0.0",
        PORT,
        process_request=health_check,
        max_size=65536,
        ping_interval=10,
        ping_timeout=10,
    ):
        print(f"Sunucu {PORT} portunda çalışıyor...")
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
