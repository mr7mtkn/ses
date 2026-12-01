import asyncio
import json
import os
import socket
import struct
import time
from http import HTTPStatus
import websockets

try:
    import uvloop
    asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())
    USING_UVLOOP = True
except ImportError:
    USING_UVLOOP = False

MAX_USERS_PER_ROOM = 10
PORT = int(os.environ.get("PORT", 10000))

# room_name -> {ws: {"id": int, "name": str, "muted": bool, "deafened": bool, "queue": asyncio.Queue}}
rooms = {}
next_id = 1
start_time = time.time()


async def health_check(path, request_headers):
    """Render sağlık kontrolü ve UptimeRobot pingleri için 200 OK döner."""
    if request_headers.get("Upgrade", "").lower() != "websocket":
        total_users = sum(len(r) for r in rooms.values())
        uptime_min = int((time.time() - start_time) / 60)
        body = (
            f"Sesli Sohbet Sunucusu Aktif | "
            f"uvloop={USING_UVLOOP} | Odalar={len(rooms)} | "
            f"Kullanicilar={total_users} | Uptime={uptime_min}dk\n"
        ).encode("utf-8")
        return HTTPStatus.OK, [("Content-Type", "text/plain; charset=utf-8")], body


def enable_tcp_nodelay(websocket):
    """Nagle algoritmasını kapatıp ses paketlerini bekletmeden yollar."""
    try:
        sock = websocket.transport.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except Exception:
        pass


def enqueue_packet(client_info, payload, is_voice=False):
    """Bloklamayan gönderim: Kuyruk doluysa eski ses paketini atar."""
    q = client_info["queue"]
    if q.full():
        if is_voice:
            try:
                q.get_nowait()
            except asyncio.QueueEmpty:
                pass
        else:
            try:
                q.get_nowait()
            except asyncio.QueueEmpty:
                pass
    try:
        q.put_nowait(payload)
    except asyncio.QueueFull:
        pass


async def writer_loop(websocket, queue):
    """Her istemcinin kendi asenkron gönderim görevi."""
    try:
        while True:
            payload = await queue.get()
            await websocket.send(payload)
    except Exception:
        pass


def broadcast_room(room_name, payload, exclude_ws=None, is_voice=False):
    room = rooms.get(room_name)
    if not room:
        return
    for ws, info in list(room.items()):
        if ws is exclude_ws:
            continue
        if is_voice and info["deafened"]:
            continue
        enqueue_packet(info, payload, is_voice=is_voice)


def broadcast_users(room_name):
    room = rooms.get(room_name)
    if not room:
        return
    users_payload = [
        {
            "id": info["id"],
            "name": info["name"],
            "muted": info["muted"],
            "deafened": info["deafened"],
        }
        for info in room.values()
    ]
    packet = b"U" + json.dumps(users_payload, ensure_ascii=False).encode("utf-8")
    broadcast_room(room_name, packet, is_voice=False)


async def handler(websocket):
    global next_id
    enable_tcp_nodelay(websocket)

    queue = asyncio.Queue(maxsize=6)
    writer_task = asyncio.create_task(writer_loop(websocket, queue))

    current_room = None
    client_info = None

    try:
        async for message in websocket:
            if not isinstance(message, (bytes, bytearray)) or not message:
                continue

            pkt_type = message[0:1]

            if pkt_type == b"J":
                raw = message[1:].decode("utf-8", errors="ignore").strip()
                try:
                    data = json.loads(raw)
                    name = str(data.get("name", "Misafir")).strip()[:24] or "Misafir"
                    room_name = str(data.get("room", "genel")).strip().lower()[:32] or "genel"
                    muted = bool(data.get("muted", False))
                    deafened = bool(data.get("deafened", False))
                except Exception:
                    name = raw[:24] or "Misafir"
                    room_name = "genel"
                    muted = False
                    deafened = False

                room = rooms.setdefault(room_name, {})
                if len(room) >= MAX_USERS_PER_ROOM and websocket not in room:
                    await websocket.send(b"F")
                    await websocket.close()
                    return

                cid = next_id
                next_id = (next_id % 65000) + 1
                client_info = {
                    "id": cid,
                    "name": name,
                    "muted": muted,
                    "deafened": deafened,
                    "queue": queue,
                }
                room[websocket] = client_info
                current_room = room_name

                enqueue_packet(client_info, b"W" + struct.pack("!H", cid))
                broadcast_users(current_room)

            elif pkt_type == b"P":
                if len(message) >= 11 and client_info:
                    enqueue_packet(client_info, b"R" + message[3:11])

            elif pkt_type == b"V":
                if not current_room or not client_info or len(message) <= 3:
                    continue
                # Gönderen ID'sini sunucu doğrular
                out_pkt = b"V" + struct.pack("!H", client_info["id"]) + message[3:]
                broadcast_room(current_room, out_pkt, exclude_ws=websocket, is_voice=True)

            elif pkt_type == b"S":
                if not current_room or not client_info:
                    continue
                try:
                    data = json.loads(message[1:].decode("utf-8", errors="ignore"))
                    client_info["muted"] = bool(data.get("muted", client_info["muted"]))
                    client_info["deafened"] = bool(data.get("deafened", client_info["deafened"]))
                    broadcast_users(current_room)
                except Exception:
                    pass

            elif pkt_type == b"C":
                if not current_room or not client_info:
                    continue
                try:
                    data = json.loads(message[1:].decode("utf-8", errors="ignore"))
                    text = str(data.get("text", "")).strip()[:300]
                    if text:
                        chat_pkt = b"C" + json.dumps(
                            {"sender": client_info["name"], "text": text},
                            ensure_ascii=False,
                        ).encode("utf-8")
                        broadcast_room(current_room, chat_pkt, is_voice=False)
                except Exception:
                    pass

    except Exception:
        pass
    finally:
        writer_task.cancel()
        if current_room and current_room in rooms:
            rooms[current_room].pop(websocket, None)
            if not rooms[current_room]:
                rooms.pop(current_room, None)
            else:
                broadcast_users(current_room)


async def main():
    async with websockets.serve(
        handler,
        "0.0.0.0",
        PORT,
        process_request=health_check,
        compression=None,
        max_size=65536,
        ping_interval=15,
        ping_timeout=15,
    ):
        print(f"Sunucu {PORT} portunda çalışıyor (uvloop={USING_UVLOOP})...")
        await asyncio.Future()


if __name__ == "__main__":
    asyncio.run(main())
