"""
Cloud Relay Server - WebSocket Relay Sunucusu
Render.com icin optimize edilmis versiyon
"""

import asyncio
import websockets
from websockets.http import Headers
import json
import random
import string
import os
from datetime import datetime
from http import HTTPStatus

# Port - Render.com icin
PORT = int(os.environ.get("PORT", 10000))

class RelayServer:
    def __init__(self):
        self.clients = {}
        self.sessions = {}
        self.pending_requests = {}

    def generate_id(self):
        while True:
            part1 = ''.join(random.choices(string.digits, k=3))
            part2 = ''.join(random.choices(string.digits, k=3))
            part3 = ''.join(random.choices(string.digits, k=3))
            client_id = f"{part1}-{part2}-{part3}"
            if client_id not in self.clients:
                return client_id

    def log(self, msg):
        print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}")

    async def register(self, ws):
        client_id = self.generate_id()
        self.clients[client_id] = ws
        self.log(f"+ Client: {client_id} (Total: {len(self.clients)})")
        return client_id

    async def unregister(self, client_id):
        if client_id in self.clients:
            del self.clients[client_id]

        to_remove = []
        for sid, s in self.sessions.items():
            if s["host_id"] == client_id or s["viewer_id"] == client_id:
                other = s["viewer_id"] if s["host_id"] == client_id else s["host_id"]
                if other in self.clients:
                    try:
                        await self.clients[other].send(json.dumps({"type": "peer_disconnected"}))
                    except:
                        pass
                to_remove.append(sid)

        for sid in to_remove:
            del self.sessions[sid]

        if client_id in self.pending_requests:
            del self.pending_requests[client_id]

        self.log(f"- Client: {client_id} (Total: {len(self.clients)})")

    async def handle_message(self, ws, message, client_id):
        try:
            data = json.loads(message)
            msg_type = data.get("type")

            if msg_type == "connect_request":
                target_id = data.get("target_id", "").strip()

                if target_id == client_id:
                    await ws.send(json.dumps({"type": "error", "message": "Kendinize baglanamazsiniz"}))
                    return

                if target_id not in self.clients:
                    await ws.send(json.dumps({"type": "error", "message": "Bu ID bulunamadi"}))
                    return

                target_ws = self.clients[target_id]
                self.pending_requests[target_id] = {"from_id": client_id, "from_ws": ws}

                await target_ws.send(json.dumps({"type": "connection_request", "from_id": client_id}))
                await ws.send(json.dumps({"type": "request_sent", "target_id": target_id}))
                self.log(f"Request: {client_id} -> {target_id}")

            elif msg_type == "connection_response":
                accepted = data.get("accepted", False)

                if client_id not in self.pending_requests:
                    return

                req = self.pending_requests[client_id]
                requester_id = req["from_id"]
                requester_ws = req["from_ws"]
                del self.pending_requests[client_id]

                if accepted:
                    session_id = f"{requester_id}_{client_id}"
                    self.sessions[session_id] = {"host_id": client_id, "viewer_id": requester_id}

                    await requester_ws.send(json.dumps({
                        "type": "connection_accepted",
                        "session_id": session_id,
                        "host_id": client_id
                    }))
                    await ws.send(json.dumps({
                        "type": "connection_established",
                        "session_id": session_id,
                        "viewer_id": requester_id
                    }))
                    self.log(f"Connected: {requester_id} <-> {client_id}")
                else:
                    await requester_ws.send(json.dumps({"type": "connection_rejected"}))
                    self.log(f"Rejected: {requester_id} -> {client_id}")

            elif msg_type == "screen_data":
                session_id = data.get("session_id")
                if session_id in self.sessions:
                    viewer_id = self.sessions[session_id]["viewer_id"]
                    if viewer_id in self.clients:
                        await self.clients[viewer_id].send(json.dumps({
                            "type": "screen_data",
                            "data": data.get("data")
                        }))

            elif msg_type == "control_event":
                session_id = data.get("session_id")
                if session_id in self.sessions:
                    host_id = self.sessions[session_id]["host_id"]
                    if host_id in self.clients:
                        await self.clients[host_id].send(json.dumps({
                            "type": "control_event",
                            "event": data.get("event")
                        }))

            elif msg_type == "disconnect_session":
                session_id = data.get("session_id")
                if session_id in self.sessions:
                    s = self.sessions[session_id]
                    other = s["viewer_id"] if s["host_id"] == client_id else s["host_id"]
                    if other in self.clients:
                        await self.clients[other].send(json.dumps({"type": "peer_disconnected"}))
                    del self.sessions[session_id]
                    self.log(f"Session ended: {session_id}")

            elif msg_type == "ping":
                await ws.send(json.dumps({"type": "pong"}))

        except json.JSONDecodeError:
            pass
        except Exception as e:
            self.log(f"Error: {e}")

    async def handle_client(self, ws):
        client_id = await self.register(ws)
        try:
            await ws.send(json.dumps({"type": "registered", "client_id": client_id}))
            async for message in ws:
                await self.handle_message(ws, message, client_id)
        except websockets.exceptions.ConnectionClosed:
            pass
        except Exception as e:
            self.log(f"Error: {e}")
        finally:
            await self.unregister(client_id)

    async def health_check(self, path, request_headers):
        """HTTP health check icin - Render.com bunu kullanir"""
        if path == "/health" or path == "/":
            return HTTPStatus.OK, [("Content-Type", "text/plain")], b"OK"
        return None

    async def start(self):
        print("=" * 50)
        print("  Remote Desktop Relay Server")
        print(f"  Port: {PORT}")
        print("=" * 50)

        async with websockets.serve(
            self.handle_client,
            "0.0.0.0",
            PORT,
            ping_interval=30,
            ping_timeout=60,
            max_size=50 * 1024 * 1024,
            compression=None,
            process_request=self.health_check
        ):
            self.log("Server started!")
            await asyncio.Future()

if __name__ == "__main__":
    server = RelayServer()
    asyncio.run(server.start())
