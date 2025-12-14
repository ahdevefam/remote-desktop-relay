"""
Cloud Relay Server - NAT Traversal için WebSocket Relay Sunucusu
Render.com, Railway.app veya herhangi bir cloud platformda deploy edilebilir.

Deploy için:
1. Bu dosyayı GitHub'a yükle
2. Render.com'da yeni Web Service oluştur
3. Build Command: pip install websockets
4. Start Command: python relay_server.py
"""

import asyncio
import websockets
import json
import random
import string
import os
from datetime import datetime
from collections import defaultdict

# Port - Cloud platformlar için environment variable
PORT = int(os.environ.get("PORT", 8765))

class RelayServer:
    def __init__(self):
        self.clients = {}  # {client_id: websocket}
        self.client_info = {}  # {client_id: {name, connected_at, status}}
        self.sessions = {}  # {session_id: {host_id, viewer_id}}
        self.pending_requests = {}  # {target_id: {from_id, from_ws, timestamp}}

    def generate_id(self):
        """Benzersiz 9 haneli ID oluştur"""
        while True:
            # 3-3-3 formatında ID (örn: 123-456-789)
            part1 = ''.join(random.choices(string.digits, k=3))
            part2 = ''.join(random.choices(string.digits, k=3))
            part3 = ''.join(random.choices(string.digits, k=3))
            client_id = f"{part1}-{part2}-{part3}"
            if client_id not in self.clients:
                return client_id

    def log(self, message):
        """Log mesajı"""
        timestamp = datetime.now().strftime("%H:%M:%S")
        print(f"[{timestamp}] {message}")

    async def register(self, websocket):
        """Yeni client kaydet"""
        client_id = self.generate_id()
        self.clients[client_id] = websocket
        self.client_info[client_id] = {
            "connected_at": datetime.now().isoformat(),
            "status": "online"
        }
        self.log(f"✓ Client registered: {client_id}")
        return client_id

    async def unregister(self, client_id):
        """Client kaydını sil"""
        if client_id in self.clients:
            del self.clients[client_id]
        if client_id in self.client_info:
            del self.client_info[client_id]

        # İlgili session'ları temizle
        sessions_to_remove = []
        for session_id, session in self.sessions.items():
            if session["host_id"] == client_id or session["viewer_id"] == client_id:
                # Karşı tarafa bildir
                other_id = session["viewer_id"] if session["host_id"] == client_id else session["host_id"]
                if other_id in self.clients:
                    try:
                        await self.clients[other_id].send(json.dumps({
                            "type": "peer_disconnected"
                        }))
                    except:
                        pass
                sessions_to_remove.append(session_id)

        for session_id in sessions_to_remove:
            del self.sessions[session_id]

        # Bekleyen istekleri temizle
        if client_id in self.pending_requests:
            del self.pending_requests[client_id]

        self.log(f"✗ Client disconnected: {client_id}")

    async def handle_message(self, websocket, message, client_id):
        """Gelen mesajları işle"""
        try:
            data = json.loads(message)
            msg_type = data.get("type")

            if msg_type == "connect_request":
                # Bağlantı isteği
                target_id = data.get("target_id", "").strip()

                if target_id == client_id:
                    await websocket.send(json.dumps({
                        "type": "error",
                        "message": "Kendinize bağlanamazsınız"
                    }))
                    return

                if target_id not in self.clients:
                    await websocket.send(json.dumps({
                        "type": "error",
                        "message": "Bu ID bulunamadı. Lütfen kontrol edin."
                    }))
                    return

                # Hedef client'a istek gönder
                target_ws = self.clients[target_id]
                self.pending_requests[target_id] = {
                    "from_id": client_id,
                    "from_ws": websocket,
                    "timestamp": datetime.now().isoformat()
                }

                await target_ws.send(json.dumps({
                    "type": "connection_request",
                    "from_id": client_id
                }))

                await websocket.send(json.dumps({
                    "type": "request_sent",
                    "target_id": target_id
                }))

                self.log(f"→ Connection request: {client_id} → {target_id}")

            elif msg_type == "connection_response":
                # Bağlantı isteğine yanıt
                accepted = data.get("accepted", False)

                if client_id not in self.pending_requests:
                    return

                request = self.pending_requests[client_id]
                requester_id = request["from_id"]
                requester_ws = request["from_ws"]

                del self.pending_requests[client_id]

                if accepted:
                    # Session oluştur
                    session_id = f"{requester_id}_{client_id}"
                    self.sessions[session_id] = {
                        "host_id": client_id,
                        "viewer_id": requester_id
                    }

                    # Her iki tarafa da bildir
                    await requester_ws.send(json.dumps({
                        "type": "connection_accepted",
                        "session_id": session_id,
                        "host_id": client_id
                    }))

                    await websocket.send(json.dumps({
                        "type": "connection_established",
                        "session_id": session_id,
                        "viewer_id": requester_id
                    }))

                    self.log(f"✓ Connection established: {requester_id} ↔ {client_id}")
                else:
                    await requester_ws.send(json.dumps({
                        "type": "connection_rejected"
                    }))
                    self.log(f"✗ Connection rejected: {requester_id} → {client_id}")

            elif msg_type == "screen_data":
                # Ekran verisi ilet
                session_id = data.get("session_id")
                if session_id in self.sessions:
                    session = self.sessions[session_id]
                    viewer_id = session["viewer_id"]
                    if viewer_id in self.clients:
                        await self.clients[viewer_id].send(json.dumps({
                            "type": "screen_data",
                            "data": data.get("data")
                        }))

            elif msg_type == "control_event":
                # Kontrol olayı ilet
                session_id = data.get("session_id")
                if session_id in self.sessions:
                    session = self.sessions[session_id]
                    host_id = session["host_id"]
                    if host_id in self.clients:
                        await self.clients[host_id].send(json.dumps({
                            "type": "control_event",
                            "event": data.get("event")
                        }))

            elif msg_type == "disconnect_session":
                # Oturumu sonlandır
                session_id = data.get("session_id")
                if session_id in self.sessions:
                    session = self.sessions[session_id]
                    # Karşı tarafa bildir
                    other_id = session["viewer_id"] if session["host_id"] == client_id else session["host_id"]
                    if other_id in self.clients:
                        await self.clients[other_id].send(json.dumps({
                            "type": "peer_disconnected"
                        }))
                    del self.sessions[session_id]
                    self.log(f"Session ended: {session_id}")

            elif msg_type == "ping":
                await websocket.send(json.dumps({"type": "pong"}))

        except json.JSONDecodeError:
            self.log(f"Invalid JSON from {client_id}")
        except Exception as e:
            self.log(f"Error handling message: {e}")

    async def handle_client(self, websocket):
        """Client bağlantısını yönet"""
        client_id = await self.register(websocket)

        try:
            # Client'a ID'sini gönder
            await websocket.send(json.dumps({
                "type": "registered",
                "client_id": client_id
            }))

            # Mesajları dinle
            async for message in websocket:
                await self.handle_message(websocket, message, client_id)

        except websockets.exceptions.ConnectionClosed:
            pass
        except Exception as e:
            self.log(f"Error: {e}")
        finally:
            await self.unregister(client_id)

    async def start(self):
        """Sunucuyu başlat"""
        print("=" * 50)
        print("  Remote Desktop Relay Server")
        print(f"  Port: {PORT}")
        print("=" * 50)
        print()

        async with websockets.serve(
            self.handle_client,
            "0.0.0.0",
            PORT,
            ping_interval=30,
            ping_timeout=10
        ):
            await asyncio.Future()

if __name__ == "__main__":
    server = RelayServer()
    asyncio.run(server.start())
