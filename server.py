"""
FlashChat Backend - Real-time WebSocket Chat Server
FastAPI + WebSocket | In-memory storage (no database)
Deploy on Render: https://render.com
"""

import asyncio
import json
import uuid
from datetime import datetime
from typing import Dict, List, Optional
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="FlashChat Server", version="1.0.0")

# Allow all origins (needed for mobile clients)
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─── In-Memory Storage (Snapchat-style: no persistence) ───────────────────────

# { user_id: WebSocket }
active_connections: Dict[str, WebSocket] = {}

# { user_id: { "username": str, "online": bool, "last_seen": str } }
user_registry: Dict[str, dict] = {}

# [ { id, sender_id, receiver_id, content, timestamp, status } ]
# Messages live ONLY in RAM — cleared on server restart
message_store: List[dict] = []

# { user_id: asyncio.Task } — tracks typing timeout tasks
typing_timers: Dict[str, asyncio.Task] = {}


# ─── Helper: Send JSON to a specific user ─────────────────────────────────────

async def send_to(user_id: str, payload: dict):
    """Send a JSON message to a connected user, silently fail if disconnected."""
    ws = active_connections.get(user_id)
    if ws:
        try:
            await ws.send_text(json.dumps(payload))
        except Exception:
            pass  # User may have just disconnected


# ─── Helper: Broadcast online status to all users ─────────────────────────────

async def broadcast_user_list():
    """Broadcast the full user list (with online status) to all connected users."""
    users_payload = {
        "type": "user_list",
        "users": [
            {
                "user_id": uid,
                "username": info["username"],
                "online": info["online"],
                "last_seen": info["last_seen"],
            }
            for uid, info in user_registry.items()
        ],
    }
    for uid in list(active_connections.keys()):
        await send_to(uid, users_payload)


# ─── WebSocket Endpoint ────────────────────────────────────────────────────────

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    user_id: Optional[str] = None

    try:
        # ── Step 1: Wait for "register" handshake ──────────────────────────────
        raw = await websocket.receive_text()
        data = json.loads(raw)

        if data.get("type") != "register":
            await websocket.close(code=1008)
            return

        user_id = data.get("user_id") or str(uuid.uuid4())
        username = data.get("username", f"User_{user_id[:6]}")

        # Register user
        active_connections[user_id] = websocket
        user_registry[user_id] = {
            "username": username,
            "online": True,
            "last_seen": datetime.utcnow().isoformat(),
        }

        print(f"[+] {username} ({user_id}) connected")

        # Confirm registration to the client
        await send_to(user_id, {
            "type": "registered",
            "user_id": user_id,
            "username": username,
        })

        # Send pending (undelivered) messages for this user
        pending = [
            m for m in message_store
            if m["receiver_id"] == user_id and m["status"] == "sent"
        ]
        for msg in pending:
            await send_to(user_id, {"type": "message", "message": msg})
            msg["status"] = "delivered"
            # Notify sender of delivery
            await send_to(msg["sender_id"], {
                "type": "status_update",
                "message_id": msg["id"],
                "status": "delivered",
            })

        # Broadcast updated user list to everyone
        await broadcast_user_list()

        # ── Step 2: Main message loop ──────────────────────────────────────────
        while True:
            raw = await websocket.receive_text()
            data = json.loads(raw)
            msg_type = data.get("type")

            # ── Chat Message ───────────────────────────────────────────────────
            if msg_type == "message":
                msg_id = str(uuid.uuid4())
                receiver_id = data["receiver_id"]
                content = data["content"]
                timestamp = datetime.utcnow().isoformat()

                message = {
                    "id": msg_id,
                    "sender_id": user_id,
                    "receiver_id": receiver_id,
                    "content": content,
                    "timestamp": timestamp,
                    "status": "sent",  # sent → delivered → seen
                }

                # Store in RAM (ephemeral)
                message_store.append(message)

                # Confirm "sent" to sender
                await send_to(user_id, {
                    "type": "status_update",
                    "message_id": msg_id,
                    "status": "sent",
                })

                # Deliver to receiver if online
                if receiver_id in active_connections:
                    await send_to(receiver_id, {
                        "type": "message",
                        "message": message,
                    })
                    message["status"] = "delivered"
                    await send_to(user_id, {
                        "type": "status_update",
                        "message_id": msg_id,
                        "status": "delivered",
                    })

            # ── Typing Indicator ───────────────────────────────────────────────
            elif msg_type == "typing":
                receiver_id = data["receiver_id"]
                is_typing = data.get("is_typing", True)

                await send_to(receiver_id, {
                    "type": "typing",
                    "sender_id": user_id,
                    "username": user_registry[user_id]["username"],
                    "is_typing": is_typing,
                })

                # Auto-stop typing after 5 seconds (safety net)
                timer_key = f"{user_id}_{receiver_id}"
                if timer_key in typing_timers:
                    typing_timers[timer_key].cancel()

                if is_typing:
                    async def stop_typing(uid=user_id, rid=receiver_id, key=timer_key):
                        await asyncio.sleep(5)
                        await send_to(rid, {
                            "type": "typing",
                            "sender_id": uid,
                            "username": user_registry.get(uid, {}).get("username", ""),
                            "is_typing": False,
                        })
                        typing_timers.pop(key, None)

                    typing_timers[timer_key] = asyncio.create_task(stop_typing())

            # ── Seen Receipt ───────────────────────────────────────────────────
            elif msg_type == "seen":
                message_id = data["message_id"]
                for msg in message_store:
                    if msg["id"] == message_id and msg["receiver_id"] == user_id:
                        msg["status"] = "seen"
                        await send_to(msg["sender_id"], {
                            "type": "status_update",
                            "message_id": message_id,
                            "status": "seen",
                        })
                        break

            # ── Ping / Keepalive ───────────────────────────────────────────────
            elif msg_type == "ping":
                await send_to(user_id, {"type": "pong"})

    except WebSocketDisconnect:
        print(f"[-] {user_id} disconnected")
    except Exception as e:
        print(f"[!] Error for {user_id}: {e}")
    finally:
        # Clean up on disconnect
        if user_id:
            active_connections.pop(user_id, None)
            if user_id in user_registry:
                user_registry[user_id]["online"] = False
                user_registry[user_id]["last_seen"] = datetime.utcnow().isoformat()

            # Cancel any pending typing timers for this user
            for key in list(typing_timers.keys()):
                if key.startswith(user_id):
                    typing_timers[key].cancel()
                    typing_timers.pop(key, None)

            # Notify all other users this person went offline
            await broadcast_user_list()


# ─── Health Check ──────────────────────────────────────────────────────────────

@app.get("/")
def root():
    return {
        "service": "FlashChat Server",
        "status": "running",
        "active_users": len(active_connections),
        "total_messages": len(message_store),
    }


@app.get("/health")
def health():
    return {"status": "ok"}