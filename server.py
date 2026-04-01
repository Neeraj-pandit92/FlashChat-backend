"""
FlashChat Backend — v2.0
FastAPI + WebSocket
Features:
- Friend request system (send/accept/decline)
- Admin panel (delete users, kick, broadcast)
- Online/offline status
- Typing indicators
- Message seen receipts
- In-memory ephemeral storage
"""

import asyncio
import json
import uuid
from datetime import datetime
from typing import Dict, List, Optional
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI(title="FlashChat Pro", version="2.0.0")

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# ─── ADMIN CONFIG ──────────────────────────────────────────────────────────────
# Set your admin user ID here — this user gets admin privileges
ADMIN_USER_ID = "a302116d-7f08-4d82-8080-7ae74863610b"

# ─── IN-MEMORY STORAGE ────────────────────────────────────────────────────────

# { user_id: WebSocket }
active_connections: Dict[str, WebSocket] = {}

# { user_id: { username, online, last_seen, is_banned, avatar_color } }
user_registry: Dict[str, dict] = {}

# { user_id: [user_id, ...] } — accepted friends
friendships: Dict[str, List[str]] = {}

# [ { id, from_id, to_id, status: pending/accepted/declined, timestamp } ]
friend_requests: List[dict] = []

# [ { id, sender_id, receiver_id, content, timestamp, status } ]
message_store: List[dict] = []

# { user_id: asyncio.Task }
typing_timers: Dict[str, asyncio.Task] = {}

# Avatar colors pool
AVATAR_COLORS = [
    "#2196F3", "#E91E63", "#4CAF50", "#FF9800",
    "#9C27B0", "#00BCD4", "#F44336", "#009688",
    "#3F51B5", "#CDDC39"
]
color_index = 0


# ─── HELPERS ──────────────────────────────────────────────────────────────────

async def send_to(user_id: str, payload: dict):
    ws = active_connections.get(user_id)
    if ws:
        try:
            await ws.send_text(json.dumps(payload))
        except Exception:
            pass


async def broadcast_user_list():
    """Send updated user list to all connected users."""
    users_list = [
        {
            "user_id":      uid,
            "username":     info["username"],
            "online":       info["online"],
            "last_seen":    info["last_seen"],
            "is_banned":    info.get("is_banned", False),
            "avatar_color": info.get("avatar_color", "#2196F3"),
            "is_admin":     uid == ADMIN_USER_ID,
        }
        for uid, info in user_registry.items()
        if not info.get("is_banned", False)
    ]

    for uid in list(active_connections.keys()):
        # Each user also gets their own friend list
        friends = friendships.get(uid, [])
        pending_req = [
            r for r in friend_requests
            if r["to_id"] == uid and r["status"] == "pending"
        ]
        await send_to(uid, {
            "type":            "user_list",
            "users":           users_list,
            "friends":         friends,
            "pending_requests": [
                {
                    "id":       r["id"],
                    "from_id":  r["from_id"],
                    "from_name": user_registry.get(r["from_id"], {}).get("username", "Unknown"),
                    "timestamp": r["timestamp"],
                }
                for r in pending_req
            ],
        })


def are_friends(uid1: str, uid2: str) -> bool:
    return uid2 in friendships.get(uid1, []) and uid1 in friendships.get(uid2, [])


# ─── WEBSOCKET ENDPOINT ────────────────────────────────────────────────────────

@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    global color_index
    await websocket.accept()
    user_id: Optional[str] = None

    try:
        # ── Handshake ──────────────────────────────────────────────────────────
        raw  = await websocket.receive_text()
        data = json.loads(raw)

        if data.get("type") != "register":
            await websocket.close(code=1008)
            return

        user_id  = data.get("user_id") or str(uuid.uuid4())
        username = data.get("username", f"User_{user_id[:5]}")

        # Check if banned
        if user_registry.get(user_id, {}).get("is_banned", False):
            await websocket.send_text(json.dumps({
                "type":    "error",
                "message": "You have been banned from this server."
            }))
            await websocket.close(code=1008)
            return

        # Register / update user
        active_connections[user_id] = websocket
        if user_id not in user_registry:
            avatar_color = AVATAR_COLORS[color_index % len(AVATAR_COLORS)]
            color_index += 1
            user_registry[user_id] = {
                "username":     username,
                "online":       True,
                "last_seen":    datetime.utcnow().isoformat(),
                "is_banned":    False,
                "avatar_color": avatar_color,
            }
        else:
            user_registry[user_id]["online"]   = True
            user_registry[user_id]["username"] = username

        if user_id not in friendships:
            friendships[user_id] = []

        print(f"[+] {username} ({user_id[:8]}…) connected")

        # Confirm registration
        await send_to(user_id, {
            "type":         "registered",
            "user_id":      user_id,
            "username":     username,
            "is_admin":     user_id == ADMIN_USER_ID,
            "avatar_color": user_registry[user_id]["avatar_color"],
        })

        # Deliver pending messages
        pending = [
            m for m in message_store
            if m["receiver_id"] == user_id and m["status"] == "sent"
        ]
        for msg in pending:
            await send_to(user_id, {"type": "message", "message": msg})
            msg["status"] = "delivered"
            await send_to(msg["sender_id"], {
                "type":       "status_update",
                "message_id": msg["id"],
                "status":     "delivered",
            })

        await broadcast_user_list()

        # ── Main loop ──────────────────────────────────────────────────────────
        while True:
            raw  = await websocket.receive_text()
            data = json.loads(raw)
            t    = data.get("type")

            # ── Send friend request ────────────────────────────────────────────
            if t == "friend_request":
                to_id = data["to_id"]
                if to_id == user_id:
                    continue
                if to_id not in user_registry:
                    await send_to(user_id, {"type": "error", "message": "User not found."})
                    continue
                # Check already friends or pending
                already = any(
                    r for r in friend_requests
                    if r["from_id"] == user_id and r["to_id"] == to_id
                    and r["status"] == "pending"
                )
                if already or are_friends(user_id, to_id):
                    await send_to(user_id, {"type": "error", "message": "Request already sent or already friends."})
                    continue

                req_id = str(uuid.uuid4())
                friend_requests.append({
                    "id":        req_id,
                    "from_id":   user_id,
                    "to_id":     to_id,
                    "status":    "pending",
                    "timestamp": datetime.utcnow().isoformat(),
                })
                # Notify target
                await send_to(to_id, {
                    "type":       "friend_request_received",
                    "request_id": req_id,
                    "from_id":    user_id,
                    "from_name":  user_registry[user_id]["username"],
                    "avatar_color": user_registry[user_id]["avatar_color"],
                })
                await send_to(user_id, {
                    "type":    "info",
                    "message": f"Friend request sent to {user_registry[to_id]['username']}!"
                })

            # ── Accept / Decline friend request ───────────────────────────────
            elif t == "friend_response":
                req_id   = data["request_id"]
                accepted = data["accepted"]
                req      = next((r for r in friend_requests if r["id"] == req_id), None)
                if not req or req["to_id"] != user_id:
                    continue

                req["status"] = "accepted" if accepted else "declined"

                if accepted:
                    # Add to both friend lists
                    friendships.setdefault(user_id, []).append(req["from_id"])
                    friendships.setdefault(req["from_id"], []).append(user_id)
                    # Notify both
                    from_name = user_registry[user_id]["username"]
                    await send_to(req["from_id"], {
                        "type":      "friend_accepted",
                        "user_id":   user_id,
                        "username":  user_registry[user_id]["username"],
                        "avatar_color": user_registry[user_id]["avatar_color"],
                    })
                    await send_to(user_id, {
                        "type":    "info",
                        "message": f"You are now friends with {user_registry[req['from_id']]['username']}!"
                    })
                else:
                    await send_to(req["from_id"], {
                        "type":    "friend_declined",
                        "user_id": user_id,
                    })

                await broadcast_user_list()

            # ── Chat message ───────────────────────────────────────────────────
            elif t == "message":
                receiver_id = data["receiver_id"]
                content     = data["content"]

                # Enforce friend-only messaging
                if not are_friends(user_id, receiver_id):
                    await send_to(user_id, {
                        "type":    "error",
                        "message": "You can only message friends. Send a friend request first!"
                    })
                    continue

                if user_registry.get(receiver_id, {}).get("is_banned", False):
                    continue

                msg_id    = str(uuid.uuid4())
                timestamp = datetime.utcnow().isoformat()
                message   = {
                    "id":          msg_id,
                    "sender_id":   user_id,
                    "receiver_id": receiver_id,
                    "content":     content,
                    "timestamp":   timestamp,
                    "status":      "sent",
                }
                message_store.append(message)

                await send_to(user_id, {
                    "type":       "status_update",
                    "message_id": msg_id,
                    "status":     "sent",
                })

                if receiver_id in active_connections:
                    await send_to(receiver_id, {"type": "message", "message": message})
                    message["status"] = "delivered"
                    await send_to(user_id, {
                        "type":       "status_update",
                        "message_id": msg_id,
                        "status":     "delivered",
                    })

            # ── Typing ─────────────────────────────────────────────────────────
            elif t == "typing":
                receiver_id = data["receiver_id"]
                is_typing   = data.get("is_typing", True)

                if are_friends(user_id, receiver_id):
                    await send_to(receiver_id, {
                        "type":      "typing",
                        "sender_id": user_id,
                        "username":  user_registry[user_id]["username"],
                        "is_typing": is_typing,
                    })
                    timer_key = f"{user_id}_{receiver_id}"
                    if timer_key in typing_timers:
                        typing_timers[timer_key].cancel()
                    if is_typing:
                        async def stop_typing(uid=user_id, rid=receiver_id, key=timer_key):
                            await asyncio.sleep(5)
                            await send_to(rid, {
                                "type":      "typing",
                                "sender_id": uid,
                                "username":  user_registry.get(uid, {}).get("username", ""),
                                "is_typing": False,
                            })
                            typing_timers.pop(key, None)
                        typing_timers[timer_key] = asyncio.create_task(stop_typing())

            # ── Seen ───────────────────────────────────────────────────────────
            elif t == "seen":
                message_id = data["message_id"]
                for msg in message_store:
                    if msg["id"] == message_id and msg["receiver_id"] == user_id:
                        msg["status"] = "seen"
                        await send_to(msg["sender_id"], {
                            "type":       "status_update",
                            "message_id": message_id,
                            "status":     "seen",
                        })
                        break

            # ── ADMIN: Delete / Ban user ───────────────────────────────────────
            elif t == "admin_ban_user":
                if user_id != ADMIN_USER_ID:
                    await send_to(user_id, {"type": "error", "message": "Unauthorized."})
                    continue
                target_id = data["target_id"]
                if target_id == ADMIN_USER_ID:
                    continue
                if target_id in user_registry:
                    user_registry[target_id]["is_banned"] = True
                    # Kick if online
                    if target_id in active_connections:
                        await send_to(target_id, {
                            "type":    "kicked",
                            "message": "You have been removed by the admin."
                        })
                        await active_connections[target_id].close()
                    await send_to(user_id, {
                        "type":    "admin_action",
                        "message": f"User {user_registry[target_id]['username']} has been banned."
                    })
                    await broadcast_user_list()

            # ── ADMIN: Unban user ──────────────────────────────────────────────
            elif t == "admin_unban_user":
                if user_id != ADMIN_USER_ID:
                    continue
                target_id = data["target_id"]
                if target_id in user_registry:
                    user_registry[target_id]["is_banned"] = False
                    await send_to(user_id, {
                        "type":    "admin_action",
                        "message": f"User {user_registry[target_id]['username']} has been unbanned."
                    })
                    await broadcast_user_list()

            # ── ADMIN: Broadcast message ───────────────────────────────────────
            elif t == "admin_broadcast":
                if user_id != ADMIN_USER_ID:
                    continue
                content = data.get("content", "")
                for uid in list(active_connections.keys()):
                    await send_to(uid, {
                        "type":    "admin_broadcast",
                        "message": content,
                    })

            # ── ADMIN: Delete all messages ─────────────────────────────────────
            elif t == "admin_clear_messages":
                if user_id != ADMIN_USER_ID:
                    continue
                target_id = data.get("target_id")
                if target_id:
                    message_store[:] = [
                        m for m in message_store
                        if m["sender_id"] != target_id and m["receiver_id"] != target_id
                    ]
                else:
                    message_store.clear()
                await send_to(user_id, {
                    "type":    "admin_action",
                    "message": "Messages cleared."
                })

            # ── ADMIN: Get all users list ──────────────────────────────────────
            elif t == "admin_get_users":
                if user_id != ADMIN_USER_ID:
                    continue
                all_users = [
                    {
                        "user_id":   uid,
                        "username":  info["username"],
                        "online":    info["online"],
                        "is_banned": info.get("is_banned", False),
                        "last_seen": info["last_seen"],
                    }
                    for uid, info in user_registry.items()
                ]
                await send_to(user_id, {
                    "type":  "admin_user_list",
                    "users": all_users,
                    "total_messages": len(message_store),
                    "total_users":    len(user_registry),
                    "online_users":   len(active_connections),
                })

            # ── Ping ───────────────────────────────────────────────────────────
            elif t == "ping":
                await send_to(user_id, {"type": "pong"})

    except WebSocketDisconnect:
        print(f"[-] {user_id} disconnected")
    except Exception as e:
        print(f"[!] Error: {e}")
    finally:
        if user_id:
            active_connections.pop(user_id, None)
            if user_id in user_registry:
                user_registry[user_id]["online"]    = False
                user_registry[user_id]["last_seen"] = datetime.utcnow().isoformat()
            for key in list(typing_timers.keys()):
                if key.startswith(user_id):
                    typing_timers[key].cancel()
                    typing_timers.pop(key, None)
            await broadcast_user_list()


# ─── REST ENDPOINTS ────────────────────────────────────────────────────────────

@app.get("/")
def root():
    return {
        "service":        "FlashChat Pro",
        "version":        "2.0",
        "status":         "running",
        "active_users":   len(active_connections),
        "total_users":    len(user_registry),
        "total_messages": len(message_store),
    }

@app.get("/health")
def health():
    return {"status": "ok"}

@app.get("/admin/stats")
def admin_stats():
    """Quick stats endpoint for monitoring."""
    return {
        "active_connections": len(active_connections),
        "registered_users":   len(user_registry),
        "total_messages":     len(message_store),
        "friendships":        sum(len(v) for v in friendships.values()) // 2,
        "pending_requests":   len([r for r in friend_requests if r["status"] == "pending"]),
    }