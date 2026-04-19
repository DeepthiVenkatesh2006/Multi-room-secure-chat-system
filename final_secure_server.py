import socket, ssl, threading, json, time
from queue import Queue

HOST = '0.0.0.0'  # Listen on all interfaces
PORT = 12345

clients = {}  # socket -> {username, room, addr, last_seen}
rooms = {}
room_queues = {}

lock = threading.Lock()

# Performance tracking
total_messages = 0
start_time = time.time()
latencies = []

# SSL Context
context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
try:
    context.load_cert_chain("server.crt", "server.key")
    print("✅ SSL certificates loaded successfully")
except Exception as e:
    print(f"⚠️  Error loading SSL certificates: {e}")
    print("Please generate certificates using:")
    print("openssl req -x509 -newkey rsa:4096 -keyout server.key -out server.crt -days 365 -nodes")
    exit(1)


# ---------------- SEND ----------------
def send(client, msg):
    try:
        client.send((json.dumps(msg) + "END").encode())
        return True
    except:
        remove_client(client)
        return False


# ---------------- DISPATCHER ----------------
def dispatcher(room):
    while True:
        msg = room_queues[room].get()
        
        queue_delay = (time.time() - msg.get("enqueue_time", time.time())) * 1000
        
        with lock:
            clients_list = list(rooms.get(room, []))
            queue_size = room_queues[room].qsize()
        
        # Send to all clients in room
        for c in clients_list:
            threading.Thread(target=send, args=(c, msg), daemon=True).start()
        
        time.sleep(0.001)


# ---------------- HEARTBEAT / KEEP-ALIVE ----------------
def send_heartbeat():
    """Send heartbeat to keep connections alive"""
    while True:
        time.sleep(30)  # Send heartbeat every 30 seconds
        with lock:
            for client, info in list(clients.items()):
                try:
                    # Send ping message
                    client.send((json.dumps({
                        "type": "ping",
                        "timestamp": time.time()
                    }) + "END").encode())
                except:
                    # Client disconnected
                    print(f"[HEARTBEAT] Client {info['username']} not responding, removing...")
                    remove_client(client)


# ---------------- CHECK STALE CONNECTIONS ----------------
def check_stale_connections():
    """Remove clients that haven't sent data in 60 seconds"""
    while True:
        time.sleep(10)  # Check every 10 seconds
        current_time = time.time()
        with lock:
            for client, info in list(clients.items()):
                if current_time - info.get("last_seen", current_time) > 60:  # 60 second timeout
                    print(f"[TIMEOUT] {info['username']} inactive for too long, disconnecting...")
                    threading.Thread(target=remove_client, args=(client,), daemon=True).start()


# ---------------- REMOVE CLIENT ----------------
def remove_client(client):
    with lock:
        if client not in clients:
            return
        
        username = clients[client]["username"]
        room = clients[client]["room"]
        
        print(f"[REMOVE] Removing {username} from {room}")
        
        if room in rooms:
            rooms[room].discard(client)
            room_queues[room].put({
                "type": "system",
                "content": f"{username} left the room",
                "enqueue_time": time.time()
            })
            
            # Clean up empty room
            if len(rooms[room]) == 0:
                print(f"[CLEANUP] Removing empty room: {room}")
                del rooms[room]
                del room_queues[room]
        
        del clients[client]
    
    try:
        client.close()
    except:
        pass


# ---------------- PERFORMANCE MONITOR ----------------
def monitor():
    global total_messages
    
    while True:
        time.sleep(5)
        
        with lock:
            elapsed = time.time() - start_time
            throughput = total_messages / elapsed if elapsed > 0 else 0
            avg_latency = sum(latencies)/len(latencies) if latencies else 0
            
            print("\n" + "="*50)
            print("📊 PERFORMANCE REPORT")
            print("="*50)
            print(f"Active Clients: {len(clients)}")
            print(f"Total Messages: {total_messages}")
            print(f"Throughput: {throughput:.2f} msgs/sec")
            print(f"Average Latency: {avg_latency:.2f} ms")
            print(f"Active Rooms: {len(rooms)}")
            
            for room in rooms:
                print(f"  📌 Room '{room}': {len(rooms[room])} clients")
            
            print("="*50 + "\n")


# ---------------- HANDLE CLIENT ----------------
def handle(client):
    global total_messages
    
    buffer = ""
    client_addr = client.getpeername()
    
    try:
        # Set socket options to keep connection alive
        client.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        
        while True:
            # Set timeout to prevent blocking forever
            client.settimeout(30)
            try:
                chunk = client.recv(4096).decode()
                if not chunk:
                    print(f"[DISCONNECT] Client {client_addr} sent empty data, disconnecting...")
                    break
            except socket.timeout:
                # Send ping to check if client is still alive
                try:
                    client.send((json.dumps({"type": "ping"}) + "END").encode())
                    continue  # Client responded, continue
                except:
                    print(f"[TIMEOUT] Client {client_addr} timed out")
                    break
            except Exception as e:
                print(f"[ERROR] Receive error from {client_addr}: {e}")
                break
            
            buffer += chunk
            
            while "END" in buffer:
                msg, buffer = buffer.split("END", 1)
                data = json.loads(msg)
                
                t = data.get("type")
                
                # Handle pong response
                if t == "pong":
                    if client in clients:
                        clients[client]["last_seen"] = time.time()
                    continue
                
                # -------- JOIN --------
                if t == "join":
                    username = data["username"]
                    room = data["room"]
                    
                    with lock:
                        clients[client] = {
                            "username": username,
                            "room": room,
                            "addr": client_addr,
                            "last_seen": time.time()
                        }
                        
                        if room not in rooms:
                            rooms[room] = set()
                            room_queues[room] = Queue()
                            threading.Thread(target=dispatcher, args=(room,), daemon=True).start()
                        
                        rooms[room].add(client)
                    
                    print(f"\n[CONNECT] ✨ {username} joined room '{room}' from {client_addr}")
                    
                    room_queues[room].put({
                        "type": "system",
                        "content": f"✨ {username} joined the room",
                        "enqueue_time": time.time()
                    })
                
                # -------- MESSAGE --------
                elif t == "message":
                    if client not in clients:
                        continue
                    
                    username = clients[client]["username"]
                    room = data["room"]
                    
                    if room not in room_queues:
                        continue
                    
                    print(f"[MESSAGE] 💬 {username}@{room}: {data['content']}")
                    
                    now = time.time()
                    latency = (now - clients[client]["last_seen"]) * 1000
                    clients[client]["last_seen"] = now
                    latencies.append(latency)
                    
                    total_messages += 1
                    data["enqueue_time"] = time.time()
                    
                    room_queues[room].put(data)
                
                # -------- FILE --------
                elif t == "file":
                    if client not in clients:
                        continue
                    
                    username = clients[client]["username"]
                    room = data["room"]
                    
                    if room not in room_queues:
                        continue
                    
                    print(f"[FILE] 📁 {username}@{room} sent file: {data['filename']}")
                    
                    now = time.time()
                    latency = (now - clients[client]["last_seen"]) * 1000
                    clients[client]["last_seen"] = now
                    latencies.append(latency)
                    
                    total_messages += 1
                    data["enqueue_time"] = time.time()
                    
                    room_queues[room].put(data)
                
                # -------- LEAVE --------
                elif t == "leave":
                    print(f"[LEAVE] {clients.get(client, {}).get('username', 'Unknown')} is leaving")
                    remove_client(client)
                    return
                
                # -------- PONG (keep alive) --------
                elif t == "pong":
                    if client in clients:
                        clients[client]["last_seen"] = time.time()
    
    except Exception as e:
        print(f"[ERROR] in handle for {client_addr}: {e}")
    
    finally:
        if client in clients:
            remove_client(client)


# ---------------- START SERVER ----------------
def start_server():
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    
    try:
        s.bind((HOST, PORT))
    except Exception as e:
        print(f"❌ Failed to bind to {HOST}:{PORT}")
        print(f"Error: {e}")
        return
    
    s.listen(100)
    
    print("\n" + "="*60)
    print("🚀 SECURE CHAT SERVER STARTED")
    print("="*60)
    print(f"📡 Host: {HOST}")
    print(f"🔌 Port: {PORT}")
    print(f"🔒 SSL: Enabled")
    print(f"💓 Heartbeat: Every 30 seconds")
    print(f"⏰ Timeout: 60 seconds of inactivity")
    print("="*60)
    print("Waiting for connections...\n")
    
    # Start background services
    threading.Thread(target=monitor, daemon=True).start()
    threading.Thread(target=check_stale_connections, daemon=True).start()
    threading.Thread(target=send_heartbeat, daemon=True).start()
    
    try:
        while True:
            c, addr = s.accept()
            print(f"[NEW CONNECTION] 📱 Client connected from {addr}")
            
            try:
                # Set keep-alive options
                c.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
                
                secure = context.wrap_socket(c, server_side=True)
                print(f"[SSL] 🔐 SSL handshake successful with {addr}")
                
                threading.Thread(target=handle, args=(secure,), daemon=True).start()
                
            except ssl.SSLError as e:
                print(f"[SSL ERROR] ❌ Failed SSL handshake with {addr}: {e}")
                c.close()
            except Exception as e:
                print(f"[ERROR] ❌ Failed to handle connection from {addr}: {e}")
                c.close()
    
    except KeyboardInterrupt:
        print("\n\n" + "="*60)
        print("🛑 SERVER SHUTTING DOWN")
        print("="*60)
        
        with lock:
            for client in list(clients.keys()):
                try:
                    client.close()
                except:
                    pass
            clients.clear()
            rooms.clear()
            room_queues.clear()
        
        print("✅ Cleanup complete")
        s.close()


if __name__ == "__main__":
    print("\n" + "="*60)
    print("🔧 SECURE CHAT SERVER INITIALIZING")
    print("="*60)
    start_server()