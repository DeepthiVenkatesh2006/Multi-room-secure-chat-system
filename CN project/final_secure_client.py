import socket, ssl, threading, json, time
from queue import Queue

HOST = '10.159.211.251'
PORT = 12345

clients = {}  # socket -> {username, room, addr, last_seen}
rooms = {}
room_queues = {}

lock = threading.Lock()

# 🔥 Performance tracking
total_messages = 0
start_time = time.time()
latencies = []

context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
context.load_cert_chain("server.crt", "server.key")


# ---------------- SEND ----------------
def send(client, msg):
    try:
        client.send((json.dumps(msg) + "END").encode())
    except:
        remove_client(client)


# ---------------- DISPATCHER ----------------
def dispatcher(room):
    while True:
        msg = room_queues[room].get()

        # 🔥 Calculate queue delay
        queue_delay = (time.time() - msg.get("enqueue_time", time.time())) * 1000

        with lock:
            clients_list = list(rooms.get(room, []))
            queue_size = room_queues[room].qsize()

        print(f"[DELAY] Room={room}: {queue_delay:.2f} ms | Queue={queue_size}")

        # 🔥 PARALLEL SEND (FIX)
        for c in clients_list:
            threading.Thread(target=send, args=(c, msg), daemon=True).start()

        time.sleep(0.001)  # prevent CPU overload


# ---------------- REMOVE CLIENT ----------------
def remove_client(client):
    with lock:
        if client not in clients:
            return

        username = clients[client]["username"]
        room = clients[client]["room"]

        if room in rooms:
            rooms[room].discard(client)
            room_queues[room].put({
                "type": "system",
                "content": f"{username} left the room"
            })

        del clients[client]

    try:
        client.close()
    except:
        pass

    print(f"[DISCONNECT] {username} left {room}")


# ---------------- PERFORMANCE MONITOR ----------------
def monitor():
    global total_messages

    while True:
        time.sleep(5)

        with lock:
            elapsed = time.time() - start_time
            throughput = total_messages / elapsed if elapsed > 0 else 0
            avg_latency = sum(latencies)/len(latencies) if latencies else 0

            print("\n📊 PERFORMANCE REPORT")
            print(f"Active Clients: {len(clients)}")
            print(f"Throughput: {throughput:.2f} msgs/sec")
            print(f"Average Latency: {avg_latency:.2f} ms")

            for room in rooms:
                print(f"Room '{room}' Queue Size: {room_queues[room].qsize()}")

            print("-" * 40)


# ---------------- HANDLE CLIENT ----------------
def handle(client):
    global total_messages

    buffer = ""

    try:
        while True:
            chunk = client.recv(4096).decode()
            if not chunk:
                break

            buffer += chunk

            while "END" in buffer:
                msg, buffer = buffer.split("END", 1)
                data = json.loads(msg)

                t = data.get("type")

                # -------- JOIN --------
                if t == "join":
                    username = data["username"]
                    room = data["room"]

                    with lock:
                        clients[client] = {
                            "username": username,
                            "room": room,
                            "addr": client.getpeername(),
                            "last_seen": time.time()
                        }

                        if room not in rooms:
                            rooms[room] = set()
                            room_queues[room] = Queue()
                            threading.Thread(target=dispatcher, args=(room,), daemon=True).start()

                        rooms[room].add(client)

                    print(f"[CONNECT] {username} joined {room} from {clients[client]['addr']}")

                    room_queues[room].put({
                        "type": "system",
                        "content": f"{username} joined the room",
                        "enqueue_time": time.time()
                    })

                # -------- MESSAGE / FILE --------
                elif t in ["message", "file"]:
                    if client not in clients:
                        continue

                    username = clients[client]["username"]
                    room = data["room"]

                    if room not in room_queues:
                        continue

                    # 🔥 Logging
                    if t == "message":
                        print(f"[MESSAGE] {username}@{room}: {data['content']}")
                    else:
                        print(f"[FILE] {username}@{room} sent file: {data['filename']}")

                    # 🔥 Latency calculation
                    now = time.time()
                    latency = (now - clients[client]["last_seen"]) * 1000
                    clients[client]["last_seen"] = now
                    latencies.append(latency)

                    print(f"[LATENCY] {username}: {latency:.2f} ms")

                    # 🔥 Throughput counter
                    total_messages += 1

                    # 🔥 Add enqueue time for delay calculation
                    data["enqueue_time"] = time.time()

                    room_queues[room].put(data)

                # -------- LEAVE --------
                elif t == "leave":
                    remove_client(client)
                    return

    except:
        pass

    finally:
        remove_client(client)


# ---------------- START SERVER ----------------
def start_server():
    s = socket.socket()
    s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    s.bind((HOST, PORT))
    s.listen(100)

    print("🚀 Secure Server running on port 12345")

    # 🔥 Start performance monitor
    threading.Thread(target=monitor, daemon=True).start()

    while True:
        c, addr = s.accept()
        print("[NEW CONNECTION]", addr)

        secure = context.wrap_socket(c, server_side=True)
        threading.Thread(target=handle, args=(secure,), daemon=True).start()


if __name__ == "__main__":
    start_server()