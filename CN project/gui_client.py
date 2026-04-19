import socket, ssl, threading, json, base64, os, time
import tkinter as tk
from tkinter import filedialog, messagebox

HOST = '10.159.211.251'  # Change to your server's IP
PORT = 12345

BG = "#0d1117"
CHAT_BG = "#161b22"
FG = "#c9d1d9"
ACCENT = "#238636"


class ChatApp:
    def __init__(self, root):
        self.root = root
        self.root.title("🌙 Secure Chat")
        self.root.geometry("520x650")
        self.root.configure(bg=BG)
        self.sock = None
        self.username = None
        self.roomname = None
        self.chat = None
        self.msg = None
        self.running = True
        
        self.build_login()
        
        # Handle window close event
        self.root.protocol("WM_DELETE_WINDOW", self.on_closing)

    # ---------------- LOGIN ----------------
    def build_login(self):
        self.clear()

        tk.Label(self.root, text="🔐 Secure Chat", bg=BG, fg=FG,
                 font=("Arial", 20, "bold")).pack(pady=20)

        self.user = tk.Entry(self.root, fg="gray", width=30, font=("Arial", 11))
        self.user.insert(0, "Enter Username")
        self.user.pack(pady=10)

        self.user.bind("<FocusIn>", lambda e: self.clear_placeholder(self.user, "Enter Username"))
        self.user.bind("<FocusOut>", lambda e: self.add_placeholder(self.user, "Enter Username"))
        self.user.bind("<Key>", lambda e: self.set_text_color(self.user))

        self.room = tk.Entry(self.root, fg="gray", width=30, font=("Arial", 11))
        self.room.insert(0, "Enter Room Name")
        self.room.pack(pady=10)

        self.room.bind("<FocusIn>", lambda e: self.clear_placeholder(self.room, "Enter Room Name"))
        self.room.bind("<FocusOut>", lambda e: self.add_placeholder(self.room, "Enter Room Name"))
        self.room.bind("<Key>", lambda e: self.set_text_color(self.room))

        tk.Button(self.root, text="🚀 Connect", bg=ACCENT, fg="white",
                  command=self.connect, width=20, font=("Arial", 11)).pack(pady=15)

    # ---------------- CHAT ----------------
    def build_chat(self):
        self.clear()

        header = tk.Frame(self.root, bg=BG)
        header.pack(fill="x")

        tk.Label(header, text=f"👤 {self.username}", bg=BG, fg="white", font=("Arial", 10, "bold")).pack(side="left", padx=10)
        tk.Label(header, text=f"🏠 {self.roomname}", bg=BG, fg="#58a6ff", font=("Arial", 10, "bold")).pack(side="right", padx=10)

        # Chat display area
        self.chat = tk.Text(self.root, bg=CHAT_BG, fg=FG, font=("Arial", 10))
        self.chat.pack(expand=True, fill="both", padx=5, pady=5)
        self.chat.config(state="disabled")

        # Input area
        input_frame = tk.Frame(self.root, bg=BG)
        input_frame.pack(fill="x", padx=5, pady=5)
        
        self.msg = tk.Entry(input_frame, font=("Arial", 10))
        self.msg.pack(side="left", fill="x", expand=True, padx=(0, 5))
        self.msg.bind("<Return>", lambda e: self.send())
        
        button_frame = tk.Frame(input_frame, bg=BG)
        button_frame.pack(side="right")
        
        tk.Button(button_frame, text="Send", command=self.send, bg=ACCENT, fg="white", width=8).pack(side="left", padx=(0, 5))
        tk.Button(button_frame, text="File", command=self.send_file, bg="#30363d", fg="white", width=8).pack(side="left", padx=(0, 5))
        tk.Button(button_frame, text="Exit", command=self.exit_chat, bg="#da3633", fg="white", width=8).pack(side="left")

    # ---------------- PLACEHOLDER ----------------
    def clear_placeholder(self, entry, placeholder):
        if entry.get() == placeholder:
            entry.delete(0, "end")
            entry.config(fg="black")

    def add_placeholder(self, entry, placeholder):
        if not entry.get():
            entry.insert(0, placeholder)
            entry.config(fg="gray")

    def set_text_color(self, entry):
        entry.config(fg="black")

    # ---------------- UTIL ----------------
    def clear(self):
        for w in self.root.winfo_children():
            w.destroy()

    def send_data(self, data):
        """Send data to server"""
        if self.sock:
            try:
                self.sock.send((json.dumps(data) + "END").encode())
                return True
            except Exception as e:
                print(f"Send error: {e}")
                return False
        return False

    # ---------------- CONNECT ----------------
    def connect(self):
        username = self.user.get().strip()
        room = self.room.get().strip()

        if username in ["", "Enter Username"] or room in ["", "Enter Room Name"]:
            messagebox.showwarning("Warning", "Please enter username and room name")
            return

        self.username = username
        self.roomname = room

        # SSL configuration for self-signed certificate
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE

        try:
            raw_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            raw_sock.settimeout(5)
            
            # Enable TCP keep-alive
            raw_sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
            
            self.sock = ctx.wrap_socket(raw_sock, server_hostname=HOST)
            self.sock.settimeout(30)  # 30 second timeout for recv
            self.sock.connect((HOST, PORT))
            
            # Send join message
            self.send_data({
                "type": "join",
                "username": self.username,
                "room": self.roomname
            })
            
            self.build_chat()
            self.display_system_message(f"Connected to room '{self.roomname}'!")
            
            # Start receive thread
            self.running = True
            threading.Thread(target=self.receive, daemon=True).start()
            
        except Exception as e:
            messagebox.showerror("Connection Error", f"Could not connect: {e}")
            self.sock = None
            return

    # ---------------- RECEIVE ----------------
    def receive(self):
        """Receive messages from server with keep-alive support"""
        buffer = ""
        
        while self.running and self.sock:
            try:
                # Set timeout to check running flag periodically
                self.sock.settimeout(1)
                
                try:
                    chunk = self.sock.recv(4096).decode()
                    if not chunk:
                        print("Server disconnected")
                        break
                except socket.timeout:
                    # Timeout is normal, just continue to check running flag
                    continue
                except Exception as e:
                    print(f"Receive error: {e}")
                    break
                
                buffer += chunk
                
                while "END" in buffer:
                    msg, buffer = buffer.split("END", 1)
                    data = json.loads(msg)
                    
                    # Handle ping messages (keep-alive)
                    if data.get("type") == "ping":
                        # Respond with pong
                        self.send_data({"type": "pong"})
                        continue
                    
                    # Handle system messages
                    if data.get("type") == "system":
                        self.root.after(0, self.display_system_message, data["content"])
                    else:
                        self.root.after(0, self.display, data)
            
            except Exception as e:
                print(f"Receive loop error: {e}")
                break
        
        # Clean up on disconnect
        self.running = False
        self.root.after(0, self.on_disconnect)

    # ---------------- DISPLAY METHODS ----------------
    def display_system_message(self, message):
        """Display system message in chat"""
        try:
            self.chat.config(state="normal")
            self.chat.insert("end", f"🔔 {message}\n")
            self.chat.config(state="disabled")
            self.chat.see("end")
        except:
            pass

    def display(self, data):
        """Display regular messages in chat"""
        try:
            if data["type"] == "message":
                text = f"💬 {data['sender']}: {data['content']}"
                
            elif data["type"] == "file":
                if data["sender"] == self.username:
                    text = f"📤 You sent: {data['filename']}"
                else:
                    # Save received file
                    os.makedirs("downloads", exist_ok=True)
                    fname = os.path.join("downloads", f"recv_{data['filename']}")
                    with open(fname, "wb") as f:
                        f.write(base64.b64decode(data["data"]))
                    text = f"📂 {data['sender']} sent file: {data['filename']} (saved to downloads folder)"
            else:
                return
            
            self.chat.config(state="normal")
            self.chat.insert("end", text + "\n")
            self.chat.config(state="disabled")
            self.chat.see("end")
            
        except Exception as e:
            print(f"Display error: {e}")

    # ---------------- SEND ----------------
    def send(self):
        """Send text message"""
        if not self.msg or not self.sock or not self.running:
            return
            
        msg = self.msg.get().strip()
        if msg:
            if self.send_data({
                "type": "message",
                "room": self.roomname,
                "sender": self.username,
                "content": msg,
                "timestamp": time.time()
            }):
                self.msg.delete(0, "end")
            else:
                messagebox.showerror("Error", "Failed to send message")

    def send_file(self):
        """Send file to server"""
        if not self.sock or not self.running:
            messagebox.showerror("Error", "Not connected to server")
            return
            
        path = filedialog.askopenfilename()
        if not path:
            return

        try:
            file_size = os.path.getsize(path)
            if file_size > 10 * 1024 * 1024:  # 10MB limit
                messagebox.showerror("Error", "File too large (max 10MB)")
                return
                
            with open(path, "rb") as f:
                encoded = base64.b64encode(f.read()).decode()

            if self.send_data({
                "type": "file",
                "room": self.roomname,
                "sender": self.username,
                "filename": os.path.basename(path),
                "data": encoded,
                "timestamp": time.time()
            }):
                self.display_system_message(f"Sending file: {os.path.basename(path)}...")
            else:
                messagebox.showerror("Error", "Failed to send file")
            
        except Exception as e:
            messagebox.showerror("Error", f"Could not send file: {e}")

    # ---------------- EXIT ----------------
    def exit_chat(self):
        """Exit chat and disconnect"""
        if messagebox.askyesno("Exit", "Do you want to exit the chat?"):
            self.running = False
            try:
                if self.sock:
                    self.send_data({"type": "leave"})
                    self.sock.close()
            except:
                pass
            self.sock = None
            self.build_login()
            self.display_system_message = lambda x: None  # Reset display function

    def on_disconnect(self):
        """Handle disconnection from server"""
        self.running = False
        self.sock = None
        messagebox.showinfo("Disconnected", "Disconnected from server")
        self.build_login()

    def on_closing(self):
        """Handle window close event"""
        self.running = False
        try:
            if self.sock:
                self.send_data({"type": "leave"})
                self.sock.close()
        except:
            pass
        self.root.destroy()


if __name__ == "__main__":
    root = tk.Tk()
    app = ChatApp(root)
    root.mainloop()