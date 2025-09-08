#!/usr/bin/env python3
"""
Python Socket Chat — server & client in one script

Usage examples:
  # Start a server on port 5050 listening on all interfaces
  python chat.py --server --host 0.0.0.0 --port 5050

  # Connect as a client
  python chat.py --client --host <server-public-ip> --port 5050 --nick alice

Notes:
- This is a minimal plaintext chat. Use on trusted networks or put behind TLS (e.g., stunnel) for security.
- To be reachable worldwide, run the server on a cloud VM or forward the port on your router and allow it in the firewall.
"""

import argparse
import socket
import threading
import time
import sys
import random
import string

# ----------------------------
# Shared helpers
# ----------------------------

def safe_print(*args, **kwargs):
    """Thread-safe print to stdout."""
    with print_lock:
        print(*args, **kwargs)

print_lock = threading.Lock()

ENCODING = "utf-8"
BUFFER = 4096
WELCOME = "Welcome to PyChat! Type /help for commands."

# ----------------------------
# Server implementation
# ----------------------------

class ChatServer:
    def __init__(self, host: str, port: int, backlog: int = 100):
        self.host = host
        self.port = port
        self.backlog = backlog
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        # Allow quick restart
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.clients = {}  # conn -> {"addr": (host, port), "nick": str}
        self.clients_lock = threading.Lock()
        self.running = threading.Event()
        self.running.set()

    def start(self):
        self.sock.bind((self.host, self.port))
        self.sock.listen(self.backlog)
        safe_print(f"[SERVER] Listening on {self.host}:{self.port}")
        threading.Thread(target=self.accept_loop, daemon=True).start()
        try:
            while self.running.is_set():
                time.sleep(0.5)
        except KeyboardInterrupt:
            safe_print("\n[SERVER] Shutting down...")
        finally:
            self.shutdown()

    def accept_loop(self):
        while self.running.is_set():
            try:
                conn, addr = self.sock.accept()
                conn.settimeout(300)
                threading.Thread(target=self.handle_client, args=(conn, addr), daemon=True).start()
            except OSError:
                break
            except Exception as e:
                safe_print(f"[SERVER] Accept error: {e}")

    def handle_client(self, conn: socket.socket, addr):
        nick = None
        try:
            conn.sendall((WELCOME + "\nEnter your nickname with /nick <name> or chat to auto-assign.\n").encode(ENCODING))
            # First message may be /nick
            initial = self.recv_line(conn)
            if initial and initial.startswith("/nick "):
                nick = self.sanitize_nick(initial.split(" ", 1)[1])
            else:
                nick = self.generate_nick()
                if initial:
                    # Treat as chat message after assigning nick
                    self.send_system(conn, f"Your nickname is {nick}")
                    self.register_client(conn, addr, nick)
                    self.broadcast(f"* {nick} joined *", exclude=conn)
                    self.broadcast(f"{nick}: {initial}")
                else:
                    self.register_client(conn, addr, nick)
                    self.broadcast(f"* {nick} joined *", exclude=conn)
            if not self.is_registered(conn):
                self.register_client(conn, addr, nick)
                self.broadcast(f"* {nick} joined *", exclude=conn)

            self.send_system(conn, f"Connected to server at {self.host}:{self.port}")
            self.send_system(conn, "Commands: /help, /nick <name>, /list, /me <action>, /quit")

            while self.running.is_set():
                line = self.recv_line(conn)
                if not line:
                    break
                if line.startswith("/"):
                    if not self.process_command(conn, line):
                        break
                else:
                    self.broadcast(f"{nick}: {line}")
        except (ConnectionResetError, ConnectionAbortedError, TimeoutError):
            pass
        except Exception as e:
            safe_print(f"[SERVER] Error with {addr}: {e}")
        finally:
            self.remove_client(conn)
            if nick:
                self.broadcast(f"* {nick} left *")
            try:
                conn.close()
            except Exception:
                pass

    def recv_line(self, conn: socket.socket) -> str:
        data = b""
        while True:
            chunk = conn.recv(BUFFER)
            if not chunk:
                return ""
            data += chunk
            if b"\n" in chunk:
                break
        return data.decode(ENCODING, errors="ignore").strip()

    def process_command(self, conn, line: str) -> bool:
        parts = line.strip().split(" ", 1)
        cmd = parts[0].lower()
        arg = parts[1] if len(parts) > 1 else ""
        nick = self.clients.get(conn, {}).get("nick", "?")
        if cmd == "/help":
            self.send_system(conn, "Commands: /help, /nick <name>, /list, /me <action>, /quit")
        elif cmd == "/nick":
            new = self.sanitize_nick(arg) or self.generate_nick()
            old = nick
            self.clients[conn]["nick"] = new
            self.send_system(conn, f"Nickname set to {new}")
            self.broadcast(f"* {old} is now known as {new} *")
        elif cmd == "/list":
            with self.clients_lock:
                names = ", ".join(sorted(info["nick"] for info in self.clients.values()))
            self.send_system(conn, f"Online: {names}")
        elif cmd == "/me":
            action = arg.strip() or "does something mysterious"
            self.broadcast(f"* {nick} {action} *")
        elif cmd == "/quit":
            self.send_system(conn, "Goodbye!")
            return False
        else:
            self.send_system(conn, f"Unknown command: {cmd}. Try /help")
        return True

    def send_system(self, conn, msg: str):
        try:
            conn.sendall((f"[system] {msg}\n").encode(ENCODING))
        except Exception:
            pass

    def broadcast(self, msg: str, exclude: socket.socket | None = None):
        with self.clients_lock:
            targets = [c for c in self.clients.keys() if c is not exclude]
        payload = (msg + "\n").encode(ENCODING)
        for c in targets:
            try:
                c.sendall(payload)
            except Exception:
                # Drop dead connections
                self.remove_client(c)

    def register_client(self, conn, addr, nick):
        with self.clients_lock:
            self.clients[conn] = {"addr": addr, "nick": nick}
        safe_print(f"[SERVER] {addr} connected as {nick}")

    def is_registered(self, conn) -> bool:
        with self.clients_lock:
            return conn in self.clients

    def remove_client(self, conn):
        with self.clients_lock:
            info = self.clients.pop(conn, None)
        if info:
            safe_print(f"[SERVER] {info['addr']} ({info['nick']}) disconnected")

    @staticmethod
    def sanitize_nick(nick: str) -> str:
        nick = nick.strip()[:20]
        allowed = string.ascii_letters + string.digits + "_-"
        nick = ''.join(ch for ch in nick if ch in allowed)
        return nick or ""

    @staticmethod
    def generate_nick() -> str:
        animals = ["Falcon", "Otter", "Lynx", "Panda", "Fox", "Wolf", "Hawk", "Swan", "Koala", "Raven"]
        return random.choice([f"{adjective}{random.randint(10,99)}{random.choice(animals)}" for adjective in ["Cool", "Quick", "Calm", "Bold", "Merry", "Neon", "Chill", "Lucky"]])

    def shutdown(self):
        self.running.clear()
        try:
            self.sock.close()
        except Exception:
            pass
        with self.clients_lock:
            for c in list(self.clients.keys()):
                try:
                    c.shutdown(socket.SHUT_RDWR)
                    c.close()
                except Exception:
                    pass
            self.clients.clear()

# ----------------------------
# Client implementation
# ----------------------------

class ChatClient:
    def __init__(self, host: str, port: int, nick: str | None):
        self.host = host
        self.port = port
        self.nick = nick
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.alive = threading.Event()
        self.alive.set()

    def start(self):
        try:
            self.sock.connect((self.host, self.port))
        except Exception as e:
            safe_print(f"[CLIENT] Could not connect to {self.host}:{self.port} — {e}")
            return
        recv_thread = threading.Thread(target=self.recv_loop, daemon=True)
        recv_thread.start()

        if self.nick:
            self.send_line(f"/nick {self.nick}")

        safe_print("[CLIENT] Connected. Type messages and press Enter. Use /help for commands. Ctrl+C to quit.")
        try:
            while self.alive.is_set():
                line = sys.stdin.readline()
                if not line:
                    break
                line = line.rstrip("\n")
                if not line:
                    continue
                self.send_line(line)
                if line.strip().lower() == "/quit":
                    break
        except KeyboardInterrupt:
            pass
        finally:
            self.alive.clear()
            try:
                self.sock.shutdown(socket.SHUT_RDWR)
            except Exception:
                pass
            self.sock.close()
            safe_print("[CLIENT] Disconnected.")

    def send_line(self, msg: str):
        try:
            self.sock.sendall((msg + "\n").encode(ENCODING))
        except Exception:
            self.alive.clear()

    def recv_loop(self):
        try:
            while self.alive.is_set():
                data = self.sock.recv(BUFFER)
                if not data:
                    break
                text = data.decode(ENCODING, errors="ignore")
                # print as-is (server sends single-line messages with \n)
                safe_print(text, end="")
        except Exception:
            pass
        finally:
            self.alive.clear()

# ----------------------------
# Entrypoint
# ----------------------------

def main():
    parser = argparse.ArgumentParser(description="Minimal Python socket chat (server & client)")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--server", action="store_true", help="Run in server mode")
    mode.add_argument("--client", action="store_true", help="Run in client mode")
    parser.add_argument("--host", default="127.0.0.1", help="Host/IP to bind or connect to (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=5050, help="TCP port (default: 5050)")
    parser.add_argument("--nick", help="Nickname (client mode)")
    args = parser.parse_args()

    if args.server:
        ChatServer(args.host, args.port).start()
    else:
        ChatClient(args.host, args.port, args.nick).start()

if __name__ == "__main__":
    main()
