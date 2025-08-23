# frag_test.py (graceful)
import socket
import time
s = socket.create_connection(('127.0.0.1', 8080))
s.settimeout(1)

# consume initial '*' ack if your server sends it
try:
    s.recv(1)
except Exception:
    pass

msg = "^hello fragmented world$"
for ch in msg:
    s.send(ch.encode())
    time.sleep(0.01)

# half-close write side, then drain until EOF
s.shutdown(socket.SHUT_WR)
try:
    while s.recv(4096):
        pass
except Exception:
    pass
s.close()
