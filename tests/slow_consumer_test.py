# We are creating a test for slow consumer, ie, when a client does not read, this should not cause the other clients to disconnect and the server must stay responsive

import socket
s = socket.create_connection(('127.0.0.1', 8080))
s.settimeout(1)

# consume the initial '*' ack
try:
    s.recv(1)
except Exception:
    pass

payload = b"x"*1024
for i in range(5000):
    s.sendall(b'^'+payload+b'$')

# half close write side, then drain until EOF
s.shutdown(socket.SHUT_WR)
try:
    while s.recv(4096):
        pass
except Exception:
    pass
s.close()
