import socket
import time
HOST, PORT = "127.0.0.1", 8080
for i in range(600):
    try:
        s = socket.create_connection((HOST, PORT), timeout=1)
        try:
            s.recv(1)
        except:
            pass
        s.close()
    except Exception as e:
        print("connect error", e)
    time.sleep(0.005)
