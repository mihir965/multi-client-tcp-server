# save as tests/reconnect_parallel.py
import socket
import threading
import time
HOST, PORT = "127.0.0.1", 8080
N = 300


def one():
    try:
        s = socket.create_connection((HOST, PORT), timeout=1)
        try:
            s.recv(1)
        except:
            pass
        s.close()
    except Exception as e:
        pass


threads = [threading.Thread(target=one) for _ in range(N)]
[t.start() for t in threads]
[t.join() for t in threads]
