import socket
import threading

def worker(i):
    s = socket.socket()
    s.connect(("127.0.0.1", 6379))

    for j in range(100):
        cmd = f"SET key{i}_{j} {j}\n"
        s.send(cmd.encode())
        s.recv(1024)

    s.close()

threads = []

for i in range(50):  # 50个并发客户端
    t = threading.Thread(target=worker, args=(i,))
    t.start()
    threads.append(t)

for t in threads:
    t.join()

print("done")