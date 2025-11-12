# lab4/socket_feeder.py
import socket, time, json
from datetime import datetime, timedelta

HOST, PORT = "127.0.0.1", 9999
s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
s.bind((HOST, PORT))
s.listen(1)
print(f"Socket en écoute sur {HOST}:{PORT}… (Ctrl+C pour arrêter)")
conn, addr = s.accept()
print("Client connecté :", addr)

t = datetime(2025,10,11,9,0,0)
i = 0
try:
    while True:
        payload = {
            "timestamp": (t + timedelta(seconds=i)).strftime("%Y-%m-%d %H:%M:%S"),
            "equipment_id": f"EQ{1 + (i % 5):02d}",
            "sensor_id": f"S{1000 + (i % 20)}",
            "vibration": 55 + (i % 30),   # varie
            "temperature": 95 + (i % 25), # varie
            "pressure": 101.3,
            "status_code": "OK"
        }
        line = json.dumps(payload) + "\n"
        conn.sendall(line.encode("utf-8"))
        time.sleep(0.05)
        i += 1
except KeyboardInterrupt:
    conn.close()
    s.close()
