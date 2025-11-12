# lab4/send_iot.py
import socket
import json
import random
import time
from datetime import datetime

# ---------------------------------------------------------
# 1) Paramètres du serveur
# ---------------------------------------------------------
HOST = "127.0.0.1"
PORT = 9999

# ---------------------------------------------------------
# 2) Connexion socket vers Spark
# ---------------------------------------------------------
server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server.bind((HOST, PORT))
server.listen(1)

print(f"Producer prêt sur {HOST}:{PORT} (attend une connexion Spark)...")
conn, addr = server.accept()
print(f"✅ Spark connecté depuis {addr}\n")

# ---------------------------------------------------------
# 3) Simulation de données IoT
# ---------------------------------------------------------
equipments = ["Pump", "Compressor", "Turbine"]
locations = ["Paris", "Lyon", "Marseille", "Chicago", "Atlanta"]

try:
    while True:
        data = {
            "sensor_id": f"S{random.randint(1000, 9999)}",
            "equipment": random.choice(equipments),
            "location": random.choice(locations),
            "temp": round(random.uniform(50, 100), 2),
            "vibration": round(random.uniform(0.5, 3.0), 2),
            "timestamp": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S")
        }

        json_data = json.dumps(data)
        conn.sendall((json_data + "\n").encode("utf-8"))  # ← Envoi ligne JSON

        print(f"📤 envoyé : {json_data}")
        time.sleep(1)  # envoie une ligne toutes les secondes

except KeyboardInterrupt:
    print("\n🛑 Arrêt du producteur.")
    conn.close()
    server.close()
