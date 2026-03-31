from server import DiscoverableServer
import time

# Erste Server-Instanz
server1 = DiscoverableServer("localhost", 8000, "server1", broadcast_port=5000)
server1.start()

# Zweite Server-Instanz
server2 = DiscoverableServer("localhost", 8001, "server2", broadcast_port=5000)
server2.start()

# Dritte Server-Instanz
server3 = DiscoverableServer("localhost", 8002, "server3", broadcast_port=5000)
server3.start()

try:
    # Server laufen lassen
    while True:
        time.sleep(1)
except KeyboardInterrupt:
    # Alle Server ordnungsgemäß beenden
    server1.stop()
    server2.stop()
    server3.stop()