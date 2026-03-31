import socket
import threading
import time
import json
import uuid
from dataclasses import dataclass
from typing import Dict, Optional
import logging
from enum import Enum

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levellevel)s - %(message)s')

class ServerState(Enum):
    DISCOVERING = "discovering"      # Server sucht nach anderen Servern
    INQUIRING = "inquiring"         # Server fragt nach existierendem Leader
    ELECTION = "election"           # Server ist in Wahlphase
    NORMAL = "normal"               # Normaler Betrieb (Leader existiert)
    LEADER = "leader"               # Server ist Leader

@dataclass
class ServerInfo:
    host: str
    port: int
    server_id: str
    unique_id: str
    last_seen: float
    is_leader: bool = False

class ElectionMessage:
    def __init__(self, server_id: str, unique_id: str, proposed_leader_id: Optional[str] = None, 
                 proposed_leader_unique_id: Optional[str] = None):
        self.server_id = server_id
        self.unique_id = unique_id
        self.proposed_leader_id = proposed_leader_id
        self.proposed_leader_unique_id = proposed_leader_unique_id

class DiscoverableServer:
    def __init__(self, host: str, port: int, server_id: str, broadcast_port: int = 5000):
        self.host = host
        self.port = port
        self.server_id = server_id
        self.unique_id = str(uuid.uuid4())  # Eindeutige ID für jeden Server
        self.broadcast_port = broadcast_port
        self.logger = logging.getLogger(f"Server-{server_id}")
        
        self.state = ServerState.DISCOVERING
        self.known_servers: Dict[str, ServerInfo] = {}
        self.leader_id: Optional[str] = None
        self.ring_successor: Optional[str] = None
        self.election_message: Optional[ElectionMessage] = None
        self.election_timeout = 10  # Timeout für Wahlen in Sekunden
        self.last_election_start = 0
        
        # TCP Server-Socket für direkte Kommunikation
        self.tcp_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.tcp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.tcp_socket.bind((host, port))
        self.tcp_socket.listen(5)
        
        # UDP Socket für Broadcast
        self.udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.udp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.udp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
        self.udp_socket.bind(('', broadcast_port))
        
        # Threads starten
        self.running = True
        self.threads = [
            threading.Thread(target=self.accept_tcp_connections),
            threading.Thread(target=self.listen_for_broadcasts),
            threading.Thread(target=self.send_broadcasts),
            threading.Thread(target=self.monitor_servers),
            threading.Thread(target=self.manage_state)
        ]
        
        self.logger.info(f"Server gestartet auf {host}:{port} mit ID {self.unique_id}")

    def start(self):
        for thread in self.threads:
            thread.start()

    def accept_tcp_connections(self):
        """Akzeptiert eingehende TCP-Verbindungen"""
        while self.running:
            try:
                client_socket, address = self.tcp_socket.accept()
                threading.Thread(target=self.handle_tcp_connection, args=(client_socket,)).start()
            except socket.error:
                if self.running:
                    self.logger.error("Fehler beim Akzeptieren von TCP-Verbindungen")

    def stop(self):
        self.running = False
        self.tcp_socket.close()
        self.udp_socket.close()
        for thread in self.threads:
            thread.join()
        self.logger.info("Server gestoppt")

    def send_broadcasts(self):
        """Sendet regelmäßig Broadcast-Nachrichten"""
        while self.running:
            try:
                announcement = {
                    "type": "discovery",
                    "host": self.host,
                    "port": self.port,
                    "server_id": self.server_id,
                    "unique_id": self.unique_id,
                    "is_leader": self.state == ServerState.LEADER
                }
                message = json.dumps(announcement).encode()
                self.udp_socket.sendto(message, ('<broadcast>', self.broadcast_port))
                time.sleep(5)
            except Exception as e:
                self.logger.error(f"Fehler beim Broadcasting: {e}")
                time.sleep(1)

    def listen_for_broadcasts(self):
        """Empfängt Broadcast-Nachrichten"""
        while self.running:
            try:
                data, addr = self.udp_socket.recvfrom(1024)
                message = json.loads(data.decode())
                
                if message["type"] == "discovery" and message["server_id"] != self.server_id:
                    server_info = ServerInfo(
                        host=message["host"],
                        port=message["port"],
                        server_id=message["server_id"],
                        unique_id=message["unique_id"],
                        last_seen=time.time(),
                        is_leader=message["is_leader"]
                    )
                    
                    if message["server_id"] not in self.known_servers:
                        self.known_servers[message["server_id"]] = server_info
                        self.logger.info(f"Neuer Server entdeckt: {message['server_id']} ({message['unique_id']})")
                        self.establish_tcp_connection(server_info)
                    else:
                        self.known_servers[message["server_id"]].last_seen = time.time()
                        self.known_servers[message["server_id"]].is_leader = message["is_leader"]
                        
            except Exception as e:
                if self.running:
                    self.logger.error(f"Fehler beim Empfangen von Broadcasts: {e}")

    def establish_tcp_connection(self, server_info: ServerInfo):
        """TCP-Verbindung zu neuem Server aufbauen"""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(2)
                s.connect((server_info.host, server_info.port))
                handshake = {
                    "type": "handshake",
                    "host": self.host,
                    "port": self.port,
                    "server_id": self.server_id,
                    "unique_id": self.unique_id,
                    "state": self.state.value
                }
                s.send(json.dumps(handshake).encode())
                response = json.loads(s.recv(1024).decode())
                if response["type"] == "handshake_response":
                    self.logger.info(f"Handshake erfolgreich mit {server_info.server_id}")
        except Exception as e:
            self.logger.error(f"Fehler beim TCP-Handshake mit {server_info.server_id}: {e}")

    def send_message_to_server(self, server_info: ServerInfo, message: dict) -> Optional[dict]:
        """Sendet eine Nachricht an einen spezifischen Server und wartet auf Antwort"""
        try:
            with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
                s.settimeout(2)
                s.connect((server_info.host, server_info.port))
                s.send(json.dumps(message).encode())
                response = json.loads(s.recv(1024).decode())
                return response
        except Exception as e:
            self.logger.error(f"Fehler beim Senden der Nachricht an {server_info.server_id}: {e}")
            return None

    def handle_tcp_connection(self, client_socket: socket.socket):
        """Verarbeitet TCP-Verbindungen"""
        try:
            data = client_socket.recv(1024).decode()
            message = json.loads(data)
            
            if message["type"] == "handshake":
                response = {
                    "type": "handshake_response",
                    "status": "accepted",
                    "server_id": self.server_id,
                    "state": self.state.value
                }
                
            elif message["type"] == "leader_inquiry":
                response = {
                    "type": "leader_response",
                    "has_leader": self.leader_id is not None,
                    "leader_id": self.leader_id
                }
                
            elif message["type"] == "election":
                response = self.handle_election_message(message)
                
            elif message["type"] == "leader_announcement":
                self.leader_id = message["leader_id"]
                self.state = ServerState.NORMAL
                response = {
                    "type": "leader_confirmation",
                    "status": "accepted",
                    "server_id": self.server_id
                }
                
            else:
                response = {"type": "error", "message": "Unknown message type"}
                
            client_socket.send(json.dumps(response).encode())
            
        except Exception as e:
            self.logger.error(f"Fehler bei der TCP-Verbindungsverarbeitung: {e}")
        finally:
            client_socket.close()

    def handle_election_message(self, message: dict) -> dict:
        """Verarbeitet Wahlnachrichten"""
        election_msg = message["election_message"]
        
        # Wenn die Nachricht zurück zum Initiator kommt
        if self.server_id in election_msg["participants"]:
            # Wahl ist abgeschlossen
            proposed_leader_id = election_msg["proposed_leader_id"]
            self.leader_id = proposed_leader_id
            self.state = ServerState.NORMAL if proposed_leader_id != self.server_id else ServerState.LEADER
            self.announce_leader(proposed_leader_id)
            return {"type": "election_complete"}
            
        # Eigene ID mit bisherigem Leader-Vorschlag vergleichen
        if (not election_msg["proposed_leader_unique_id"] or 
            self.unique_id > election_msg["proposed_leader_unique_id"]):
            election_msg["proposed_leader_id"] = self.server_id
            election_msg["proposed_leader_unique_id"] = self.unique_id
            
        # Server zur Teilnehmerliste hinzufügen
        election_msg["participants"].append(self.server_id)
        
        # An nächsten Server im Ring weiterleiten
        if self.ring_successor:
            self.forward_election_message(election_msg)
            
        return {"type": "election_processed"}

    def forward_election_message(self, election_msg: dict):
        """Leitet Wahlnachricht an nächsten Server im Ring weiter"""
        if self.ring_successor and self.ring_successor in self.known_servers:
            message = {
                "type": "election",
                "election_message": election_msg
            }
            self.send_message_to_server(self.known_servers[self.ring_successor], message)

    def announce_leader(self, leader_id: str):
        """Verkündet den neuen Leader an alle bekannten Server"""
        announcement = {
            "type": "leader_announcement",
            "leader_id": leader_id
        }
        for server_id, server_info in self.known_servers.items():
            self.send_message_to_server(server_info, announcement)

    def manage_state(self):
        """Verwaltet den Serverzustand und initiiert Aktionen"""
        while self.running:
            current_time = time.time()
            
            if self.state == ServerState.DISCOVERING and len(self.known_servers) > 0:
                # Nach Discovery-Phase: Nachfragen nach existierendem Leader
                self.state = ServerState.INQUIRING
                self.inquire_leader()
                
            elif (self.state == ServerState.INQUIRING and 
                  current_time - self.last_election_start > self.election_timeout):
                # Wenn kein Leader gefunden wurde: Wahl starten
                self.start_election()
                
            time.sleep(1)

    def inquire_leader(self):
        """Fragt alle bekannten Server nach existierendem Leader"""
        self.logger.info("Frage nach existierendem Leader...")
        for server_id, server_info in self.known_servers.items():
            response = self.send_message_to_server(server_info, {
                "type": "leader_inquiry"
            })
            if response and response["has_leader"]:
                self.leader_id = response["leader_id"]
                self.state = ServerState.NORMAL
                return

    def start_election(self):
        """Startet einen neuen Wahlvorgang"""
        if not self.known_servers:
            self.state = ServerState.LEADER
            self.leader_id = self.server_id
            return

        self.logger.info("Starte Wahlvorgang...")
        self.state = ServerState.ELECTION
        self.last_election_start = time.time()
        
        # Ring bilden
        server_ids = sorted(list(self.known_servers.keys()) + [self.server_id])
        current_index = server_ids.index(self.server_id)
        self.ring_successor = server_ids[(current_index + 1) % len(server_ids)]
        
        # Wahlnachricht erstellen und an Nachfolger senden
        election_msg = ElectionMessage(
            server_id=self.server_id,
            unique_id=self.unique_id,
            proposed_leader_id=self.server_id,
            proposed_leader_unique_id=self.unique_id
        )
        
        if self.ring_successor in self.known_servers:
            self.forward_election_message(vars(election_msg))

    def monitor_servers(self):
        """Überwacht bekannte Server"""
        while self.running:
            try:
                current_time = time.time()
                servers_to_remove = set()
                
                for server_id, info in self.known_servers.items():
                    if current_time - info.last_seen > 15:
                        self.logger.warning(f"Server {server_id} nicht mehr erreichbar")
                        servers_to_remove.add(server_id)
                        
                        # Wenn der Leader ausfällt, neue Wahl starten
                        if server_id == self.leader_id:
                            self.leader_id = None
                            self.state = ServerState.INQUIRING
                
                for server_id in servers_to_remove:
                    del self.known_servers[server_id]
                    self.logger.info(f"Server {server_id} wurde entfernt")
                
                time.sleep(5)
            
            except Exception as e:
                self.logger.error(f"Fehler beim Server-Monitoring: {e}")