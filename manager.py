import socket
import sys
import random

class DHTManager:
    def __init__(self, port):
        self.port = port
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind(('0.0.0.0', self.port))
        
        # State information base
        self.registered_peers = {}  # Format: name -> (ip, m_port, p_port, state)
        self.dht_leader = None
        self.dht_size = 0
        self.dht_ready = False

    def run(self):
        print(f"Manager listening on UDP port {self.port}...")
        while True:
            data, addr = self.sock.recvfrom(4096)
            message = data.decode('utf-8').strip()
            parts = message.split('|')
            command = parts[0].upper()

            if command == "REGISTER":
                if len(parts) != 5: continue
                _, name, ip, m_port, p_port = parts
                
                if name in self.registered_peers:
                    self.sock.sendto(b"FAILURE", addr)
                else:
                    self.registered_peers[name] = (ip, int(m_port), int(p_port), "Free")
                    self.sock.sendto(b"SUCCESS", addr)
                    print(f"[REGISTER] Added {name} at {ip}:{m_port}")

            elif command == "SETUP_DHT":
                if len(parts) != 4: continue
                _, name, n_str, yyyy = parts
                n = int(n_str)

                if name not in self.registered_peers or n < 3 or len(self.registered_peers) < n or self.dht_leader is not None:
                    self.sock.sendto(b"FAILURE", addr)
                    continue

                self.dht_leader = name
                self.dht_size = n
                free_peers = [p for p, info in self.registered_peers.items() if info[3] == "Free" and p != name]
                selected_names = [name] + random.sample(free_peers, n - 1)
                
                response_tuples = []
                for p_name in selected_names:
                    ip, m_port, p_port, _ = self.registered_peers[p_name]
                    new_state = "Leader" if p_name == name else "InDHT"
                    self.registered_peers[p_name] = (ip, m_port, p_port, new_state)
                    response_tuples.append(f"{p_name},{ip},{p_port}")
                
                payload = ";".join(response_tuples)
                response = f"SUCCESS|{payload}".encode('utf-8')
                self.sock.sendto(response, addr)
                print(f"[SETUP_DHT] Initiated by {name}. Ring: {selected_names}")

            elif command == "DHT_COMPLETE":
                if len(parts) != 2: continue
                _, name = parts
                if name != self.dht_leader:
                    self.sock.sendto(b"FAILURE", addr)
                else:
                    self.dht_ready = True
                    self.sock.sendto(b"SUCCESS", addr)
                    print(f"[DHT_COMPLETE] Setup finished by leader {name}.")

            elif command == "QUERY_DHT":
                if len(parts) != 2: continue
                _, name = parts
                
                if not self.dht_ready or name not in self.registered_peers or self.registered_peers[name][3] != "Free":
                    self.sock.sendto(b"FAILURE", addr)
                    continue
                    
                dht_peers = [p for p, info in self.registered_peers.items() if info[3] in ["InDHT", "Leader"]]
                random_peer = random.choice(dht_peers)
                ip, _, p_port, _ = self.registered_peers[random_peer]
                
                response = f"SUCCESS|{random_peer},{ip},{p_port}".encode('utf-8')
                self.sock.sendto(response, addr)
                print(f"[QUERY_DHT] Directed {name} to query {random_peer}")

            elif command == "LEAVE_DHT":
                if len(parts) != 2: continue
                _, name = parts
                
                if name not in self.registered_peers or self.registered_peers[name][3] not in ["InDHT", "Leader"] or not self.dht_ready:
                    self.sock.sendto(b"FAILURE", addr)
                else:
                    self.sock.sendto(b"SUCCESS", addr)
                    print(f"[LEAVE_DHT] {name} initiating leave sequence.")

            elif command == "JOIN_DHT":
                if len(parts) != 2: continue
                _, name = parts
                
                if name not in self.registered_peers or self.registered_peers[name][3] != "Free" or not self.dht_ready:
                    self.sock.sendto(b"FAILURE", addr)
                else:
                    leader_ip, _, leader_pport, _ = self.registered_peers[self.dht_leader]
                    payload = f"{self.dht_leader},{leader_ip},{leader_pport}"
                    self.sock.sendto(f"SUCCESS|JOIN|{payload}".encode(), addr)
                    print(f"[JOIN_DHT] {name} initiating join sequence.")

            elif command == "DHT_REBUILT":
                if len(parts) != 3: continue
                _, peer_name, new_leader_name = parts
                
                if peer_name in self.registered_peers:
                    ip, m_port, p_port, state = self.registered_peers[peer_name]
                    if state == "Free":
                        # State was Free, so this must be a join command
                        self.registered_peers[peer_name] = (ip, m_port, p_port, "InDHT")
                        self.dht_size += 1
                        print(f"[DHT_REBUILT] {peer_name} joined. Leader: {new_leader_name}. Size: {self.dht_size}")
                    else:
                        # State was InDHT/Leader, so this must be a leave command
                        self.registered_peers[peer_name] = (ip, m_port, p_port, "Free")
                        self.dht_size -= 1
                        print(f"[DHT_REBUILT] {peer_name} left. Leader: {new_leader_name}. Size: {self.dht_size}")
                
                self.dht_leader = new_leader_name
                if new_leader_name in self.registered_peers:
                    lip, lm_port, lp_port, _ = self.registered_peers[new_leader_name]
                    self.registered_peers[new_leader_name] = (lip, lm_port, lp_port, "Leader")
                    
                self.dht_ready = True
                self.sock.sendto(b"SUCCESS", addr)

            elif command == "TEARDOWN_DHT":
                if len(parts) != 2: continue
                _, name = parts
                if name != self.dht_leader:
                    self.sock.sendto(b"FAILURE", addr)
                else:
                    self.sock.sendto(b"SUCCESS|TEARDOWN_DHT", addr)
                    print(f"[TEARDOWN_DHT] Initiated by {name}.")

            elif command == "TEARDOWN_COMPLETE":
                if len(parts) != 2: continue
                _, name = parts
                if name != self.dht_leader:
                    self.sock.sendto(b"FAILURE", addr)
                else:
                    for p in self.registered_peers:
                        if self.registered_peers[p][3] in ["InDHT", "Leader"]:
                            ip, m_port, p_port, _ = self.registered_peers[p]
                            self.registered_peers[p] = (ip, m_port, p_port, "Free")
                    self.dht_ready = False
                    self.dht_leader = None
                    self.dht_size = 0
                    self.sock.sendto(b"SUCCESS", addr)
                    print(f"[TEARDOWN_COMPLETE] DHT destroyed by {name}.")

            elif command == "DEREGISTER":
                if len(parts) != 2: continue
                _, name = parts
                if name not in self.registered_peers or self.registered_peers[name][3] != "Free":
                    self.sock.sendto(b"FAILURE", addr)
                else:
                    del self.registered_peers[name]
                    self.sock.sendto(b"SUCCESS|DEREGISTER", addr)
                    print(f"[DEREGISTER] {name} deregistered.")

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python3 manager.py <port>")
        sys.exit(1)
    
    port_num = int(sys.argv[1])
    manager = DHTManager(port_num)
    manager.run()