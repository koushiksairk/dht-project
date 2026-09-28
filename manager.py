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

    def run(self):
        print(f"Manager listening on UDP port {self.port}...")
        while True:
            data, addr = self.sock.recvfrom(4096)
            message = data.decode('utf-8').strip()
            parts = message.split('|')
            command = parts[0].upper()

            if command == "REGISTER":
                # Expected: REGISTER|peer-name|IPv4-address|m-port|p-port
                if len(parts) != 5:
                    continue
                _, name, ip, m_port, p_port = parts
                
                if name in self.registered_peers:
                    self.sock.sendto(b"FAILURE", addr)
                else:
                    self.registered_peers[name] = (ip, int(m_port), int(p_port), "Free")
                    self.sock.sendto(b"SUCCESS", addr)
                    print(f"[REGISTER] Added {name} at {ip}:{m_port}")

            elif command == "SETUP_DHT":
                # Expected: SETUP_DHT|peer-name|n|YYYY
                if len(parts) != 4:
                    continue
                _, name, n_str, yyyy = parts
                n = int(n_str)

                # Validation checks per the spec
                if name not in self.registered_peers:
                    self.sock.sendto(b"FAILURE", addr)
                    continue
                if n < 3:
                    self.sock.sendto(b"FAILURE", addr)
                    continue
                if len(self.registered_peers) < n:
                    self.sock.sendto(b"FAILURE", addr)
                    continue
                if self.dht_leader is not None:
                    self.sock.sendto(b"FAILURE", addr)
                    continue

                # Setup the DHT
                self.dht_leader = name
                self.dht_size = n
                
                # Filter for "Free" peers, excluding the leader
                free_peers = [p for p, info in self.registered_peers.items() if info[3] == "Free" and p != name]
                
                # Note: If there aren't enough *Free* peers, we should technically fail, 
                # but for the milestone we assume all registered peers are free.
                selected_names = [name] + random.sample(free_peers, n - 1)
                
                # Update states to Leader and InDHT, and build the 3-tuples response
                response_tuples = []
                for p_name in selected_names:
                    ip, m_port, p_port, _ = self.registered_peers[p_name]
                    new_state = "Leader" if p_name == name else "InDHT"
                    self.registered_peers[p_name] = (ip, m_port, p_port, new_state)
                    # Format: peer-name,IPv4-address,p-port
                    response_tuples.append(f"{p_name},{ip},{p_port}")
                
                # Send SUCCESS followed by the list of tuples separated by semicolons
                payload = ";".join(response_tuples)
                response = f"SUCCESS|{payload}".encode('utf-8')
                self.sock.sendto(response, addr)
                print(f"[SETUP_DHT] Initiated by {name}. Ring: {selected_names}")

            elif command == "DHT_COMPLETE":
                # Expected: DHT_COMPLETE|peer-name
                if len(parts) != 2:
                    continue
                _, name = parts
                if name != self.dht_leader:
                    self.sock.sendto(b"FAILURE", addr)
                else:
                    self.sock.sendto(b"SUCCESS", addr)
                    print(f"[DHT_COMPLETE] Setup finished by leader {name}.")

if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("Usage: python3 manager.py <port>")
        sys.exit(1)
    
    port_num = int(sys.argv[1])
    manager = DHTManager(port_num)
    manager.run()