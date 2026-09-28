import sys
import socket
import select
import csv
import time

def get_table_size(l):
    """Returns the first prime number larger than 2 * l"""
    s = 2 * l + 1
    while True:
        is_prime = True
        for i in range(2, int(s**0.5) + 1):
            if s % i == 0:
                is_prime = False
                break
        if is_prime:
            return s
        s += 1

class Peer:
    def __init__(self, manager_ip, manager_port):
        self.manager_ip = manager_ip
        self.manager_port = manager_port
        
        # Sockets
        self.m_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.p_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        
        # Peer state
        self.name = ""
        self.ip = ""
        self.m_port = 0
        self.p_port = 0
        
        # DHT state
        self.id = -1
        self.ring_size = 0
        self.right_neighbor_ip = ""
        self.right_neighbor_p_port = 0
        self.local_table = {}  # pos -> record

    def run(self):
        print("Peer started. Available commands:")
        print("  register <name> <ip> <m-port> <p-port>")
        print("  setup-dht <name> <n> <YYYY>")
        
        sockets_list = [sys.stdin, self.m_sock, self.p_sock]
        
        while True:
            read_sockets, _, _ = select.select(sockets_list, [], [])
            
            for notified_socket in read_sockets:
                # 1. Handle Keyboard Input
                if notified_socket == sys.stdin:
                    command_line = sys.stdin.readline().strip()
                    if not command_line: continue
                    parts = command_line.split()
                    cmd = parts[0].lower()
                    
                    if cmd == "register" and len(parts) == 5:
                        self.name, self.ip, m, p = parts[1], parts[2], parts[3], parts[4]
                        self.m_port, self.p_port = int(m), int(p)
                        self.m_sock.bind(('0.0.0.0', self.m_port))
                        self.p_sock.bind(('0.0.0.0', self.p_port))
                        msg = f"REGISTER|{self.name}|{self.ip}|{self.m_port}|{self.p_port}"
                        self.m_sock.sendto(msg.encode(), (self.manager_ip, self.manager_port))
                    
                    elif cmd == "setup-dht" and len(parts) == 4:
                        msg = f"SETUP_DHT|{parts[1]}|{parts[2]}|{parts[3]}"
                        self.yyyy = parts[3] # Store year for later
                        self.m_sock.sendto(msg.encode(), (self.manager_ip, self.manager_port))

                # 2. Handle Messages from Manager
                elif notified_socket == self.m_sock:
                    data, _ = self.m_sock.recvfrom(4096)
                    msg = data.decode()
                    parts = msg.split('|')
                    
                    if parts[0] == "SUCCESS":
                        print("[MANAGER] SUCCESS")
                        # If this is a setup-dht success, parts[1] has the 3-tuples
                        if len(parts) > 1:
                            self.initiate_dht(parts[1])
                    else:
                        print(f"[MANAGER] {msg}")

                # 3. Handle Messages from Peers (P2P Protocol)
                elif notified_socket == self.p_sock:
                    data, _ = self.p_sock.recvfrom(4096)
                    msg = data.decode()
                    parts = msg.split('|')
                    
                    if parts[0] == "SET_ID":
                        # SET_ID|id|n|tuples
                        self.id = int(parts[1])
                        self.ring_size = int(parts[2])
                        tuples_str = parts[3]
                        print(f"[P2P] Received SET_ID. My ID is {self.id}, ring size {self.ring_size}")
                        
                        # Find right neighbor: (id + 1) % n
                        tuple_list = tuples_str.split(';')
                        right_neighbor_idx = (self.id + 1) % self.ring_size
                        rn_name, rn_ip, rn_pport = tuple_list[right_neighbor_idx].split(',')
                        self.right_neighbor_ip = rn_ip
                        self.right_neighbor_p_port = int(rn_pport)
                        print(f"[P2P] My right neighbor is {rn_name} at {rn_ip}:{rn_pport}")

                    elif parts[0] == "STORE":
                        # STORE|target_id|pos|csv_record_data...
                        target_id = int(parts[1])
                        pos = int(parts[2])
                        record = '|'.join(parts[3:])
                        
                        if target_id == self.id:
                            self.local_table[pos] = record
                        else:
                            # Forward to right neighbor
                            self.p_sock.sendto(data, (self.right_neighbor_ip, self.right_neighbor_p_port))

    def initiate_dht(self, tuples_str):
        """Step 1 & 2 of DHT Setup (Executed only by Leader)"""
        self.id = 0
        tuple_list = tuples_str.split(';')
        self.ring_size = len(tuple_list)
        
        # Determine leader's right neighbor
        rn_name, rn_ip, rn_pport = tuple_list[1].split(',')
        self.right_neighbor_ip = rn_ip
        self.right_neighbor_p_port = int(rn_pport)
        print(f"[SETUP] I am Leader (ID=0). Right neighbor is {rn_name}")
        
        # 1. Assign identifiers to peers 1 through n-1
        for i in range(1, self.ring_size):
            p_name, p_ip, p_pport = tuple_list[i].split(',')
            set_msg = f"SET_ID|{i}|{self.ring_size}|{tuples_str}"
            self.p_sock.sendto(set_msg.encode(), (p_ip, int(p_pport)))
            time.sleep(0.1) # Brief pause to prevent UDP buffer drop
        
        # 2. Construct local DHTs from CSV
        filename = f"details-{self.yyyy}.csv"
        try:
            with open(filename, 'r') as f:
                lines = f.readlines()
        except FileNotFoundError:
            print(f"[ERROR] Could not find {filename}")
            return
            
        l = len(lines) - 1 # skip header
        s = get_table_size(l)
        print(f"[SETUP] Processing {l} records. Hash table size (s) = {s}")
        
        record_distribution = {i: 0 for i in range(self.ring_size)}
        
        # Read storm event i from the dataset
        for i in range(1, l + 1):
            row_str = lines[i].strip()
            # Split carefully to get event_id (first column)
            reader = csv.reader([row_str])
            row = next(reader)
            event_id = int(row[0])
            
            pos = event_id % s
            target_id = pos % self.ring_size
            
            record_distribution[target_id] += 1
            
            if target_id == self.id:
                self.local_table[pos] = row_str
            else:
                store_msg = f"STORE|{target_id}|{pos}|{row_str}"
                self.p_sock.sendto(store_msg.encode(), (self.right_neighbor_ip, self.right_neighbor_p_port))
                
        # 3. Print configuration and signal completion
        print("\n--- DHT Configuration Complete ---")
        for node_id, count in record_distribution.items():
            print(f"Node {node_id} stores {count} records")
        print("----------------------------------\n")
        
        complete_msg = f"DHT_COMPLETE|{self.name}"
        self.m_sock.sendto(complete_msg.encode(), (self.manager_ip, self.manager_port))
        print("[SETUP] Sent DHT_COMPLETE to manager.")

if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python3 peer.py <manager_ip> <manager_port>")
        sys.exit(1)
    
    p = Peer(sys.argv[1], int(sys.argv[2]))
    p.run()