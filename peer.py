import sys
import socket
import select
import csv
import time
import random

def get_table_size(l):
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
        
        self.m_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.p_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        
        try:
            self.p_sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8388608)
        except:
            pass
        
        self.name = ""
        self.ip = ""
        self.m_port = 0
        self.p_port = 0
        self.yyyy = "1996" 
        
        self.id = -1
        self.ring_size = 0
        self.right_neighbor_ip = ""
        self.right_neighbor_p_port = 0
        self.local_table = {}  
        self.s = 0             
        self.ring_tuples = []  
        self.pending_query = -1

    def run(self):
        print("Peer started. Available commands:")
        print("  register <name> <ip> <m-port> <p-port>")
        print("  setup-dht <name> <n> <YYYY>")
        print("  query-dht <name> <event_id>")
        print("  leave-dht <name>")
        print("  join-dht <name>")
        print("  teardown-dht <name>")
        print("  deregister <name>")
        
        sockets_list = [sys.stdin, self.m_sock, self.p_sock]
        
        while True:
            read_sockets, _, _ = select.select(sockets_list, [], [])
            
            for notified_socket in read_sockets:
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
                        self.yyyy = parts[3] 
                        self.m_sock.sendto(msg.encode(), (self.manager_ip, self.manager_port))

                    elif cmd == "query-dht" and len(parts) == 3:
                        self.pending_query = int(parts[2])
                        msg = f"QUERY_DHT|{parts[1]}"
                        self.m_sock.sendto(msg.encode(), (self.manager_ip, self.manager_port))

                    elif cmd == "leave-dht" and len(parts) == 2:
                        if self.id == -1:
                            print("[ERROR] You are not in the DHT.")
                            continue
                        msg = f"LEAVE_DHT|{self.name}"
                        self.m_sock.sendto(msg.encode(), (self.manager_ip, self.manager_port))
                        print("[LEAVE] Initiating teardown...")
                        teardown_msg = f"TEARDOWN|{self.name}"
                        self.p_sock.sendto(teardown_msg.encode(), (self.right_neighbor_ip, self.right_neighbor_p_port))

                    elif cmd == "join-dht" and len(parts) == 2:
                        msg = f"JOIN_DHT|{self.name}"
                        self.m_sock.sendto(msg.encode(), (self.manager_ip, self.manager_port))

                    elif cmd == "teardown-dht" and len(parts) == 2:
                        msg = f"TEARDOWN_DHT|{self.name}"
                        self.m_sock.sendto(msg.encode(), (self.manager_ip, self.manager_port))

                    elif cmd == "deregister" and len(parts) == 2:
                        msg = f"DEREGISTER|{self.name}"
                        self.m_sock.sendto(msg.encode(), (self.manager_ip, self.manager_port))

                elif notified_socket == self.m_sock:
                    data, _ = self.m_sock.recvfrom(4096)
                    msg = data.decode()
                    parts = msg.split('|')
                    
                    if parts[0] == "SUCCESS":
                        print("[MANAGER] SUCCESS")
                        if len(parts) > 1:
                            if parts[1] == "JOIN":
                                target_name, target_ip, target_pport = parts[2].split(',')
                                print(f"[JOIN] Contacting Leader {target_name} to join ring...")
                                join_msg = f"P2P_JOIN|{self.name},{self.ip},{self.p_port}"
                                self.p_sock.sendto(join_msg.encode(), (target_ip, int(target_pport)))
                                
                            elif parts[1] == "TEARDOWN_DHT":
                                print("[TEARDOWN] Initiating ring teardown...")
                                teardown_msg = f"TEARDOWN_RING|{self.name}"
                                self.p_sock.sendto(teardown_msg.encode(), (self.right_neighbor_ip, self.right_neighbor_p_port))
                                
                            elif parts[1] == "DEREGISTER":
                                print("[DEREGISTER] Exiting application.")
                                sys.exit(0)
                                
                            elif ';' in parts[1]: 
                                self.is_join_rebuild = False
                                self.initiate_dht(parts[1])
                                
                            elif ',' in parts[1]: 
                                target_name, target_ip, target_pport = parts[1].split(',')
                                id_seq = ""
                                unvisited = ""
                                msg = f"FIND_EVENT|{self.pending_query}|{self.ip}|{self.p_port}|{id_seq}|{unvisited}"
                                self.p_sock.sendto(msg.encode(), (target_ip, int(target_pport)))
                    else:
                        print(f"[MANAGER] {msg}")

                elif notified_socket == self.p_sock:
                    data, _ = self.p_sock.recvfrom(4096)
                    msg = data.decode()
                    parts = msg.split('|')
                    
                    if parts[0] == "SET_ID":
                        self.id = int(parts[1])
                        self.ring_size = int(parts[2])
                        
                        if len(parts) > 4:
                            self.s = int(parts[3])
                            tuples_str = parts[4]
                        else:
                            tuples_str = parts[3]
                            
                        self.ring_tuples = tuples_str.split(';')
                        print(f"[P2P] Received SET_ID. My ID is {self.id}, ring size {self.ring_size}")
                        
                        tuple_list = tuples_str.split(';')
                        right_neighbor_idx = (self.id + 1) % self.ring_size
                        rn_name, rn_ip, rn_pport = tuple_list[right_neighbor_idx].split(',')
                        self.right_neighbor_ip = rn_ip
                        self.right_neighbor_p_port = int(rn_pport)
                        print(f"[P2P] My right neighbor is {rn_name} at {rn_ip}:{rn_pport}")

                    elif parts[0] == "STORE":
                        target_id = int(parts[1])
                        pos = int(parts[2])
                        record = '|'.join(parts[3:])
                        
                        if target_id == self.id:
                            if pos not in self.local_table:
                                self.local_table[pos] = []
                            self.local_table[pos].append(record)
                        else:
                            self.p_sock.sendto(data, (self.right_neighbor_ip, self.right_neighbor_p_port))
                            time.sleep(0.001)

                    elif parts[0] == "FIND_EVENT":
                        event_id, orig_ip, orig_pport = int(parts[1]), parts[2], int(parts[3])
                        id_seq_str, unvisited_str = parts[4], parts[5]
                        
                        pos = event_id % self.s 
                        current_seq = f"{id_seq_str},{self.id}" if id_seq_str else str(self.id)
                        
                        found = False
                        if pos in self.local_table:
                            for rec in self.local_table[pos]:
                                try:
                                    row = next(csv.reader([rec]))
                                    if int(row[7]) == event_id:
                                        resp = f"QUERY_SUCCESS|{rec}|{current_seq}"
                                        self.p_sock.sendto(resp.encode(), (orig_ip, orig_pport))
                                        found = True
                                        break
                                except:
                                    continue
                                    
                        if not found:
                            if unvisited_str == "":
                                unvisited = list(range(self.ring_size))
                            else:
                                unvisited = [int(x) for x in unvisited_str.split(',') if x]
                                
                            if self.id in unvisited:
                                unvisited.remove(self.id)
                            
                            if not unvisited:
                                self.p_sock.sendto(f"QUERY_FAILURE|{event_id}".encode(), (orig_ip, orig_pport))
                            else:
                                next_node = random.choice(unvisited)
                                unvisited.remove(next_node)
                                new_unvisited_str = ",".join(str(x) for x in unvisited)
                                _, next_ip, next_pport = self.ring_tuples[next_node].split(',')
                                fwd_msg = f"FIND_EVENT|{event_id}|{orig_ip}|{orig_pport}|{current_seq}|{new_unvisited_str}"
                                self.p_sock.sendto(fwd_msg.encode(), (next_ip, int(next_pport)))

                    elif parts[0] == "QUERY_SUCCESS":
                        record_csv = parts[1]
                        sequence = parts[2]

                        reader = csv.reader([record_csv])
                        fields = next(reader)

                        required_indices = [7, 8, 10, 11, 12, 13, 15, 20, 21, 22, 23, 24, 25, 31]
                        labels = [
                            "event_id", "state", "year", "month_name", "event_type", 
                            "cz_type", "cz_name", "injuries_direct", "injuries_indirect", 
                            "deaths_direct", "deaths_indirect", "damage_property", 
                            "damage_crops", "tor_f_scale"
                        ]
                        
                        print(f"\n--- Storm Event Found ---")
                        for label, idx in zip(labels, required_indices):
                            value = fields[idx] if idx < len(fields) else ""
                            print(f"{label}: {value}")
                        print(f"Path taken (id-seq): {sequence}")
                        print("-------------------------\n")

                    elif parts[0] == "QUERY_FAILURE":
                        print(f"Storm event {parts[1]} not found in the DHT.")

                    # --- LEAVE LOGIC ---
                    elif parts[0] == "TEARDOWN":
                        origin = parts[1]
                        self.local_table.clear() 
                        
                        if origin != self.name:
                            self.p_sock.sendto(data, (self.right_neighbor_ip, self.right_neighbor_p_port))
                        else:
                            new_tuples = [t for t in self.ring_tuples if not t.startswith(self.name + ",")]
                            new_tuples_str = ";".join(new_tuples)
                            msg = f"RESET_ID|{new_tuples_str}|1|{self.ip}|{self.p_port}"
                            self.p_sock.sendto(msg.encode(), (self.right_neighbor_ip, self.right_neighbor_p_port))

                    elif parts[0] == "RESET_ID":
                        new_tuples_str = parts[1]
                        hops = int(parts[2])
                        orig_ip = parts[3]
                        orig_pport = int(parts[4])
                        
                        self.ring_tuples = new_tuples_str.split(';')
                        self.ring_size = len(self.ring_tuples)
                        
                        my_tuple = f"{self.name},{self.ip},{self.p_port}"
                        if my_tuple in self.ring_tuples:
                            self.id = self.ring_tuples.index(my_tuple)
                            rn_idx = (self.id + 1) % self.ring_size
                            rn_name, rn_ip, rn_pport = self.ring_tuples[rn_idx].split(',')
                            self.right_neighbor_ip = rn_ip
                            self.right_neighbor_p_port = int(rn_pport)
                        
                        if hops < self.ring_size:
                            msg = f"RESET_ID|{new_tuples_str}|{hops+1}|{orig_ip}|{orig_pport}"
                            self.p_sock.sendto(msg.encode(), (self.right_neighbor_ip, self.right_neighbor_p_port))
                        else:
                            self.p_sock.sendto(b"RESET_ACK", (orig_ip, orig_pport))

                    elif parts[0] == "RESET_ACK":
                        new_tuples = [t for t in self.ring_tuples if not t.startswith(self.name + ",")]
                        nl_name, nl_ip, nl_pport = new_tuples[0].split(',')
                        
                        msg = f"REBUILD_DHT|{self.ip}|{self.p_port}"
                        self.p_sock.sendto(msg.encode(), (nl_ip, int(nl_pport)))

                    elif parts[0] == "REBUILD_DHT":
                        orig_ip = parts[1]
                        orig_pport = int(parts[2])
                        
                        self.initiate_dht(";".join(self.ring_tuples))
                        self.p_sock.sendto(b"REBUILD_ACK", (orig_ip, orig_pport))

                    elif parts[0] == "REBUILD_ACK":
                        new_tuples = [t for t in self.ring_tuples if not t.startswith(self.name + ",")]
                        new_leader_name = new_tuples[0].split(',')[0]
                        
                        msg = f"DHT_REBUILT|{self.name}|{new_leader_name}"
                        self.m_sock.sendto(msg.encode(), (self.manager_ip, self.manager_port))
                        
                        self.id = -1
                        self.ring_size = 0
                        self.ring_tuples = []
                        self.s = 0
                        print("[LEAVE] Successfully left the DHT.")

                    # --- JOIN LOGIC ---
                    elif parts[0] == "P2P_JOIN":
                        new_peer_tuple = parts[1]
                        print(f"[P2P_JOIN] Received join request from {new_peer_tuple.split(',')[0]}")
                        self.ring_tuples.append(new_peer_tuple)
                        new_tuples_str = ";".join(self.ring_tuples)
                        
                        self.local_table.clear()
                        msg = f"TEARDOWN_JOIN|{self.name}|{new_tuples_str}"
                        self.p_sock.sendto(msg.encode(), (self.right_neighbor_ip, self.right_neighbor_p_port))
                        
                    elif parts[0] == "TEARDOWN_JOIN":
                        origin = parts[1]
                        new_tuples_str = parts[2]
                        self.local_table.clear()
                        
                        if origin != self.name:
                            self.p_sock.sendto(data, (self.right_neighbor_ip, self.right_neighbor_p_port))
                        else:
                            joining_peer_name = new_tuples_str.split(';')[-1].split(',')[0]
                            msg = f"RESET_ID_JOIN|{new_tuples_str}|1|{self.ip}|{self.p_port}|{joining_peer_name}"
                            self.p_sock.sendto(msg.encode(), (self.right_neighbor_ip, self.right_neighbor_p_port))

                    elif parts[0] == "RESET_ID_JOIN":
                        new_tuples_str = parts[1]
                        hops = int(parts[2])
                        orig_ip = parts[3]
                        orig_pport = int(parts[4])
                        joining_peer_name = parts[5]
                        
                        self.ring_tuples = new_tuples_str.split(';')
                        self.ring_size = len(self.ring_tuples)
                        
                        my_tuple = f"{self.name},{self.ip},{self.p_port}"
                        if my_tuple in self.ring_tuples:
                            self.id = self.ring_tuples.index(my_tuple)
                            rn_idx = (self.id + 1) % self.ring_size
                            rn_name, rn_ip, rn_pport = self.ring_tuples[rn_idx].split(',')
                            self.right_neighbor_ip = rn_ip
                            self.right_neighbor_p_port = int(rn_pport)
                        
                        if hops < self.ring_size:
                            msg = f"RESET_ID_JOIN|{new_tuples_str}|{hops+1}|{orig_ip}|{orig_pport}|{joining_peer_name}"
                            self.p_sock.sendto(msg.encode(), (self.right_neighbor_ip, self.right_neighbor_p_port))
                        else:
                            self.p_sock.sendto(f"RESET_ACK_JOIN|{joining_peer_name}".encode(), (orig_ip, orig_pport))

                    elif parts[0] == "RESET_ACK_JOIN":
                        joining_peer_name = parts[1]
                        self.is_join_rebuild = True
                        self.joining_peer_name = joining_peer_name
                        self.initiate_dht(";".join(self.ring_tuples))
                        
                    elif parts[0] == "JOIN_FINISHED":
                        new_leader = parts[1]
                        msg = f"DHT_REBUILT|{self.name}|{new_leader}"
                        self.m_sock.sendto(msg.encode(), (self.manager_ip, self.manager_port))
                        print("[JOIN] Successfully joined the DHT.")

                    # --- TEARDOWN-DHT LOGIC ---
                    elif parts[0] == "TEARDOWN_RING":
                        origin = parts[1]
                        self.local_table.clear() 
                        
                        if origin != self.name:
                            self.p_sock.sendto(data, (self.right_neighbor_ip, self.right_neighbor_p_port))
                        else:
                            msg = f"TEARDOWN_COMPLETE|{self.name}"
                            self.m_sock.sendto(msg.encode(), (self.manager_ip, self.manager_port))
                            print("[TEARDOWN] Teardown complete. Sent to manager.")
                            
                        self.id = -1
                        self.ring_size = 0
                        self.ring_tuples = []
                        self.s = 0

    def initiate_dht(self, tuples_str):
        self.id = 0
        tuple_list = tuples_str.split(';')
        self.ring_size = len(tuple_list)
        self.ring_tuples = tuple_list 
        
        rn_name, rn_ip, rn_pport = tuple_list[1].split(',')
        self.right_neighbor_ip = rn_ip
        self.right_neighbor_p_port = int(rn_pport)
        print(f"[SETUP] I am Leader (ID=0). Right neighbor is {rn_name}")
        
        filename = f"details-{self.yyyy}.csv"
        try:
            with open(filename, 'r') as f:
                lines = f.readlines()
        except FileNotFoundError:
            print(f"[ERROR] Could not find {filename}")
            return
            
        l = len(lines) - 1 
        self.s = get_table_size(l)
        print(f"[SETUP] Processing {l} records. Hash table size (s) = {self.s}")
        
        for i in range(1, self.ring_size):
            p_name, p_ip, p_pport = tuple_list[i].split(',')
            set_msg = f"SET_ID|{i}|{self.ring_size}|{self.s}|{tuples_str}"
            self.p_sock.sendto(set_msg.encode(), (p_ip, int(p_pport)))
            time.sleep(0.1) 
        
        record_distribution = {i: 0 for i in range(self.ring_size)}
        
        for i in range(1, l + 1):
            row_str = lines[i].strip()
            reader = csv.reader([row_str])
            row = next(reader)
            
            event_id = int(row[7])
            
            pos = event_id % self.s
            target_id = pos % self.ring_size
            
            record_distribution[target_id] += 1
            
            if target_id == self.id:
                if pos not in self.local_table:
                    self.local_table[pos] = []
                self.local_table[pos].append(row_str)
            else:
                store_msg = f"STORE|{target_id}|{pos}|{row_str}"
                self.p_sock.sendto(store_msg.encode(), (self.right_neighbor_ip, self.right_neighbor_p_port))
                time.sleep(0.004)
                
        print("\n--- DHT Configuration Complete ---")
        for node_id, count in record_distribution.items():
            print(f"Node {node_id} stores {count} records")
        print("----------------------------------\n")
        
        if hasattr(self, 'is_join_rebuild') and self.is_join_rebuild:
            jp_ip, jp_port = "", 0
            for t in self.ring_tuples:
                if t.startswith(self.joining_peer_name + ","):
                    _, jp_ip, jp_port = t.split(',')
            self.p_sock.sendto(f"JOIN_FINISHED|{self.name}".encode(), (jp_ip, int(jp_port)))
            self.is_join_rebuild = False
        else:
            complete_msg = f"DHT_COMPLETE|{self.name}"
            self.m_sock.sendto(complete_msg.encode(), (self.manager_ip, self.manager_port))
            print("[SETUP] Sent DHT_COMPLETE to manager.")


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print("Usage: python3 peer.py <manager_ip> <manager_port>")
        sys.exit(1)
    
    p = Peer(sys.argv[1], int(sys.argv[2]))
    p.run()