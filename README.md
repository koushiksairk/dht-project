# Python P2P Distributed Hash Table (DHT)

A peer-to-peer Distributed Hash Table implemented in Python using UDP sockets. The system organizes peers into a logical ring to distribute, store, and query NOAA Storm Events CSV datasets (`details-1950.csv`, `details-1996.csv`) with support for dynamic peer joins, leaves, and ring teardown.

## Architecture

* **`manager.py`**: Central coordinator that tracks registered peers and their states (`Free`, `InDHT`, `Leader`), selects ring members on setup, and directs query/join/leave/teardown handshakes.
* **`peer.py`**: Autonomous node using `select.select` to multiplex stdin commands, manager control messages, and peer-to-peer ring traffic over UDP.
* **Hashing & Storage**: Calculates the hash table size $s$ as the first prime number greater than $2l$ (where $l$ is the number of CSV records). Each record is mapped via `pos = event_id % s` and routed around the ring to node `pos % ring_size`.

## Prerequisites

* Python 3.8+ (uses only standard library modules: `socket`, `select`, `csv`, `sys`, `time`, `random`)

## Usage

### 1. Start the Manager
```bash
python3 manager.py <manager_port>
```
Example:
```bash
python3 manager.py 5000
```

### 2. Start Peers
Open separate terminals for each peer (minimum 3 peers required to form a DHT):
```bash
python3 peer.py <manager_ip> <manager_port>
```
Example:
```bash
python3 peer.py 127.0.0.1 5000
```

### 3. Peer Commands
Once a peer is running, enter commands directly in its terminal:

| Command | Description |
| :--- | :--- |
| `register <name> <ip> <m-port> <p-port>` | Register the peer with the manager and bind its manager/peer UDP ports. |
| `setup-dht <name> <n> <YYYY>` | Initialize an `n`-node ring (minimum 3) as leader and distribute `details-<YYYY>.csv`. |
| `query-dht <name> <event_id>` | Query the ring for a specific storm `event_id` (must be run from a `Free` peer). |
| `join-dht <name>` | Dynamically add a `Free` peer to the active ring and rebuild the DHT. |
| `leave-dht <name>` | Gracefully remove a peer from the ring, reassign IDs, and rebuild the DHT. |
| `teardown-dht <name>` | Destroy the ring and reset all participating peers to `Free` (leader only). |
| `deregister <name>` | Unregister a `Free` peer from the manager and exit. |

## Datasets
Includes public-domain NOAA Storm Events datasets (`details-1950.csv` and `details-1996.csv`).
