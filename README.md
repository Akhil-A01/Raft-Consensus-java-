# Raft Key-Value Store (RaftKV)

A Java implementation of the Raft consensus algorithm with an integrated key-value store. This project demonstrates distributed consensus and state replication across multiple nodes.

## Overview

**RaftKV** is a simplified implementation of the [Raft consensus algorithm](https://raft.github.io/), which enables a cluster of servers to agree on state changes even when some nodes fail. This implementation includes:

- **Leader Election**: Automatic election of a leader node
- **Log Replication**: Replication of commands across the cluster
- **State Machine**: A concurrent key-value store that applies replicated commands
- **Fault Tolerance**: Handles node failures and network partitions

## Project Structure

```
Raft project/
├── RaftKV.java          # Main application and Raft node implementation
├── RaftKV1.java/        # (Reserved for future versions)
└── README.md            # This file
```

## Key Components

### NodeState Enum
Represents the three states a Raft node can be in:
- `FOLLOWER`: Receives commands from the leader
- `CANDIDATE`: Competing for leadership
- `LEADER`: Distributes commands to all followers

### LogEntry Class
Represents an entry in the distributed log:
- `term`: The term number when the entry was created
- `command`: The command to apply (e.g., "PUT:key:value")

### RaftNode Class
Core implementation of a Raft node with:
- **Election Timer**: Triggers elections if no heartbeat is received
- **Leader Election**: Implements RequestVote RPC
- **Log Replication**: Implements AppendEntries RPC
- **State Machine**: Applies committed entries to the key-value store
- **Concurrent KV Store**: Thread-safe storage using `ConcurrentHashMap`

### RaftKV Class
Entry point that:
- Creates a 3-node cluster
- Simulates client requests to the cluster
- Verifies state replication across all nodes

## How It Works

### 1. **Election Process**
- Nodes start as FOLLOWER with randomized election timeouts (150-300ms)
- If a node doesn't receive a heartbeat, it becomes a CANDIDATE and requests votes
- A candidate becomes LEADER if it receives a majority of votes
- The LEADER sends periodic heartbeats to maintain authority

### 2. **Log Replication**
- Clients send commands to the LEADER (e.g., "PUT:user123:Alice")
- The LEADER appends the command to its log
- The LEADER sends the entry to all FOLLOWERS via AppendEntries RPC
- Once a majority acknowledges, the entry is committed
- All nodes apply committed entries to their state machines

### 3. **State Machine**
- Each node maintains a key-value store
- Commands in the form "PUT:key:value" are parsed and applied
- The store is thread-safe using `ConcurrentHashMap`

## Building and Running

### Prerequisites
- Java 8 or higher

### Compile
```bash
javac RaftKV.java
```

### Run
```bash
java RaftKV
```

### Expected Output
```
Starting Raft Cluster (3 Nodes)...
[Election] Node X is Candidate for Term Y
>>> Node X IS NOW LEADER for Term Y
Client: Command sent to Leader (Node X)
Node X Applied: user123 = Alice
Node Y Applied: user123 = Alice
Node Z Applied: user123 = Alice

--- Final Verification ---
Node 0 Store: {user123=Alice}
Node 1 Store: {user123=Alice}
Node 2 Store: {user123=Alice}
```

## Features

✅ **Raft Consensus Algorithm**: Full implementation of leader election and log replication  
✅ **Thread-Safe**: Uses concurrent data structures for safe multi-threaded access  
✅ **Distributed State**: Automatically replicates state across all nodes  
✅ **Election Timeouts**: Random election timeouts prevent split votes  
✅ **Heartbeats**: Leader sends periodic heartbeats to maintain authority  

## Limitations & Future Enhancements

- **Single Term**: Does not yet handle persistent state across restarts
- **No RPC Failures**: Assumes network calls always succeed
- **Fixed Cluster**: Cannot dynamically add/remove nodes
- **Limited Commands**: Only supports PUT operations; could extend to DELETE, GET, etc.
- **No Persistence**: Log entries are stored in memory only

### Potential Improvements
- Add disk persistence for logs and state
- Implement network simulation with failure scenarios
- Support dynamic cluster membership changes
- Extend command types (GET, DELETE, etc.)
- Add comprehensive unit tests
- Implement snapshotting for log compaction

## Algorithm Reference

This implementation follows the core concepts from the Raft paper:
- **Election Safety**: Only one leader per term
- **Leader Append-Only**: Leaders never overwrite or delete log entries
- **Log Matching**: If two logs have an entry with the same term at the same index, all entries before that index are identical
- **Leader Completeness**: The leader always has all committed entries

For more details, visit [raft.github.io](https://raft.github.io/)

## Author

Created as an educational project to understand the Raft consensus algorithm.

## License

This is an educational implementation. Feel free to use and modify for learning purposes.
