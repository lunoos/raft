# Raft Consensus Algorithm - Java Implementation

A complete, educational implementation of the Raft consensus algorithm from scratch in Java. This implementation helps you understand how Raft works by providing a working codebase that demonstrates leader election, log replication, and failure handling.

## What is Raft?

Raft is a consensus algorithm designed to be understandable. It's equivalent to Paxos in fault-tolerance and performance, but it's structured differently to make it more understandable and easier to build practical systems.

## Project Structure

```
raft/
├── src/main/java/raft/
│   ├── LogEntry.java          # Represents a log entry (term, command, index)
│   ├── Role.java              # Node roles: FOLLOWER, CANDIDATE, LEADER
│   ├── NodeState.java         # All state maintained by a Raft node
│   ├── RaftNode.java          # Complete Raft node implementation
│   └── RaftDemo.java          # Demonstration of Raft in action
├── RAFT_EXPLANATION.md        # Detailed explanation with diagrams
└── README.md                  # This file
```

## Key Components

### 1. Model (NodeState.java)
- **Persistent State**: `currentTerm`, `votedFor`, `log`
- **Volatile State**: `commitIndex`, `lastApplied`
- **Leader State**: `nextIndex[]`, `matchIndex[]`

### 2. Leader Election (RaftNode.java)
- Election timeout (150-300ms random)
- RequestVote RPC handling
- Majority voting mechanism
- Split-brain prevention

### 3. Log Replication (RaftNode.java)
- AppendEntries RPC handling
- Log consistency checks
- Commit index updates
- State machine application

### 4. Failure Handling
- Leader crash recovery
- Follower catch-up mechanism
- Network partition handling

## How to Run

### Prerequisites
- Java 8 or higher
- No external dependencies required

### Compile and Run

```bash
# Compile all Java files
javac -d out src/main/java/raft/*.java

# Run the demo
java -cp out raft.RaftDemo
```

### Expected Output

The demo will show:
1. **Cluster startup**: All nodes start as followers
2. **Leader election**: One node becomes leader after election timeout
3. **Client writes**: Leader accepts writes and replicates to followers
4. **Log replication**: All nodes maintain consistent logs
5. **Leader crash**: Leader crashes, new leader elected
6. **Recovery**: Crashed node recovers and catches up

## Learning Path

### Step 1: Understand the Model
Read `NodeState.java` to understand:
- What state each node maintains
- The difference between persistent and volatile state
- How leader-specific state differs from follower state

### Step 2: Study Leader Election
In `RaftNode.java`, focus on:
- `startElection()`: How elections begin
- `handleRequestVote()`: Voting logic
- `becomeLeader()`: Transition to leader role

**Key Questions Answered:**
- When does an election start? → Election timeout expiration
- How is a leader chosen? → Majority vote
- What prevents split brain? → Majority requirement + term numbers

### Step 3: Study Log Replication
In `RaftNode.java`, focus on:
- `handleClientWrite()`: Client request handling
- `sendAppendEntries()`: Replication mechanism
- `handleAppendEntries()`: Follower log updates
- `updateCommitIndex()`: Commit logic

**Key Questions Answered:**
- What happens when a client sends a write? → Leader appends, replicates, commits
- How does leader ensure consistency? → AppendEntries with prevLogIndex/prevLogTerm
- What is commit index? → Highest entry replicated on majority

### Step 4: Study Failure Cases
In `RaftNode.java`, focus on:
- `crash()`: Simulating node failure
- `recover()`: Node recovery
- Log catch-up mechanism in `handleAppendEntries()`

**Key Questions Answered:**
- Leader crashes during replication? → New election, new leader continues
- Slow follower catches up? → Leader backtracks nextIndex until log matches

## Interview Preparation

### The Story (from RAFT_EXPLANATION.md)

**"In a Raft-based cluster, each write goes through the leader like this: When a client wants to write data, it must send the request to the current leader (non-leaders reject writes). The leader first appends the command to its own log with the current term number. Then, the leader replicates this log entry to all followers using AppendEntries RPCs. Each follower checks if its log matches at the previous index, and if so, appends the new entry. Once a majority of nodes (including the leader) have replicated the entry, the leader commits it by updating its commit index. The leader then applies the committed entry to its state machine and responds to the client. In subsequent heartbeats, the leader notifies followers of the commit index, allowing them to also apply committed entries to their state machines. This ensures all nodes eventually have the same committed state, and the write is guaranteed to persist even if the leader crashes, since any new leader must have all committed entries."**

### Key Points to Remember

1. **Election**: Majority vote required, higher term wins
2. **Replication**: Leader replicates to all, commits when majority has it
3. **Safety**: Committed entries never lost, only leader accepts writes
4. **Consistency**: Log matching property ensures all logs are consistent
5. **Recovery**: Crashed nodes catch up by finding matching log point

## Extending the Implementation

### Possible Enhancements

1. **Persistence**: Add disk-based log persistence
2. **Network Simulation**: Add network delays and message loss
3. **Log Compaction**: Implement snapshotting for log compaction
4. **Configuration Changes**: Add support for cluster membership changes
5. **Client Library**: Build a client library with automatic leader discovery

## References

- [Raft Paper](https://raft.github.io/raft.pdf) - Original Raft paper
- [Raft Website](https://raft.github.io/) - Interactive visualization
- [RAFT_EXPLANATION.md](RAFT_EXPLANATION.md) - Detailed explanation with diagrams

## License

This is an educational implementation for learning purposes.

