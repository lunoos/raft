# Raft Consensus Algorithm - Implementation Guide

## Model: What is the state each node keeps?

### Persistent State (survives crashes):
- **currentTerm**: Latest term number the node has seen (incremented during elections)
- **votedFor**: Candidate ID that received vote in current term (null if not voted)
- **log**: Array of log entries (each entry contains: term, command, index)

### Volatile State (all servers):
- **commitIndex**: Index of highest log entry known to be committed
- **lastApplied**: Index of highest log entry applied to state machine

### Volatile State (leaders only):
- **nextIndex[]**: For each follower, index of next log entry to send
- **matchIndex[]**: For each follower, index of highest log entry known to be replicated

### Roles:
1. **FOLLOWER**: Passive role, responds to leader's requests
2. **CANDIDATE**: Temporary role during leader election
3. **LEADER**: Active role, handles client requests and replicates logs

---

## Leader Election

### When does an election start?
- When a **follower's election timeout expires** (no heartbeat received from leader)
- When a **candidate's election timeout expires** (election didn't succeed, retry)

### How is a leader chosen?
1. Node becomes **CANDIDATE** and increments its term
2. Votes for itself
3. Sends **RequestVote RPCs** to all other nodes
4. If **majority votes** (N/2 + 1), becomes **LEADER**
5. Leader immediately sends heartbeats to establish authority

### What prevents split brain?
- **Each term allows only one leader**: Majority vote required (N/2 + 1)
- **Higher term always wins**: If a node sees a higher term, it steps down
- **At most one leader per term**: Even if network partitions, only one partition can have majority

---

## Log Replication

### What happens when a client sends a write?
1. **Client sends write to leader** (only leader accepts writes)
2. **Leader appends entry** to its log (with current term)
3. **Leader replicates** to followers via **AppendEntries RPC**
4. **When majority replicates**, leader **commits** the entry
5. **Leader applies** to state machine and **responds to client**
6. **Leader notifies followers** of commit index in next heartbeat

### How does the leader ensure logs on followers are consistent?
- **AppendEntries RPC** includes:
  - `prevLogIndex` and `prevLogTerm`: Check if follower's log matches
  - `entries[]`: New entries to append
  - `leaderCommit`: Commit index on leader
- If follower's log **doesn't match** at `prevLogIndex`:
  - Leader **decrements nextIndex** and retries
  - Eventually finds matching point and sends all missing entries
- This ensures **log consistency** across all nodes

### What is the commit index?
- **Highest log entry** that is known to be **replicated on a majority** of nodes
- Once committed, an entry is **guaranteed** to be in all future leaders' logs
- Only entries from **current term** can be committed (safety guarantee)

---

## Failure Cases

### Leader crashes in the middle of replication → what happens?
1. **Follower election timeouts expire** (no heartbeat from leader)
2. **New election starts**, one follower becomes candidate
3. **New leader elected** (must have all committed entries)
4. **New leader continues** replication from where old leader left off
5. **Uncommitted entries** from old leader may be **overwritten** if new leader has different entries
6. **Committed entries** are **never lost** (safety guarantee)

### A slow follower comes back after being offline → how does it catch up?
1. **Follower recovers** and rejoins cluster
2. **Leader sends AppendEntries** with `prevLogIndex`/`prevLogTerm`
3. If follower's log **doesn't match**:
   - Leader **decrements nextIndex** (backtracking)
   - Leader **retries** with earlier entries
4. Eventually finds **matching point** in log
5. Leader sends **all missing entries** from that point forward
6. Follower **catches up** and applies all committed entries

---

## Raft Diagram

```
         CLUSTER: 3 Nodes
    ┌─────────────────────────┐
    │                         │
    │   Node1 (LEADER)        │
    │   Term: 2               │
    │   Log: [x=1, y=2, z=3]  │
    │   Commit: 2             │
    │                         │
    └───────────┬─────────────┘
                │
                │ AppendEntries
                │ (heartbeat)
                │
    ┌───────────┴─────────────┐
    │                         │
    │   Node2 (FOLLOWER)      │
    │   Term: 2               │
    │   Log: [x=1, y=2, z=3]  │
    │   Commit: 2             │
    │                         │
    └─────────────────────────┘
                │
                │ AppendEntries
                │ (heartbeat)
                │
    ┌───────────┴─────────────┐
    │                         │
    │   Node3 (FOLLOWER)      │
    │   Term: 2               │
    │   Log: [x=1, y=2, z=3]  │
    │   Commit: 2             │
    │                         │
    └─────────────────────────┘
```

### Step-by-step: Leader Election

```
1. All nodes start as FOLLOWERS
   ┌─────┐  ┌─────┐  ┌─────┐
   │ F1  │  │ F2  │  │ F3  │
   └─────┘  └─────┘  └─────┘

2. Node1's election timeout expires
   ┌─────┐  ┌─────┐  ┌─────┐
   │ C1  │  │ F2  │  │ F3  │
   └──┬──┘  └─────┘  └─────┘
      │
      │ RequestVote (term=1)
      ├─────────────────┐
      │                 │
   ┌──┴──┐          ┌───┴───┐
   │ C1  │          │ F2,F3 │
   └─────┘          └───────┘

3. Node1 gets majority votes → becomes LEADER
   ┌─────┐  ┌─────┐  ┌─────┐
   │ L1  │  │ F2  │  │ F3  │
   └──┬──┘  └─────┘  └─────┘
      │
      │ Heartbeat (AppendEntries)
      ├─────────────────┐
      │                 │
   ┌──┴──┐          ┌───┴───┐
   │ L1  │          │ F2,F3 │
   └─────┘          └───────┘
```

### Step-by-step: Client Write

```
1. Client sends write to Leader
   Client → "SET x=1" → [L1]

2. Leader appends to log
   [L1] Log: [x=1] (term=2, index=0)

3. Leader replicates to followers
   [L1] ──AppendEntries(x=1)──> [F2]
   [L1] ──AppendEntries(x=1)──> [F3]

4. Followers append to log
   [F2] Log: [x=1]
   [F3] Log: [x=1]

5. Majority achieved → Leader commits
   [L1] Commit: 0, Applied: x=1

6. Leader notifies followers of commit
   [L1] ──AppendEntries(commit=0)──> [F2, F3]
   [F2] Applied: x=1
   [F3] Applied: x=1

7. Leader responds to client
   [L1] → "OK" → Client
```

---

## Interview Story: How Raft Handles Writes

**In a Raft-based cluster, each write goes through the leader like this:**

When a client wants to write data, it must send the request to the current leader (non-leaders reject writes). The leader first appends the command to its own log with the current term number. Then, the leader replicates this log entry to all followers using AppendEntries RPCs. Each follower checks if its log matches at the previous index, and if so, appends the new entry. Once a majority of nodes (including the leader) have replicated the entry, the leader commits it by updating its commit index. The leader then applies the committed entry to its state machine and responds to the client. In subsequent heartbeats, the leader notifies followers of the commit index, allowing them to also apply committed entries to their state machines. This ensures all nodes eventually have the same committed state, and the write is guaranteed to persist even if the leader crashes, since any new leader must have all committed entries.

---

## Key Safety Guarantees

1. **Election Safety**: At most one leader can be elected in a given term
2. **Leader Append-Only**: Leader never overwrites or deletes entries in its log
3. **Log Matching**: If two logs contain an entry with the same index and term, they are identical in all preceding entries
4. **Leader Completeness**: If a log entry is committed in a given term, it will be present in the logs of all leaders of higher-numbered terms
5. **State Machine Safety**: If a server has applied a log entry at a given index to its state machine, no other server will ever apply a different log entry for the same index

---

## Running the Demo

```bash
# Compile
javac -d out src/main/java/raft/*.java

# Run
java -cp out raft.RaftDemo
```

The demo will show:
- Leader election process
- Client write operations
- Log replication across cluster
- Leader crash and recovery
- Follower catch-up after recovery

