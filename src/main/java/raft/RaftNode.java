package raft;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * A complete Raft node implementation.
 * 
 * This class implements:
 * - Leader election
 * - Log replication
 * - Safety guarantees
 * - Failure handling
 */
public class RaftNode {
    private final String nodeId;
    private Role role;
    private final NodeState state;
    private final int clusterSize;
    private final List<RaftNode> cluster; // Reference to all nodes in cluster
    
    // Election timeout: random between 150-300ms
    private final Random random = new Random();
    private long electionTimeout;
    private long lastHeartbeatTime;
    
    // Thread management
    private ScheduledExecutorService scheduler;
    private final AtomicBoolean running = new AtomicBoolean(false);
    
    // For demo purposes: simple state machine
    private final List<String> stateMachine = new ArrayList<>();
    
    public RaftNode(String nodeId, int clusterSize, List<RaftNode> cluster) {
        this.nodeId = nodeId;
        this.clusterSize = clusterSize;
        this.cluster = cluster;
        this.role = Role.FOLLOWER;
        this.state = new NodeState(clusterSize);
        this.scheduler = Executors.newScheduledThreadPool(2);
        resetElectionTimeout();
        updateHeartbeatTime();
    }
    
    /**
     * Start the Raft node
     */
    public void start() {
        if (running.compareAndSet(false, true)) {
            System.out.println(String.format("[%s] Starting as %s (term=%d)", 
                nodeId, role, state.getCurrentTerm()));
            
            // Start election timeout checker
            scheduler.scheduleAtFixedRate(this::checkElectionTimeout, 
                50, 50, TimeUnit.MILLISECONDS);
            
            // Start heartbeat sender (if leader)
            scheduler.scheduleAtFixedRate(this::sendHeartbeats, 
                100, 100, TimeUnit.MILLISECONDS);
        }
    }
    
    /**
     * Stop the Raft node
     */
    public void stop() {
        if (running.compareAndSet(true, false)) {
            scheduler.shutdown();
            System.out.println(String.format("[%s] Stopped", nodeId));
        }
    }
    
    /**
     * LEADER ELECTION: Check if election timeout has expired
     */
    private void checkElectionTimeout() {
        if (!running.get()) return;
        
        if (role == Role.LEADER) {
            return; // Leaders don't have election timeouts
        }
        
        long now = System.currentTimeMillis();
        if (now - lastHeartbeatTime > electionTimeout) {
            System.out.println(String.format("[%s] Election timeout! Starting election (term=%d)", 
                nodeId, state.getCurrentTerm() + 1));
            startElection();
        }
    }
    
    /**
     * LEADER ELECTION: Start a new election
     * 
     * When does an election start?
     * - When a follower's election timeout expires (no heartbeat from leader)
     * - When a candidate's election timeout expires (no leader elected)
     * 
     * How is a leader chosen?
     * - Candidate increments term, votes for itself
     * - Sends RequestVote RPCs to all other nodes
     * - If majority votes, becomes leader
     * 
     * What prevents split brain?
     * - Each term allows only one leader (majority vote required)
     * - Higher term always wins
     */
    private void startElection() {
        role = Role.CANDIDATE;
        state.incrementTerm();
        state.setVotedFor(nodeId); // Vote for self
        resetElectionTimeout();
        
        System.out.println(String.format("[%s] Becoming CANDIDATE (term=%d)", 
            nodeId, state.getCurrentTerm()));
        
        // Request votes from all other nodes
        int votes = 1; // Self vote
        int requiredVotes = (clusterSize / 2) + 1; // Majority
        
        for (RaftNode node : cluster) {
            if (node == this) continue;
            
            if (requestVote(node)) {
                votes++;
            }
        }
        
        if (votes >= requiredVotes) {
            becomeLeader();
        } else {
            // Didn't get majority, go back to follower
            role = Role.FOLLOWER;
        }
    }
    
    /**
     * LEADER ELECTION: Request vote from another node
     */
    private boolean requestVote(RaftNode candidate) {
        // Simulate RPC call
        int candidateTerm = state.getCurrentTerm();
        int candidateLastLogIndex = state.getLastLogIndex();
        int candidateLastLogTerm = state.getLastLogTerm();
        
        return candidate.handleRequestVote(nodeId, candidateTerm, 
            candidateLastLogIndex, candidateLastLogTerm);
    }
    
    /**
     * LEADER ELECTION: Handle vote request from a candidate
     * 
     * A node votes for a candidate if:
     * 1. Candidate's term >= node's term
     * 2. Node hasn't voted for someone else in this term
     * 3. Candidate's log is at least as up-to-date as node's log
     */
    public boolean handleRequestVote(String candidateId, int candidateTerm, 
                                    int candidateLastLogIndex, int candidateLastLogTerm) {
        synchronized (this) {
            if (candidateTerm < state.getCurrentTerm()) {
                return false; // Candidate's term is stale
            }
            
            if (candidateTerm > state.getCurrentTerm()) {
                // Update to newer term
                state.setCurrentTerm(candidateTerm);
                state.setVotedFor(null);
                role = Role.FOLLOWER;
            }
            
            // Check if already voted for someone else
            if (state.getVotedFor() != null && !state.getVotedFor().equals(candidateId)) {
                return false;
            }
            
            // Check if candidate's log is at least as up-to-date
            int lastLogTerm = state.getLastLogTerm();
            int lastLogIndex = state.getLastLogIndex();
            
            boolean logUpToDate = (candidateLastLogTerm > lastLogTerm) ||
                (candidateLastLogTerm == lastLogTerm && candidateLastLogIndex >= lastLogIndex);
            
            if (logUpToDate) {
                state.setVotedFor(candidateId);
                updateHeartbeatTime(); // Reset election timeout
                System.out.println(String.format("[%s] Voted for %s (term=%d)", 
                    nodeId, candidateId, candidateTerm));
                return true;
            }
            
            return false;
        }
    }
    
    /**
     * LEADER ELECTION: Become the leader
     */
    private void becomeLeader() {
        role = Role.LEADER;
        state.initializeLeaderState(clusterSize);
        System.out.println(String.format("[%s] ===== BECAME LEADER (term=%d) =====", 
            nodeId, state.getCurrentTerm()));
        
        // Send initial heartbeat to establish authority
        sendHeartbeats();
    }
    
    /**
     * LOG REPLICATION: Send heartbeats/append entries to followers
     */
    private void sendHeartbeats() {
        if (!running.get() || role != Role.LEADER) {
            return;
        }
        
        for (int i = 0; i < cluster.size(); i++) {
            RaftNode follower = cluster.get(i);
            if (follower == this) continue;
            
            sendAppendEntries(follower, i);
        }
    }
    
    /**
     * LOG REPLICATION: Send append entries RPC to a follower
     */
    private void sendAppendEntries(RaftNode follower, int followerIndex) {
        int prevLogIndex = state.getNextIndex(followerIndex) - 1;
        int prevLogTerm = (prevLogIndex >= 0 && prevLogIndex < state.getLog().size()) 
            ? state.getLog().get(prevLogIndex).getTerm() : 0;
        
        List<LogEntry> entries = new ArrayList<>();
        int nextIndex = state.getNextIndex(followerIndex);
        if (nextIndex < state.getLog().size()) {
            entries = new ArrayList<>(state.getLog().subList(nextIndex, state.getLog().size()));
        }
        
        boolean success = follower.handleAppendEntries(
            nodeId, 
            state.getCurrentTerm(),
            prevLogIndex,
            prevLogTerm,
            entries,
            state.getCommitIndex()
        );
        
        if (success) {
            // Update nextIndex and matchIndex
            if (!entries.isEmpty()) {
                state.setNextIndex(followerIndex, nextIndex + entries.size());
                state.setMatchIndex(followerIndex, nextIndex + entries.size() - 1);
            }
            
            // Update commit index
            updateCommitIndex();
        } else {
            // Decrement nextIndex and retry
            if (state.getNextIndex(followerIndex) > 0) {
                state.setNextIndex(followerIndex, state.getNextIndex(followerIndex) - 1);
            }
        }
    }
    
    /**
     * LOG REPLICATION: Immediately replicate entry to all followers
     * This is called when a client write arrives, instead of waiting for heartbeat
     */
    private void replicateEntryImmediately(int entryIndex) {
        if (role != Role.LEADER) {
            return;
        }
        
        // Immediately send AppendEntries to all followers
        for (int i = 0; i < cluster.size(); i++) {
            RaftNode follower = cluster.get(i);
            if (follower == this) continue;
            
            sendAppendEntries(follower, i);
        }
    }
    
    /**
     * LOG REPLICATION: Handle append entries RPC from leader
     * 
     * What happens when a client sends a write?
     * 1. Client sends write to leader
     * 2. Leader appends entry to its log
     * 3. Leader replicates to followers via AppendEntries
     * 4. When majority replicates, leader commits entry
     * 5. Leader applies to state machine and responds to client
     * 6. Leader notifies followers of commit index
     */
    public boolean handleAppendEntries(String leaderId, int leaderTerm, 
                                      int prevLogIndex, int prevLogTerm,
                                      List<LogEntry> entries, int leaderCommit) {
        synchronized (this) {
            if (leaderTerm < state.getCurrentTerm()) {
                return false; // Leader's term is stale
            }
            
            // If we see a higher term, step down
            if (leaderTerm > state.getCurrentTerm()) {
                state.setCurrentTerm(leaderTerm);
                state.setVotedFor(null);
                role = Role.FOLLOWER;
            }
            
            // Reset election timeout
            updateHeartbeatTime();
            
            // Check if previous log entry matches
            if (prevLogIndex >= 0) {
                LogEntry prevEntry = state.getLogEntry(prevLogIndex);
                if (prevEntry == null || prevEntry.getTerm() != prevLogTerm) {
                    return false; // Log doesn't match
                }
            }
            
            // Delete any conflicting entries and append new ones
            if (prevLogIndex + 1 < state.getLog().size()) {
                // Remove conflicting entries
                state.getLog().subList(prevLogIndex + 1, state.getLog().size()).clear();
            }
            
            // Append new entries
            for (LogEntry entry : entries) {
                state.appendLogEntry(entry);
            }
            
            // Update commit index
            if (leaderCommit > state.getCommitIndex()) {
                state.setCommitIndex(Math.min(leaderCommit, state.getLog().size() - 1));
            }
            
            // Apply committed entries to state machine
            applyCommittedEntries();
            
            return true;
        }
    }
    
    /**
     * LOG REPLICATION: Update commit index based on majority replication
     * 
     * What is the commit index?
     * - The highest log entry that is known to be replicated on a majority of nodes
     * - Once committed, an entry is guaranteed to be in all future leaders' logs
     */
    private void updateCommitIndex() {
        if (role != Role.LEADER) return;
        
        int N = state.getLog().size() - 1;
        if (N <= state.getCommitIndex()) return;
        
        // Check if entry at index N is replicated on majority
        int replicatedCount = 1; // Leader has it
        for (int i = 0; i < clusterSize; i++) {
            if (state.getMatchIndex(i) >= N) {
                replicatedCount++;
            }
        }
        
        int majority = (clusterSize / 2) + 1;
        if (replicatedCount >= majority && 
            state.getLog().get(N).getTerm() == state.getCurrentTerm()) {
            state.setCommitIndex(N);
            applyCommittedEntries();
        }
    }
    
    /**
     * Apply committed entries to the state machine
     */
    private void applyCommittedEntries() {
        while (state.getLastApplied() < state.getCommitIndex()) {
            state.setLastApplied(state.getLastApplied() + 1);
            LogEntry entry = state.getLog().get(state.getLastApplied());
            stateMachine.add(entry.getCommand());
            System.out.println(String.format("[%s] Applied: %s", nodeId, entry.getCommand()));
        }
    }
    
    /**
     * CLIENT WRITE: Handle a write request from a client
     * 
     * Real Raft behavior: Wait for majority replication and commit before responding
     */
    public boolean handleClientWrite(String command) {
        if (role != Role.LEADER) {
            System.out.println(String.format("[%s] Not leader, redirecting...", nodeId));
            return false;
        }
        
        synchronized (this) {
            // 1. Append to log
            LogEntry entry = new LogEntry(
                state.getCurrentTerm(), 
                command, 
                state.getLog().size()
            );
            state.appendLogEntry(entry);
            
            System.out.println(String.format("[%s] Leader received write: %s (term=%d, index=%d)", 
                nodeId, command, entry.getTerm(), entry.getIndex()));
            
            int entryIndex = entry.getIndex();
            
            // 2. Immediately replicate (don't wait for heartbeat)
            replicateEntryImmediately(entryIndex);
            
            // 3. Wait for majority replication and commit
            long timeout = System.currentTimeMillis() + 5000; // 5 second timeout
            while (System.currentTimeMillis() < timeout) {
                // Check if entry is committed
                if (state.getCommitIndex() >= entryIndex) {
                    // 4. Apply to state machine
                    applyCommittedEntries();
                    System.out.println(String.format("[%s] Write committed and applied: %s", 
                        nodeId, command));
                    return true; // Success - write is safely replicated
                }
                
                // Continue trying to replicate
                replicateEntryImmediately(entryIndex);
                
                try {
                    Thread.sleep(10); // Small delay before checking again
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    return false;
                }
            }
            
            // Timeout - replication didn't complete
            System.out.println(String.format("[%s] Write timeout: %s (not replicated to majority)", 
                nodeId, command));
            return false;
        }
    }
    
    /**
     * FAILURE HANDLING: Simulate node crash
     */
    public void crash() {
        System.out.println(String.format("[%s] CRASHED!", nodeId));
        stop();
    }
    
    /**
     * FAILURE HANDLING: Recover from crash
     * 
     * A slow follower comes back after being offline → how does it catch up?
     * - Leader sends AppendEntries with prevLogIndex/prevLogTerm
     * - If follower's log doesn't match, leader decrements nextIndex
     * - Leader retries with earlier entries until log matches
     * - Then leader sends all missing entries
     */
    public void recover() {
        System.out.println(String.format("[%s] RECOVERED! (term=%d, log size=%d)", 
            nodeId, state.getCurrentTerm(), state.getLog().size()));
        
        // Recreate scheduler if it was shut down
        if (scheduler.isShutdown()) {
            this.scheduler = Executors.newScheduledThreadPool(2);
        }
        
        role = Role.FOLLOWER;
        resetElectionTimeout();
        updateHeartbeatTime();
        start();
    }
    
    // Utility methods
    private void resetElectionTimeout() {
        electionTimeout = 150 + random.nextInt(150); // 150-300ms
    }
    
    private void updateHeartbeatTime() {
        lastHeartbeatTime = System.currentTimeMillis();
    }
    
    // Getters
    public String getNodeId() {
        return nodeId;
    }
    
    public Role getRole() {
        return role;
    }
    
    public NodeState getState() {
        return state;
    }
    
    public List<String> getStateMachine() {
        return new ArrayList<>(stateMachine);
    }
    
    @Override
    public String toString() {
        return String.format("RaftNode[id=%s, role=%s, term=%d, logSize=%d, commitIdx=%d]", 
            nodeId, role, state.getCurrentTerm(), state.getLog().size(), state.getCommitIndex());
    }
}

