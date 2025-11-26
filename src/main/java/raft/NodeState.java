package raft;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Encapsulates all the persistent and volatile state that each Raft node maintains.
 * 
 * Persistent state (survives crashes):
 * - currentTerm: Latest term the node has seen
 * - votedFor: Candidate ID that received vote in current term (or null)
 * - log: Log entries (commands)
 * 
 * Volatile state (all servers):
 * - commitIndex: Index of highest log entry known to be committed
 * - lastApplied: Index of highest log entry applied to state machine
 * 
 * Volatile state (leaders only, reinitialized after election):
 * - nextIndex: For each server, index of next log entry to send
 * - matchIndex: For each server, index of highest log entry known to be replicated
 */
public class NodeState {
    // Persistent state
    private final AtomicInteger currentTerm = new AtomicInteger(0);
    private String votedFor = null;
    private final List<LogEntry> log = new ArrayList<>();
    
    // Volatile state (all servers)
    private final AtomicInteger commitIndex = new AtomicInteger(-1);
    private final AtomicInteger lastApplied = new AtomicInteger(-1);
    
    // Volatile state (leaders only)
    private int[] nextIndex;  // For each follower, next log entry to send
    private int[] matchIndex; // For each follower, highest replicated log entry
    
    public NodeState(int clusterSize) {
        this.nextIndex = new int[clusterSize];
        this.matchIndex = new int[clusterSize];
    }
    
    // Persistent state getters/setters
    public int getCurrentTerm() {
        return currentTerm.get();
    }
    
    public void setCurrentTerm(int term) {
        this.currentTerm.set(term);
    }
    
    public void incrementTerm() {
        this.currentTerm.incrementAndGet();
    }
    
    public String getVotedFor() {
        return votedFor;
    }
    
    public void setVotedFor(String candidateId) {
        this.votedFor = candidateId;
    }
    
    public List<LogEntry> getLog() {
        return log;
    }
    
    public LogEntry getLogEntry(int index) {
        if (index < 0 || index >= log.size()) {
            return null;
        }
        return log.get(index);
    }
    
    public int getLastLogIndex() {
        return log.size() - 1;
    }
    
    public int getLastLogTerm() {
        if (log.isEmpty()) {
            return 0;
        }
        return log.get(log.size() - 1).getTerm();
    }
    
    public void appendLogEntry(LogEntry entry) {
        log.add(entry);
    }
    
    // Volatile state getters/setters
    public int getCommitIndex() {
        return commitIndex.get();
    }
    
    public void setCommitIndex(int index) {
        this.commitIndex.set(index);
    }
    
    public int getLastApplied() {
        return lastApplied.get();
    }
    
    public void setLastApplied(int index) {
        this.lastApplied.set(index);
    }
    
    // Leader-specific state
    public int getNextIndex(int followerId) {
        return nextIndex[followerId];
    }
    
    public void setNextIndex(int followerId, int index) {
        nextIndex[followerId] = index;
    }
    
    public int getMatchIndex(int followerId) {
        return matchIndex[followerId];
    }
    
    public void setMatchIndex(int followerId, int index) {
        matchIndex[followerId] = index;
    }
    
    public void initializeLeaderState(int clusterSize) {
        int lastLogIndex = getLastLogIndex();
        for (int i = 0; i < clusterSize; i++) {
            nextIndex[i] = lastLogIndex + 1;
            matchIndex[i] = -1;
        }
    }
}

