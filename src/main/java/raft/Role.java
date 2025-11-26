package raft;

/**
 * Represents the three possible roles a Raft node can have:
 * - FOLLOWER: Passive role, responds to leader's requests
 * - CANDIDATE: Temporary role during leader election
 * - LEADER: Active role, handles client requests and replicates logs
 */
public enum Role {
    FOLLOWER,
    CANDIDATE,
    LEADER
}

