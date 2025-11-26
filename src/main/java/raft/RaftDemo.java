package raft;

import java.util.*;

/**
 * Demonstration of Raft consensus algorithm in action.
 * 
 * This demo shows:
 * - Leader election
 * - Log replication
 * - Failure handling
 */
public class RaftDemo {
    
    public static void main(String[] args) throws InterruptedException {
        System.out.println("=== Raft Consensus Algorithm Demo ===\n");
        
        // Create a cluster of 3 nodes
        List<RaftNode> cluster = new ArrayList<>();
        RaftNode node1 = new RaftNode("Node1", 3, cluster);
        RaftNode node2 = new RaftNode("Node2", 3, cluster);
        RaftNode node3 = new RaftNode("Node3", 3, cluster);
        
        cluster.add(node1);
        cluster.add(node2);
        cluster.add(node3);
        
        // Start all nodes
        System.out.println("Starting cluster...");
        node1.start();
        node2.start();
        node3.start();
        
        // Wait for leader election
        Thread.sleep(500);
        RaftNode leader = findLeader(cluster);
        System.out.println("\n=== Leader Elected: " + leader.getNodeId() + " ===\n");
        
        // Demonstrate client writes
        System.out.println("=== Client Write Operations ===");
        leader.handleClientWrite("SET x=1");
        Thread.sleep(300);
        
        leader.handleClientWrite("SET y=2");
        Thread.sleep(300);
        
        leader.handleClientWrite("SET z=3");
        Thread.sleep(300);
        
        // Show state of all nodes
        System.out.println("\n=== Cluster State ===");
        for (RaftNode node : cluster) {
            System.out.println(node);
            System.out.println("  State Machine: " + node.getStateMachine());
        }
        
        // Demonstrate failure: leader crash
        System.out.println("\n=== Failure Scenario: Leader Crash ===");
        leader.crash();
        Thread.sleep(500);
        
        RaftNode newLeader = findLeader(cluster);
        System.out.println("\n=== New Leader Elected: " + newLeader.getNodeId() + " ===\n");
        
        // Continue writes with new leader
        System.out.println("=== Client Write After Leader Change ===");
        newLeader.handleClientWrite("SET w=4");
        Thread.sleep(300);
        
        // Show final state
        System.out.println("\n=== Final Cluster State ===");
        for (RaftNode node : cluster) {
            if (node.getRole() != null) { // Not crashed
                System.out.println(node);
                System.out.println("  State Machine: " + node.getStateMachine());
            }
        }
        
        // Demonstrate recovery
        System.out.println("\n=== Recovery Scenario: Crashed Node Recovers ===");
        leader.recover();
        Thread.sleep(500);
        
        // Show that recovered node catches up
        System.out.println("\n=== Recovered Node State ===");
        System.out.println(leader);
        System.out.println("  State Machine: " + leader.getStateMachine());
        
        // Cleanup
        Thread.sleep(200);
        for (RaftNode node : cluster) {
            node.stop();
        }
        
        System.out.println("\n=== Demo Complete ===");
    }
    
    private static RaftNode findLeader(List<RaftNode> cluster) {
        for (RaftNode node : cluster) {
            if (node.getRole() == Role.LEADER) {
                return node;
            }
        }
        return null;
    }
}

