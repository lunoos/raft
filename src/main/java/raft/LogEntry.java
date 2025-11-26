package raft;

/**
 * Represents a single log entry in the Raft log.
 * Each entry contains a command and the term when it was created.
 */
public class LogEntry {
    private final int term;
    private final String command;
    private final int index;

    public LogEntry(int term, String command, int index) {
        this.term = term;
        this.command = command;
        this.index = index;
    }

    public int getTerm() {
        return term;
    }

    public String getCommand() {
        return command;
    }

    public int getIndex() {
        return index;
    }

    @Override
    public String toString() {
        return String.format("Entry[term=%d, idx=%d, cmd=%s]", term, index, command);
    }
}

