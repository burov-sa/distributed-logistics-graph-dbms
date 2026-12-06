package ru.itmo.graphdb.replication;

import java.util.Objects;

public record ReplicationEntry(long seq, String command) {
    public ReplicationEntry {
        if (seq < 1) {
            throw new IllegalArgumentException("seq must be >= 1");
        }
        Objects.requireNonNull(command, "command");
    }

    public String asWireLine() {
        return seq + "\t" + command;
    }

    public static ReplicationEntry fromWireLine(String line) {
        int tab = line.indexOf('\t');
        if (tab <= 0) {
            throw new IllegalArgumentException("Malformed replication entry: " + line);
        }
        long seq = Long.parseLong(line.substring(0, tab));
        String cmd = line.substring(tab + 1);
        return new ReplicationEntry(seq, cmd);
    }
}
