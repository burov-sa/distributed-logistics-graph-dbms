package ru.itmo.graphdb.replication;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Потокобезопасный WAL-журнал мутаций одного шарда.
 */
public class ReplicationLog {

    private final AtomicLong seqGenerator;
    private final List<ReplicationEntry> entries = new ArrayList<>();

    public ReplicationLog() {
        this(0L);
    }

    public ReplicationLog(long initialSeq) {
        this.seqGenerator = new AtomicLong(initialSeq);
    }

    public synchronized ReplicationEntry append(String command) {
        long nextSeq = seqGenerator.incrementAndGet();
        ReplicationEntry entry = new ReplicationEntry(nextSeq, command);
        entries.add(entry);
        return entry;
    }

    public synchronized List<ReplicationEntry> getAfter(long afterSeq) {
        List<ReplicationEntry> result = new ArrayList<>();
        for (ReplicationEntry entry : entries) {
            if (entry.seq() > afterSeq) {
                result.add(entry);
            }
        }
        return result;
    }

    public long getLastSeq() {
        return seqGenerator.get();
    }

    public synchronized void clear() {
        entries.clear();
    }
}
