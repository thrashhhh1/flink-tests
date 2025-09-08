package com.example.flink;

import org.apache.flink.api.connector.source.*;
import org.apache.flink.core.io.InputStatus;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.core.memory.DataInputViewStreamWrapper;
import org.apache.flink.core.memory.DataOutputViewStreamWrapper;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.Serializable;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CompletableFuture;

/**
 * Fuente de datos para Flink 2.1.0 (Versión Final y Definitivamente Correcta).
 */
public class ContinuousSource implements Source<Long, ContinuousSource.LongSplit, Void>, Serializable {

    @Override
    public Boundedness getBoundedness() { return Boundedness.CONTINUOUS_UNBOUNDED; }
    @Override
    public SourceReader<Long, LongSplit> createReader(SourceReaderContext readerContext) { return new LongReader(); }
    @Override
    public SplitEnumerator<LongSplit, Void> createEnumerator(SplitEnumeratorContext<LongSplit> enumContext) { return new LongEnumerator(enumContext); }
    @Override
    public SplitEnumerator<LongSplit, Void> restoreEnumerator(SplitEnumeratorContext<LongSplit> enumContext, Void checkpoint) { return new LongEnumerator(enumContext); }
    @Override
    public SimpleVersionedSerializer<LongSplit> getSplitSerializer() { return new LongSplitSerializer(); }
    @Override
    public SimpleVersionedSerializer<Void> getEnumeratorCheckpointSerializer() { return null; }

    public static class LongSplit implements SourceSplit, Serializable {
        private final String splitId;
        public LongSplit(String splitId) { this.splitId = splitId; }
        @Override public String splitId() { return splitId; }
    }

    private static class LongSplitSerializer implements SimpleVersionedSerializer<LongSplit> {
        @Override public int getVersion() { return 1; }
        @Override
        public byte[] serialize(LongSplit split) throws IOException {
            try (ByteArrayOutputStream baos = new ByteArrayOutputStream();
                 DataOutputViewStreamWrapper out = new DataOutputViewStreamWrapper(baos)) {
                out.writeUTF(split.splitId());
                return baos.toByteArray();
            }
        }
        @Override
        public LongSplit deserialize(int version, byte[] serialized) throws IOException {
            try (ByteArrayInputStream bais = new ByteArrayInputStream(serialized);
                 DataInputViewStreamWrapper in = new DataInputViewStreamWrapper(bais)) {
                return new LongSplit(in.readUTF());
            }
        }
    }

    private static class LongReader implements SourceReader<Long, LongSplit> {
        private boolean hasSplit = false;
        private long counter = 0;

        @Override public void start() {}


        @Override
        public InputStatus pollNext(ReaderOutput<Long> output) throws Exception {
            if (hasSplit) {

                if (counter % 1000 == 0) {
                    Thread.sleep(5);
                }
                output.collect(counter++);
                return InputStatus.MORE_AVAILABLE;
            }
            return InputStatus.NOTHING_AVAILABLE;
        }

        @Override public List<LongSplit> snapshotState(long checkpointId) { return Collections.emptyList(); }
        @Override public CompletableFuture<Void> isAvailable() { return CompletableFuture.completedFuture(null); }
        @Override public void addSplits(List<LongSplit> splits) { this.hasSplit = true; }
        @Override public void notifyNoMoreSplits() {}
        @Override public void close() throws Exception {}
    }

    private static class LongEnumerator implements SplitEnumerator<LongSplit, Void> {
        private final SplitEnumeratorContext<LongSplit> context;
        public LongEnumerator(SplitEnumeratorContext<LongSplit> context) { this.context = context; }
        @Override public void start() {}
        @Override
        public void addReader(int subtaskId) {
            context.assignSplit(new LongSplit("split-" + subtaskId), subtaskId);
        }
        @Override public void handleSplitRequest(int subtaskId, String requesterHostname) {}
        @Override public void addSplitsBack(List<LongSplit> splits, int subtaskId) {}
        @Override public Void snapshotState(long checkpointId) { return null; }
        @Override public void close() {}
    }
}