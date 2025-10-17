// ============================================================================
// DOCUMENT COORDINATOR - Manages document state and OT
// ============================================================================

package com.collab;


import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.locks.ReentrantReadWriteLock;

@Slf4j
@Component
public class DocumentCoordinator {

    private final OTEngine otEngine;
    private final Map<String, DocumentContext> documents = new ConcurrentHashMap<>();

    public DocumentCoordinator(OTEngine otEngine) {
        this.otEngine = otEngine;
    }

    /**
     * Process incoming operation from client
     */
    public OperationRecord processOperation(String documentId, Operation operation) {
        DocumentContext ctx = documents.computeIfAbsent(documentId,
                id -> new DocumentContext(id));

        ctx.writeLock.lock();
        try {
            // Transform operation against all operations since base revision
            Operation transformed = transformOperation(ctx, operation);

            // Apply to document state
            String newContent = otEngine.applyOperation(ctx.state.getContent(), transformed);
            ctx.state.setContent(newContent);
            ctx.state.setCurrentRevision(ctx.state.getCurrentRevision() + 1);
            ctx.state.setLastModified(System.currentTimeMillis());

            // Store in history
            OperationRecord record = OperationRecord.builder()
                    .id(UUID.randomUUID().toString())
                    .documentId(documentId)
                    .operation(transformed)
                    .revision(ctx.state.getCurrentRevision())
                    .timestamp(System.currentTimeMillis())
                    .build();

            ctx.history.add(record);

            // Maintain sliding window (keep last 1000 operations)
            if (ctx.history.size() > 1000) {
                ctx.history.remove(0);
            }

            log.info("Applied operation on doc {}, revision {}",
                    documentId, ctx.state.getCurrentRevision());

            return record;

        } finally {
            ctx.writeLock.unlock();
        }
    }

    private Operation transformOperation(DocumentContext ctx, Operation clientOp) {
        Operation transformed = clientOp.copy();

        // Find operations after client's base revision
        for (OperationRecord record : ctx.history) {
            if (record.getRevision() > clientOp.getBaseRevision()) {
                TransformResult result = otEngine.transform(
                        transformed, record.getOperation());
                transformed = result.getOp1();
            }
        }

        return transformed;
    }

    /**
     * Get operations since a specific revision (for client sync)
     */
    public List<OperationRecord> getOperationsSince(String documentId, long revision) {
        DocumentContext ctx = documents.get(documentId);
        if (ctx == null) return Collections.emptyList();

        ctx.readLock.lock();
        try {
            List<OperationRecord> result = new ArrayList<>();
            for (OperationRecord record : ctx.history) {
                if (record.getRevision() > revision) {
                    result.add(record);
                }
            }
            return result;
        } finally {
            ctx.readLock.unlock();
        }
    }

    public DocumentState getDocumentState(String documentId) {
        DocumentContext ctx = documents.get(documentId);
        if (ctx == null) return null;

        ctx.readLock.lock();
        try {
            return ctx.state;
        } finally {
            ctx.readLock.unlock();
        }
    }

    private static class DocumentContext {
        final DocumentState state;
        final List<OperationRecord> history = new ArrayList<>();
        final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();
        final ReentrantReadWriteLock.ReadLock readLock = lock.readLock();
        final ReentrantReadWriteLock.WriteLock writeLock = lock.writeLock();

        DocumentContext(String documentId) {
            this.state = DocumentState.builder()
                    .documentId(documentId)
                    .content("")
                    .currentRevision(0)
                    .lastModified(System.currentTimeMillis())
                    .activeConnections(0)
                    .build();
        }
    }
}
