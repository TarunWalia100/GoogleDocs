// ============================================================================
// WEBSOCKET HANDLER - Ingestion & Broadcast
// ============================================================================

package com.collab;


import com.fasterxml.jackson.databind.ObjectMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.web.socket .*;
        import org.springframework.web.socket.handler.TextWebSocketHandler;

import java.util .*;
        import java.util.concurrent.ConcurrentHashMap;

@Slf4j
@Component
public class CollaborationWebSocketHandler extends TextWebSocketHandler {

    private final DocumentCoordinator coordinator;
    private final ObjectMapper objectMapper;
    private final Map<String, Set<WebSocketSession>> documentSessions = new ConcurrentHashMap<>();
    private final Map<String, ClientSession> sessionRegistry = new ConcurrentHashMap<>();

    public CollaborationWebSocketHandler(DocumentCoordinator coordinator,
                                         ObjectMapper objectMapper) {
        this.coordinator = coordinator;
        this.objectMapper = objectMapper;
    }

    @Override
    public void afterConnectionEstablished(WebSocketSession session) {
        log.info("WebSocket connection established: {}", session.getId());
    }

    @Override
    protected void handleTextMessage(WebSocketSession session, TextMessage message)
            throws Exception {

        Map<String, Object> payload = objectMapper.readValue(
                message.getPayload(), Map.class);

        String messageType = (String) payload.get("type");

        switch (messageType) {
            case "join":
                handleJoin(session, payload);
                break;

            case "operation":
                handleOperation(session, payload);
                break;

            case "sync":
                handleSync(session, payload);
                break;

            default:
                log.warn("Unknown message type: {}", messageType);
        }
    }

    private void handleJoin(WebSocketSession session, Map<String, Object> payload)
            throws Exception {

        String documentId = (String) payload.get("documentId");
        String userId = (String) payload.get("userId");
        long lastRevision = ((Number) payload.getOrDefault("lastRevision", 0)).longValue();

        // Register session
        ClientSession clientSession = ClientSession.builder()
                .sessionId(session.getId())
                .clientId(session.getId())
                .documentId(documentId)
                .userId(userId)
                .lastKnownRevision(lastRevision)
                .connectedAt(System.currentTimeMillis())
                .build();

        sessionRegistry.put(session.getId(), clientSession);

        // Add to document session pool
        documentSessions.computeIfAbsent(documentId, k -> ConcurrentHashMap.newKeySet())
                .add(session);

        // Send current state
        Map<String, Object> response = new HashMap<>();
        response.put("type", "joined");
        response.put("documentId", documentId);
        response.put("currentRevision",
                coordinator.getDocumentState(documentId).getCurrentRevision());

        session.sendMessage(new TextMessage(objectMapper.writeValueAsString(response)));

        log.info("Client {} joined document {}", userId, documentId);
    }

    private void handleOperation(WebSocketSession session, Map<String, Object> payload)
            throws Exception {

        ClientSession clientSession = sessionRegistry.get(session.getId());
        if (clientSession == null) return;

        // Parse operation
        Map<String, Object> opData = (Map<String, Object>) payload.get("operation");
        Operation operation = Operation.builder()
                .type(Operation.OperationType.valueOf((String) opData.get("type")))
                .position(((Number) opData.get("position")).intValue())
                .content((String) opData.get("content"))
                .length(((Number) opData.getOrDefault("length", 0)).intValue())
                .baseRevision(((Number) opData.get("baseRevision")).longValue())
                .clientId(clientSession.getClientId())
                .clientSeqNum(((Number) opData.get("clientSeqNum")).longValue())
                .timestamp(System.currentTimeMillis())
                .build();

        // Process through OT
        OperationRecord record = coordinator.processOperation(
                clientSession.getDocumentId(), operation);

        // Broadcast to all clients except sender
        broadcastOperation(clientSession.getDocumentId(), session.getId(), record);

        // Send acknowledgment to sender
        Map<String, Object> ack = new HashMap<>();
        ack.put("type", "ack");
        ack.put("clientSeqNum", operation.getClientSeqNum());
        ack.put("serverRevision", record.getRevision());

        session.sendMessage(new TextMessage(objectMapper.writeValueAsString(ack)));
    }

    private void handleSync(WebSocketSession session, Map<String, Object> payload)
            throws Exception {

        ClientSession clientSession = sessionRegistry.get(session.getId());
        if (clientSession == null) return;

        long fromRevision = ((Number) payload.get("fromRevision")).longValue();

        List<OperationRecord> operations = coordinator.getOperationsSince(
                clientSession.getDocumentId(), fromRevision);

        Map<String, Object> response = new HashMap<>();
        response.put("type", "sync");
        response.put("operations", operations);

        session.sendMessage(new TextMessage(objectMapper.writeValueAsString(response)));
    }

    private void broadcastOperation(String documentId, String senderSessionId,
                                    OperationRecord record) {

        Set<WebSocketSession> sessions = documentSessions.get(documentId);
        if (sessions == null) return;

        Map<String, Object> broadcast = new HashMap<>();
        broadcast.put("type", "operation");
        broadcast.put("operation", record.getOperation());
        broadcast.put("revision", record.getRevision());

        String message;
        try {
            message = objectMapper.writeValueAsString(broadcast);
        } catch (Exception e) {
            log.error("Failed to serialize broadcast message", e);
            return;
        }

        sessions.forEach(session -> {
            if (!session.getId().equals(senderSessionId) && session.isOpen()) {
                try {
                    session.sendMessage(new TextMessage(message));
                } catch (Exception e) {
                    log.error("Failed to send message to session {}", session.getId(), e);
                }
            }
        });
    }

    @Override
    public void afterConnectionClosed(WebSocketSession session, CloseStatus status) {
        ClientSession clientSession = sessionRegistry.remove(session.getId());
        if (clientSession != null) {
            Set<WebSocketSession> sessions = documentSessions.get(clientSession.getDocumentId());
            if (sessions != null) {
                sessions.remove(session);
            }
            log.info("Client {} disconnected from document {}",
                    clientSession.getUserId(), clientSession.getDocumentId());
        }
    }
}
