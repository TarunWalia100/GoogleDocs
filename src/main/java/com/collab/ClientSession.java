package com.collab;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
class ClientSession {
    private String sessionId;
    private String clientId;
    private String documentId;
    private String userId;
    private long lastKnownRevision;
    private long connectedAt;
}
