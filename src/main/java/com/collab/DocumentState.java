package com.collab;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class DocumentState {
    private String documentId;
    private String content;
    private long currentRevision;
    private long lastModified;
    private int activeConnections;
}