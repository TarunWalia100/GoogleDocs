package com.collab;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
class OperationRecord {
    private String id;
    private String documentId;
    private Operation operation;
    private long revision;
    private long timestamp;
}

