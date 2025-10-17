// ============================================================================
// DOMAIN MODELS
// ============================================================================

package com.collab;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;


@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class Operation {
     String id;
     OperationType type;
     int position;
     String content;
     int length;
     long baseRevision;
     String clientId;
     long clientSeqNum;
     long timestamp;

    public Operation copy() {
        return Operation.builder()
                .id(this.id)
                .type(this.type)
                .position(this.position)
                .content(this.content)
                .length(this.length)
                .baseRevision(this.baseRevision)
                .clientId(this.clientId)
                .clientSeqNum(this.clientSeqNum)
                .timestamp(this.timestamp)
                .build();
    }

    public enum OperationType {
        INSERT, DELETE, RETAIN
    }
}







