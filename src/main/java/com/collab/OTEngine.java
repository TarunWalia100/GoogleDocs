package com.collab;


import org.springframework.stereotype.Component;


@Component
public class OTEngine {

    /**
     * Transform two concurrent operations
     * Returns transformed versions that maintain intention
     */
    public TransformResult transform(Operation op1, Operation op2) {
        Operation transformed1 = op1.copy();
        Operation transformed2 = op2.copy();

        // INSERT vs INSERT
        if (op1.getType() == Operation.OperationType.INSERT &&
                op2.getType() == Operation.OperationType.INSERT) {
            return transformInsertInsert(transformed1, transformed2);
        }

        // INSERT vs DELETE
        if (op1.getType() == Operation.OperationType.INSERT &&
                op2.getType() == Operation.OperationType.DELETE) {
            return transformInsertDelete(transformed1, transformed2);
        }

        // DELETE vs INSERT
        if (op1.getType() == Operation.OperationType.DELETE &&
                op2.getType() == Operation.OperationType.INSERT) {
            TransformResult result = transformInsertDelete(transformed2, transformed1);
            return new TransformResult(result.getOp2(), result.getOp1());
        }

        // DELETE vs DELETE
        if (op1.getType() == Operation.OperationType.DELETE &&
                op2.getType() == Operation.OperationType.DELETE) {
            return transformDeleteDelete(transformed1, transformed2);
        }

        return new TransformResult(transformed1, transformed2);
    }

    private TransformResult transformInsertInsert(Operation op1, Operation op2) {
        // If insertions at same position, break tie by client ID
        if (op1.getPosition() == op2.getPosition()) {
            if (op1.getClientId().compareTo(op2.getClientId()) < 0) {
                op2.setPosition(op2.getPosition() + op1.getContent().length());
            } else {
                op1.setPosition(op1.getPosition() + op2.getContent().length());
            }
        } else if (op1.getPosition() < op2.getPosition()) {
            op2.setPosition(op2.getPosition() + op1.getContent().length());
        } else {
            op1.setPosition(op1.getPosition() + op2.getContent().length());
        }
        return new TransformResult(op1, op2);
    }

    private TransformResult transformInsertDelete(Operation insert, Operation delete) {
        if (insert.getPosition() <= delete.getPosition()) {
            // Insert is before delete, shift delete position
            delete.setPosition(delete.getPosition() + insert.getContent().length());
        } else if (insert.getPosition() >= delete.getPosition() + delete.getLength()) {
            // Insert is after delete range, shift insert position
            insert.setPosition(insert.getPosition() - delete.getLength());
        } else {
            // Insert is within delete range, adjust delete length
            delete.setLength(delete.getLength() + insert.getContent().length());
        }
        return new TransformResult(insert, delete);
    }

    private TransformResult transformDeleteDelete(Operation op1, Operation op2) {
        int op1End = op1.getPosition() + op1.getLength();
        int op2End = op2.getPosition() + op2.getLength();

        // No overlap
        if (op1End <= op2.getPosition()) {
            op2.setPosition(op2.getPosition() - op1.getLength());
        } else if (op2End <= op1.getPosition()) {
            op1.setPosition(op1.getPosition() - op2.getLength());
        }
        // Partial or complete overlap
        else {
            int overlapStart = Math.max(op1.getPosition(), op2.getPosition());
            int overlapEnd = Math.min(op1End, op2End);
            int overlapLength = overlapEnd - overlapStart;

            op1.setLength(op1.getLength() - overlapLength);
            op2.setLength(op2.getLength() - overlapLength);

            if (op1.getPosition() > op2.getPosition()) {
                op1.setPosition(op2.getPosition());
            } else {
                op2.setPosition(op1.getPosition());
            }
        }
        return new TransformResult(op1, op2);
    }

    /**
     * Apply an operation to document content
     */
    public String applyOperation(String content, Operation op) {
        StringBuilder sb = new StringBuilder(content);

        switch (op.getType()) {
            case INSERT:
                if (op.getPosition() > sb.length()) {
                    throw new IllegalArgumentException("Insert position out of bounds");
                }
                sb.insert(op.getPosition(), op.getContent());
                break;

            case DELETE:
                int endPos = op.getPosition() + op.getLength();
                if (endPos > sb.length()) {
                    throw new IllegalArgumentException("Delete range out of bounds");
                }
                sb.delete(op.getPosition(), endPos);
                break;

            case RETAIN:
                // No-op for content, used for cursor positioning
                break;
        }

        return sb.toString();
    }


}
