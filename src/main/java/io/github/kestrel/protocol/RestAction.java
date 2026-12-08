package io.github.kestrel.protocol;

/**
 * Elasticsearch REST action categories aligned with ES official rest/action packages,
 * with unambiguous read/write semantics across ES 6, 7, and 8.
 */
public enum RestAction {

    SEARCH(false),
    GET_DOC(false),
    INDEX_DOC(true),
    DELETE_DOC(true),
    BULK(true),
    INDEX_READ(false),
    INDEX_WRITE(true),
    CLUSTER_READ(false),
    CLUSTER_WRITE(true),
    UNKNOWN(false);

    private final boolean writeOperation;

    RestAction(boolean writeOperation) {
        this.writeOperation = writeOperation;
    }

    public boolean isWriteOperation() {
        return writeOperation;
    }

    public boolean isReadOnly() {
        return !writeOperation;
    }
}
