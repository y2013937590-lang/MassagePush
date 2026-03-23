package cn.bitoffer.msgcenter.exception;

public enum PushFailureType {
    RATE_LIMITED,
    TRANSIENT_ERROR,
    INVALID_RECIPIENT,
    CONTENT_ERROR
}
