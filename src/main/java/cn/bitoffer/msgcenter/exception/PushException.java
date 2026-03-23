package cn.bitoffer.msgcenter.exception;

public class PushException extends BusinessException {
    private final PushFailureType failureType;

    public PushException(PushFailureType failureType, String message) {
        super(ErrorCode.PUSH_MSG_ERROR, message);
        this.failureType = failureType;
    }

    public PushFailureType getFailureType() {
        return failureType;
    }
}
