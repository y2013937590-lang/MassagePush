package cn.bitoffer.msgcenter.model.dto;

import cn.bitoffer.msgcenter.exception.PushFailureType;

public class DltMsgReq {
    private SendMsgReq request;
    private PushFailureType failureType;
    private String reason;
    private int retryCount;
    private long createdAt;
    private Long replayedAt;
    private int replayCount;

    public SendMsgReq getRequest() {
        return request;
    }

    public void setRequest(SendMsgReq request) {
        this.request = request;
    }

    public PushFailureType getFailureType() {
        return failureType;
    }

    public void setFailureType(PushFailureType failureType) {
        this.failureType = failureType;
    }

    public String getReason() {
        return reason;
    }

    public void setReason(String reason) {
        this.reason = reason;
    }

    public int getRetryCount() {
        return retryCount;
    }

    public void setRetryCount(int retryCount) {
        this.retryCount = retryCount;
    }

    public long getCreatedAt() {
        return createdAt;
    }

    public void setCreatedAt(long createdAt) {
        this.createdAt = createdAt;
    }

    public Long getReplayedAt() {
        return replayedAt;
    }

    public void setReplayedAt(Long replayedAt) {
        this.replayedAt = replayedAt;
    }

    public int getReplayCount() {
        return replayCount;
    }

    public void setReplayCount(int replayCount) {
        this.replayCount = replayCount;
    }
}
