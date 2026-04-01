package cn.bitoffer.msgcenter.model.dto;

public class DltReplayReq {
    private String msgId;
    private Boolean immediate;

    public String getMsgId() {
        return msgId;
    }

    public void setMsgId(String msgId) {
        this.msgId = msgId;
    }

    public Boolean getImmediate() {
        return immediate;
    }

    public void setImmediate(Boolean immediate) {
        this.immediate = immediate;
    }
}
