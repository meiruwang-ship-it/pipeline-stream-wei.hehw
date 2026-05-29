package com.shopee.map.access;

import com.shopee.map.utils.GsonUtil;

public class ODSContent {
    public String originContent;
    public DebugInfo debugInfo;
    public MsgInfo msgInfo;

    public ODSContent(String originContent, DebugInfo debugInfo, MsgInfo msgInfo) {
        this.originContent = originContent;
        this.debugInfo = debugInfo;
        this.msgInfo = msgInfo;
    }

    public String getOriginContent() {
        return originContent;
    }

    public void setOriginContent(String originContent) {
        this.originContent = originContent;
    }

    public DebugInfo getDebugInfo() {
        return debugInfo;
    }

    public void setDebugInfo(DebugInfo debugInfo) {
        this.debugInfo = debugInfo;
    }

    public MsgInfo getMsgInfo() {
        return msgInfo;
    }

    public void setMsgInfo(MsgInfo msgInfo) {
        this.msgInfo = msgInfo;
    }

    @Override
    public String toString() {
        return "ODSContent{" +
                "originContent='" + originContent + '\'' +
                ", debugInfo=" + debugInfo +
                ", msgInfo=" + msgInfo +
                '}';
    }

    public String toJson() {
        return GsonUtil.BeanToJson(this);
    }
}
