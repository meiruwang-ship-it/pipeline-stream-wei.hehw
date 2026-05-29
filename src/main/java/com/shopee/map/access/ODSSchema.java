package com.shopee.map.access;

import com.shopee.map.fusion.HbaseUtil;
import java.io.IOException;


public class ODSSchema {
    private String rowKey;
    private ODSContent content;

    public ODSSchema(String rowKey, ODSContent content) {
        this.rowKey = rowKey;
        this.content = content;
    }

    public String getRowKey() {
        return rowKey;
    }

    public void setRowKey(String rowKey) {
        this.rowKey = rowKey;
    }

    public ODSContent getContent() {
        return content;
    }

    public void setContent(ODSContent content) {
        this.content = content;
    }
}

