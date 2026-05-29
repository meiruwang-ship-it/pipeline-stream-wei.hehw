package com.shopee.map.aggregate;

import com.shopee.map.schema.IndexESSchema;

import java.util.ArrayList;

public class RecallResult {
    public ArrayList<IndexESSchema> esDataList;
    public ArrayList<AggregateScore> esDataScoreList;

    public RecallResult(ArrayList datalist, ArrayList scoreList) {
        this.esDataList = datalist;
        this.esDataScoreList = scoreList;
    }
}
