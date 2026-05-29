package com.shopee.map.aggregate;

public class AggregateScore {
    public String place_id; // es召回的数据的place id
    public double es_score; //es给出的score
    public double sim_score; // pipeline算法包给出的score
    public boolean calSimilarityByMap;  // 是否通过算法包进行打分

    public AggregateScore(String pid, Double es_score) {
        this.place_id = pid;
        this.es_score = es_score;
    }
}
