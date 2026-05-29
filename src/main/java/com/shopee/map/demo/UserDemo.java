package com.shopee.map.demo;

public class UserDemo {
    private Integer userid;

    public Integer getUserid() {
        return userid;
    }

    public void setUserid(Integer userid) {
        this.userid = userid;
    }

    public Double getCost() {
        return cost;
    }

    public void setCost(Double cost) {
        this.cost = cost;
    }

    private Double cost;


    public UserDemo(Integer userid, Double cost) {
        this.userid = userid;
        this.cost = cost;
    }

    @Override
    public String toString() {
        return "user_id:"+userid.toString()+","+"cost:"+cost.toString();
    }
}
