package com.shopee.map.access;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class ODSHbaseTest {

    public static void main(String[] args) {
        ODSHbase.Init(true);
        System.out.println(ODSHbase.getHbaseTableName("ID", null));
    }

    @Test
    void getHbaseTableName() {
        ODSHbase.Init(true);
        System.out.println(ODSHbase.getHbaseTableName("ID", null));
    }
}