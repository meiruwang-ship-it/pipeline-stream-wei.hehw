package com.shopee.map.fusion;

import lombok.Data;
import lombok.ToString;
import org.apache.flink.table.planner.expressions.In;

import java.util.*;
import java.util.stream.Collectors;

@Data
@ToString
public class DynamicConfig {
    Map<String,Integer> datasource;
    Map<String,Integer> address;
    Map<String,Integer> location;
}
