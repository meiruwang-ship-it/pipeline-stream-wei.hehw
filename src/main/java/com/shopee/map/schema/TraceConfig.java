package com.shopee.map.schema;

import org.apache.flink.api.common.ExecutionConfig;

import java.io.Serializable;

public class TraceConfig extends ExecutionConfig.GlobalJobParameters {
    public String kafka_trace_server;
    public String kafka_trace_topic_high;
}
