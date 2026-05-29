package com.shopee.map.aggregate;

import co.elastic.clients.elasticsearch.ElasticsearchAsyncClient;
import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import com.shopee.map.schema.IndexESSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.ESUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.async.ResultFuture;
import org.apache.flink.streaming.api.functions.async.RichAsyncFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.function.Supplier;


public class RecallESProcessFunctionAsyncAdapter extends RichFlatMapFunction<Tuple2<AggregateMessage, AggregateMessage>, AggregateMessage> {

        @Override
        public void flatMap(Tuple2<AggregateMessage, AggregateMessage> input, Collector<AggregateMessage> collector) {
            AggregateMessage aggregateMessage = input.getField(0);
            if (aggregateMessage == null) {
                System.out.println("aggregate_message_is_null, input msg is: " + input.toString());
                return;
            }
            
            collector.collect(aggregateMessage);
        }
    }
