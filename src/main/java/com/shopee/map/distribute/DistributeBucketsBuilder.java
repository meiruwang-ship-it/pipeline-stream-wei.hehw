package com.shopee.map.distribute;

import org.apache.flink.streaming.api.functions.sink.filesystem.BucketWriter;
import org.apache.flink.streaming.api.functions.sink.filesystem.Buckets;
import org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileSink;

import java.io.IOException;

public class DistributeBucketsBuilder extends StreamingFileSink.BucketsBuilder {
    @Override
    public BucketWriter createBucketWriter() throws IOException {
        return null;
    }

    @Override
    public Buckets createBuckets(int i) throws IOException {
        return null;
    }
}
