package com.shopee.map.distribute;

import com.shopee.map.schema.DistributeSchema;
import org.apache.flink.streaming.api.functions.sink.filesystem.PartFileInfo;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.CheckpointRollingPolicy;

import java.io.IOException;

public class DistributeRollingPolicy extends CheckpointRollingPolicy<DistributeSchema,String> {
    @Override
    public boolean shouldRollOnEvent(PartFileInfo<String> partFileInfo, DistributeSchema distributeSchema) throws IOException {
        return false;
    }

    @Override
    public boolean shouldRollOnProcessingTime(PartFileInfo<String> partFileInfo, long l) throws IOException {
        return false;
    }
}
