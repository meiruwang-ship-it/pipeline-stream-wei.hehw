package com.shopee.map.distribute;

import com.shopee.map.schema.DistributeSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.fs.Path;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.functions.sink.filesystem.StreamingFileSink;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;

import java.util.Properties;
import java.util.UUID;

public class DistributeFileSink extends StreamingFileSink<DistributeSchema> {

    public DistributeFileSink(String path) {
        super(StreamingFileSink.forBulkFormat(new Path(path), DistributeAvroParquetWriters.forReflectRecord(DistributeSchema.class))
                .withRollingPolicy(OnCheckpointRollingPolicy.build())
                .withBucketAssigner(new DistributeBucketAssigner(30))
                ,1000L);
    }

    @Override
    public void invoke(DistributeSchema value, Context context) throws Exception {


        try {
            super.invoke(value, context);
            Distribute.LOGGER.info("write success:"+GsonUtil.BeanToJson(value));
        }
        catch (Exception e){
            TraceMsg traceMsg = TraceMsg.newModuleTraceMsg(TraceMsg.MODULE_DISTRIBUTE);
            String distributeInfo = GsonUtil.BeanToJson(value);
            traceMsg.addEvent("sink to hdfs distributeInfo","distributeInfo:"+distributeInfo);
            DistributeConst.traceLog(traceMsg,"sink to hdfs failed",CommonUtil.getStackTrace(e),DistributeConst.SINK_TO_HDFS_ERROR);
        }

    }

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        super.initializeState(context);
    }


    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        super.snapshotState(context);
    }

    @Override
    public void finish() throws Exception {
        super.finish();
    }

    @Override
    public void notifyCheckpointAborted(long checkpointId) {
        super.notifyCheckpointAborted(checkpointId);
    }

    @Override
    public void notifyCheckpointComplete(long checkpointId) throws Exception {
        super.notifyCheckpointComplete(checkpointId);
    }


    @Override
    public void close() throws Exception {
        super.close();
    }
}
