package com.shopee.map.refresh;

import com.shopee.map.access.AccessConfig;
import com.shopee.map.access.Core;
import com.shopee.map.access.MsgInfo;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class ODSProcessFunction extends ProcessFunction<HbaseEvent, String> {
    private static final Logger logger = LoggerFactory.getLogger(ODSProcessFunction.class);
    static AccessConfig config;
    static com.shopee.map.fusion.HbaseUtil hbase;


    @Override
    public void processElement(HbaseEvent hbaseEvent, ProcessFunction<HbaseEvent, String>.Context context, Collector<String> collector) throws Exception {
        MsgInfo msgInfo = OdsCore.processODS(hbaseEvent);
        if (msgInfo != null) {
            String msgInfoStr = GsonUtil.BeanToJson(msgInfo);
            logger.info("msgInfoStr:" + msgInfoStr);
            collector.collect(msgInfoStr);
        }
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        super.open(parameters);
    }

    @Override
    public void close() throws Exception {
        super.close();
        hbase.close();
        logger.info("end success");
    }
}
