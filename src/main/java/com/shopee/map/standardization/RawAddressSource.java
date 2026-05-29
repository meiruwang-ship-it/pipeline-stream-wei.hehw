package com.shopee.map.standardization;

import org.apache.flink.streaming.api.functions.source.SourceFunction;
import org.apache.hadoop.yarn.webapp.hamlet.Hamlet;

public class RawAddressSource implements SourceFunction<String> {
    private Boolean running = true;
    @Override
    public void run(SourceContext<String> sourceContext) throws Exception {

        while (running) {
            sourceContext.collect("32/4 ม.3 คลองบางโสนนอก ต.ศาลากลาง อ.บางกรวย จ.นนทบุรี 11130");
            sourceContext.collect("121/1 เคหะพรพระร่วงประสิทธิ์ อาคาร 1 ชั้น 1 ซอยสุขาภิบาล 5 ซ.32แยก 10 แขวงออเงิน");
            Thread.sleep(1);
        }
    }

    @Override
    public void cancel() {
        running = false;

    }
}
