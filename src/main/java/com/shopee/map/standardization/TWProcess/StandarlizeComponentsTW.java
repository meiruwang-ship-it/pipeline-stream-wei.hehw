package com.shopee.map.standardization.TWProcess;

import com.shopee.map.schema.ODSPoiPlatformSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.standardization.PPHbase;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.ToString;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;

import java.text.Normalizer;
import java.util.*;
import java.util.regex.Pattern;

import static com.shopee.map.utils.AccessUtil.PoiPlatformOperationUndelete;

public class StandarlizeComponentsTW extends RichFlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String,String>, TraceMsg>> {

    @Override
    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws Exception {

        InputMessage inputMessage = input.f0;
        TraceMsg traceMsg = input.f2;
        if (inputMessage.getSource().equals(AccessUtil.PoiPlatform)) {
            ODSPoiPlatformSchema ods = GsonUtil.GsonToBean(inputMessage.getOds_content(), ODSPoiPlatformSchema.class);
            if (AccessUtil.PoiPlatformOperationDelete.equals(ods.getType())
                    || PoiPlatformOperationUndelete.equals(ods.getType())) {
// 对poi的delete、undelete操作不需要处理地址内容
                traceMsg.addEvent("skip_standardization", "for poi delete/undelete");
                collector.collect(input);
                return ;
            }
        }
        //后续可以参考一下 https://confluence.shopee.io/pages/viewpage.action?pageId=2442084670

        collector.collect(input);
        return;
    }

}
