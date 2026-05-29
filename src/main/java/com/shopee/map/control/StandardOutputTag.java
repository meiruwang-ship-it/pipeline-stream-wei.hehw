package com.shopee.map.control;

import com.shopee.map.schema.MQSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;

import static com.shopee.map.control.ControlConst.REFRESH_DELETE;

class StandardOutputTag extends ProcessFunction<Tuple2<ControlMessage, String>, Tuple2<ControlMessage, String>> {
    @Override
    public void processElement(Tuple2<ControlMessage, String> controlMessageStringTuple2, ProcessFunction<Tuple2<ControlMessage, String>, Tuple2<ControlMessage, String>>.Context context, Collector<Tuple2<ControlMessage, String>> collector) throws Exception {
        // 联调debug使用，线上需删除
        TraceMsg traceMsg = controlMessageStringTuple2.f0.getTraceMsg();
        MQSchema mqInfo = controlMessageStringTuple2.f0.getMqInfo();
        String message_type = mqInfo.getStandard_info().getMessage_type();
        switch (message_type) {
            case "new_poi":
            case "hot_fix_new":
                context.output(new OutputTag<Tuple2<ControlMessage, String>>("new_poi"){}, controlMessageStringTuple2);
                break;
            case "update_aggregate":
                context.output(new OutputTag<Tuple2<ControlMessage, String>>("update_aggregate"){}, controlMessageStringTuple2);
                break;
            case "refresh":
                context.output(new OutputTag<Tuple2<ControlMessage,String>>("refresh"){},controlMessageStringTuple2);
                break;
            case "update_no_aggregate":
                context.output(new OutputTag<Tuple2<ControlMessage,String>>("update_no_aggregate"){},controlMessageStringTuple2);
                break;
            case "hot_fix_update":
                context.output(new OutputTag<Tuple2<ControlMessage,String>>("hot_fix_update"){},controlMessageStringTuple2);
                break;
            case "hot_fix_delete":
                context.output(new OutputTag<Tuple2<ControlMessage,String>>("hot_fix_delete"){},controlMessageStringTuple2);
                break;
            case "split":
                context.output(new OutputTag<Tuple2<ControlMessage,String>>("split"){},controlMessageStringTuple2);
                break;
            case "merge":
                context.output(new OutputTag<Tuple2<ControlMessage,String>>("merge"){},controlMessageStringTuple2);
                break;
            case "split_specified_cluster":
                context.output(new OutputTag<Tuple2<ControlMessage,String>>("split_specified_cluster"){},controlMessageStringTuple2);
                break;
            case "split_independent_cluster":
                context.output(new OutputTag<Tuple2<ControlMessage,String>>("split_independent_cluster"){},controlMessageStringTuple2);
                break;
            case "split_no_reverse":
                context.output(new OutputTag<Tuple2<ControlMessage,String>>("split_no_reverse"){},controlMessageStringTuple2);
                break;
            case ControlConst.REFRESH_DELETE:
                context.output(new OutputTag<Tuple2<ControlMessage,String>>(ControlConst.REFRESH_DELETE){},controlMessageStringTuple2);
                break;
            case ControlConst.MULTI_MERGE:
                context.output(new OutputTag<Tuple2<ControlMessage,String>>(ControlConst.MULTI_MERGE){},controlMessageStringTuple2);
                break;
            case ControlConst.PoiPlatformNewPoi:
                context.output(new OutputTag<Tuple2<ControlMessage,String>>(ControlConst.PoiPlatformNewPoi){},controlMessageStringTuple2);
                break;
            case ControlConst.PoiPlatformUpdatePoi:
                context.output(new OutputTag<Tuple2<ControlMessage,String>>(ControlConst.PoiPlatformUpdatePoi){},controlMessageStringTuple2);
                break;
            case ControlConst.PoiPlatformUpdateParentchildRelationship:
                context.output(new OutputTag<Tuple2<ControlMessage,String>>(ControlConst.PoiPlatformUpdateParentchildRelationship){},controlMessageStringTuple2);
                break;
            default:
                ControlConst.traceLog(traceMsg,"standard StandardOutputTag message_type error","message_type:"+message_type,ControlConst.STANDARD_INVALID_MESSAGE_ERROR);
                break;
        }
    }
}
