package com.shopee.map.aggregate;

import com.shopee.map.schema.*;

import java.util.ArrayList;
import java.util.List;


public class AggregateMessage {

    InputMessage inputMessage;
    OutputMessage outputMessage;
    String  outputMessageJson;
    OutputMessage outputMessageToAccess;
    String  outputMessageToAccessJson;
    RawInputMessage rawInputMessage;
    TraceMsg traceMessage;
    public String rawMsg;
    public String priority;
    public PPSchema pp;

//     如果开启了向量召回，且通过向量召回的index id 在es中能够查到数据，查到的数据也会加入到esDatas中，主要是便于后面步骤中统一进行判重打分等处理
    public List<IndexESSchema> esDatas = new ArrayList<>();
    public List<AggregateScore> esDatasScoreListSorted = new ArrayList<>();
    public List<AggregateScore> algoScoreListSorted = new ArrayList<>();
    public List<IndexESSchema> vectorEsDatas = new ArrayList<>(); // 只存储es中没有召回的index
    public List<String> esRecalledIndexIds = new ArrayList<>(); // 存储所有es召回(即引入milvus之前的召回方式)的index id
    public List<String> vectorRecalledIndexIds = new ArrayList<>(); // 存储所有milvus召回的index id
    public String region;
    public String similarityResult;
    public boolean esRecallEmpty;
    public boolean vectorRecallEmpty;
    public boolean udf_has_error;
    public boolean needRecallMilvus;

    public AggregateMessage(String msg, String priority) {
        this.rawMsg = msg;

        this.traceMessage = TraceMsg.newAggregateTraceMsg();
        this.traceMessage.raw_message = msg;
        this.traceMessage.priority = priority;
        this.priority = priority;
        this.region = Region.ID; // default
        this.traceMessage.region = this.region;


        this.traceMessage.message_type = "receive_input_msg";
        this.traceMessage.message_content = "msg_source: " + priority + ", message: " + msg;
        this.traceMessage.addEvent(this.traceMessage.message_type, this.traceMessage.message_content);

        try {
            this.rawInputMessage  = RawInputMessage.getRawInputMessage(msg);
        } catch (Exception e) {
            this.traceMessage.has_error = true;
            this.traceMessage.addErrorCode(AggregateConst.ECODE_PARSE_INPUT_FAILED);

            this.traceMessage.message_type = "parse_input_message_failed";
            this.traceMessage.message_content = e.getMessage();
            this.traceMessage.addEvent(this.traceMessage.message_type, this.traceMessage.message_content);

            this.traceMessage.message_type = AggregateConst.ERROR_TYPE_SET_ERROR;
            this.traceMessage.message_content = this.getClass().toString();
            this.traceMessage.addEvent(this.traceMessage.message_type, this.traceMessage.message_content);

            return;
        }

        if (this.rawInputMessage.region != null) {
            this.region = this.rawInputMessage.region.trim();
            this.traceMessage.region = this.region;

        }

        this.traceMessage.message_type = "parse_input_message_succeed";
        this.traceMessage.message_content = "";
        this.traceMessage.addEvent(this.traceMessage.message_type, this.traceMessage.message_content);

        this.traceMessage.pp_id = this.rawInputMessage.pp_id;
        if (null == this.traceMessage.trace_id || "".equals(this.traceMessage.trace_id)) {
            this.traceMessage.trace_id = this.rawInputMessage.debug_info.trace_id;;
        }
        if (null != this.rawInputMessage.debug_info.version) {
            this.traceMessage.version = this.rawInputMessage.debug_info.version;
        }
        if (this.rawInputMessage.standard_info != null) {
            this.traceMessage.source = this.rawInputMessage.standard_info.getSource();
        }

        this.inputMessage = InputMessage.getInputMessage(this.rawInputMessage);
        this.outputMessage = new OutputMessage(
                this.inputMessage.pp_id,
                this.inputMessage.debug_info,
                this.rawInputMessage.standard_info,
                this.rawInputMessage.control_info,
                this.region
        );
        this.outputMessage.is_need_distribute = this.rawInputMessage.is_need_distribute;
//        默认值， udf无错误
        this.udf_has_error = false;
    }

    public AggregateMessage() {}
}


