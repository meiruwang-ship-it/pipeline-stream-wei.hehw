package com.shopee.map.aggregate;

public class InputMessage {
    public String producer;
    public String message_type;
    public String pp_id;
    public int send_time;
    public DebugInfo debug_info;
    public ControlInfo control_info;
    public RawInputMessage raw;
    public String  error;
    public boolean is_need_distribute;

    public InputMessage() {}

    static public InputMessage getInputMessage(RawInputMessage raw) {
        InputMessage inputMessage = new InputMessage();
        try {
            inputMessage.error = "";
            inputMessage.raw = raw;
            inputMessage.producer = raw.producer;
            inputMessage.message_type = raw.message_type;
            inputMessage.pp_id = raw.pp_id;
            inputMessage.send_time = raw.send_time;
            inputMessage.debug_info = raw.debug_info;
            inputMessage.control_info = new ControlInfo();
            inputMessage.control_info.ppid = raw.control_info.getControlAggregateSchema().getPp_id();
            inputMessage.control_info.reverseIndexIds = raw.control_info.getControlAggregateSchema().getReverse_index_ids();
        } catch (Exception e) {
            inputMessage.error = e.getMessage();
        }
        return inputMessage;

    }
}
