package com.shopee.map.aggregate;

public class AggregateConst {

    final static boolean IS_TEST_ENV = true;

    final static String  AGGR_MSG_PRODUCER = "aggregate_module";
    final static String  AGGR_MSG_TYPE = "aggregate_result";
    final static String  AGGR_MSG_TYPE_INDEX_TO_MERGE = "aggregate_found_index_to_merge";

    final static String  STANDARD_MSG_PRODUCER = "STANDARD";
    final static String  CONTROL_MSG_PRODUCER = "CONTROL";


    public static final String highLabel = "high";
    public static final String midLabel = "mid";
    public static final String lowLable = "low";
    public static final String extentLabel = "extent";

    public static final String pp_extra_key_es_index = "es_index";
    public static final String pp_extra_key_es_recall_num = "es_recall_num";
    public static final String pp_extra_key_binded_index = "extent_binded_index";
    public static final String pp_extra_key_from_module = "extent_from_module";

    public static final String ERROR_TYPE_SET_ERROR = "set_error_state";

    public static final boolean FLINK_IN_TEST = false;

//    error code
    public static final String ECODE_PARSE_INPUT_FAILED = "parse_input_message_failed";
    public static final String ECODE_PRODUCER_CHECK_FAILED = "check_message_producer_failed";
    public static final String ECODE_INPUT_PROCESS_EXCEPTION = "input_process_exception";
    public static final String ECODE_RECALL_ES_EXCEPTION = "recall_es_exception";
    public static final String ECODE_RECALL_PP_EXCEPTION = "recall_pp_exception";
    public static final String ECODE_RECALL_PROCESS_EXCEPTION = "prepare_cal_similarity_json_exception";
    public static final String ECODE_CAL_SIMILARITY_PROCESS_EXCEPTION = "calculate_similarity_exception";

//    udf has error and no binded index
    public static final String ECODE_CAL_SIMILARITY_PROCESS_UDF_ERROR = "udf_has_error_not_bind_index";
    public static final String ECODE_PP_NOT_FOUND = "pp_not_found_in_hive";
    public static final String ECODE_ES_RECALL_EMPTY = "es_recall_empty";
    public static final String ECODE_ES_EXCEPTION = "es_query_exception";
    public static final String ECODE_ES_TIMEOUT = "es_query_timeout";
    public static final String ECODE_ES_EXCEPTION_FAILED_SHARDS = "es_query_failed_shards";

//     state code
    public static final String SCODE_RUNNING_INFO = "running_info";
    public static final String SCODE_INDEX_BINDING_SUCCEED_TO_EXISTED = "bind_to_existed_index";
    public static final String SCODE_INDEX_BINDING_SUCCEED_AS_NEW = "as_new_index";
    public static final String SCODE_ALL_SCORE_LOWER_THAN_THRESHOLD = "max_score_lower_than_threshold";
    public static final String SCODE_SIMILIARTY_EMPTY = "similarity_empty_after_filter";
    public static final String SCODE_SEND_RESULT_TO_HIGH = "send_result_to_high_topic";
    public static final String SCODE_SEND_RESULT_TO_MID = "send_result_to_mid_topic";
    public static final String SCODE_SEND_RESULT_TO_LOW = "send_result_to_low_topic";
}
