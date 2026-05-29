package com.shopee.map.utils;

import com.shopee.map.schema.TraceMsg;

public class AccessUtil {
    // ph枚举值：User、Here、Google
    // 优先级
    public static final String highLabel = "high";
    public static final String midLabel = "mid";
    public static final String lowLable = "low";
    public static final String statLable = "stat";  // 扩展std的能力，目前主要用于计算sdt address， 服务于统计覆盖率
    public static final String riskLabel = "risk";  // risk使用

    // 数据源
    public static final String User = "user";
    public static final String TomTom = "tomtom";
    public static final String Here = "here";
    public static final String Google = "google";
    public static final String DataMining = "data_mining";
    public static final String AddressStd = "address_std";
    public static final String VipMining = "vip_mining";
    public static final String ZipcodeStd = "zipcode_std";
    public static final String GrabCrawler = "grab_crawler";
    public static final String PoiPlatform = "poi_platform";
    public static final String Stvw = "stvw";
    public static final String Waze = "waze";
    public static final String PolygonFill = "polygon_fill";
    public static final String PolygonData = "polygon_data"; // 用来入库GrabCrawler的polygon数据
    public static final String SGOfficialZipcode = "sg_official_zipcode";
    
    public static final String SpxDriver = "spx_driver";
    public static final String HotFix = "hot_fix";
    public static final String Operation = "operation";
    public static final String OldMaterDB = "old_master_db";
    public static final String Foody = "foody";
    public static final String FoodyAggregate = "foody_aggregate";
    public static final String FoodyNoAggregate = "foody_no_aggregate";
    public static final String FoodNow = "food_now";
    // 弘毅挖的数据，结构与pp一致
    public static final String Interpolation = "interpolation";

    public static final String GoogleCrawler = "google_crawler";

    public static final String ULFillCoordinates = "ul_fill_coordinates"; //hengmiao提供
    public static final String NoPointInterpolation = "nonpoint_interpolation"; // hongyi提供父poi，以建鹏的为准
    public static final String PointInterpolation = "point_interpolation"; // hongyi提供插值
    public static final String UserUnsaved = "user_unsaved";//hongyi提供user未保存地址
    public static final String BrZipcodeMappingLatLng = "br_zipcode_to_latlng";//fengyuan 提供br挖掘的zipcode坐标
    // ods msg type
    public static final String NewPOI = "new_poi";
    public static final String ParentPOI = "parent_poi";

    public static final String ParentChild = "parentwithchild";
    public static final String UpdateAggregate = "update_aggregate";
    public static final String Update = "update";
    public static final String UpdateNoAggregate = "update_no_aggregate";

    public static final String HotFixNew = "hot_fix_new";        //0, 同 new_poi
    public static final String HotFixUpdate = "hot_fix_update";  // 1
    public static final String HotFixDelete = "hot_fix_delete";  // 2


    public static final String OperationMerge = "merge";  // 0
    public static final String AccessOperationMergeErr = "operation_merge_msg_format_error";

    public static final String OperationSplit = "split";  // 1
    public static final String AccessOperationSplitErr = "operation_split_msg_format_error";

    public static final String OperationSplitSpecifiedCluster = "split_specified_cluster"; //2
    public static final String AccessOperationSplitSpecifiedClusterErr = "operation_split_specified_cluster_msg_format_error";

    public static final String OperationSplitIndependentCluster = "split_independent_cluster"; //3
    public static final String AccessOperationSplitIndependentClusterErr = "operation_split_independent_cluster_msg_format_error";

    public static final String OperationSplitNoReverse = "split_no_reverse";//4
    public static final String AccessOperationSplitNoReverseErr = "operation_split_no_reverse_msg_format_error";

    public static final String OperartionMultiMerge = "multi_merge"; //5
    public static final String AccessOperartionMultiMergeErr = "operation_multi_merge_msg_format_error";

    public static final String Risk = "risk";//4
    public static final String Risk_Seller = "risk_seller";// 卖家风控数据，没有ad只有address
    public static final String AdminFilled = "admin_filled";//4
    public static final String Refresh = "refresh";  // 1

    public static final String Generate = "generate";

    public static final String TestAGGModule = "only_to_test_aggregate_module";

//     覆盖率
    public static final String Stat = "statistics";

    public static final String PoiPlatformNewPoi = "poi_platform_new_poi"; // new poi for poi platform
    public static final String PoiPlatformUpdatePoi = "poi_platform_update_poi"; // new poi for poi platform
    public static final String PoiPlatformDeletePoi = "poi_platform_delete_poi"; // new poi for poi platform
    public static final String PoiPlatformUndeletePoi = "poi_platform_undelete_poi"; // new poi for poi platform

    // poi platform operation, 这些值由poi platfrom定义
    public static final String PoiPlatformOperationAdd = "add";
    public static final String PoiPlatformOperationUpdate = "update";
    public static final String PoiPlatformOperationDelete = "delete";
    public static final String PoiPlatformOperationUndelete = "undelete";
    // poi platform operation, done

    // category
    public static final String CategoryOfficialZipcode = "official_zipcode";


    // Hbase
    public static final String ODSTable = "TEST:map_poi__ods";

    public static final String AccessSuccessCode = "ACCESS_PROCRSS_SUCCESS";


    public static String hotFixType(int t) {
        if (t == 0) {
            return AccessUtil.HotFixNew;
        } else if (t == 1) {
            return AccessUtil.HotFixUpdate;
        } else if (t == 2) {
            return AccessUtil.HotFixDelete;
        }
        return "";
    }

    public static String OperationType(int t) {
        if (t == 0) {
            return AccessUtil.OperationMerge;
        } else if (t == 1) {
            return AccessUtil.OperationSplit;
        } else if (t == 2) {
            return AccessUtil.OperationSplitSpecifiedCluster;
        } else if (t == 3) {
            return AccessUtil.OperationSplitIndependentCluster;
        } else if (t == 4) {
            return AccessUtil.OperationSplitNoReverse;
        } else if (t == 5) {
            return AccessUtil.OperartionMultiMerge;

        }
        return "";
    }

    public static void addErrcode(TraceMsg traceMsg){
        if (traceMsg.getError_code_set().size() == 0){
            traceMsg.error_code_set.add(AccessSuccessCode);
        }
    }
}
