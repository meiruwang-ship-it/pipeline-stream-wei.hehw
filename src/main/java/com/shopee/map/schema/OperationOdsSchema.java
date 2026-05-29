package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;

import java.util.ArrayList;

@Data
@AllArgsConstructor
@NoArgsConstructor
@ToString(callSuper = true)
public class OperationOdsSchema {
    String index_id;
    int fix_type;
    MultiMergeInfo multi_merge_info;
    MergeInfo merge_info;
    SplitInfo split_info;
    SplitSpecifiedClusterInfo split_specified_cluster_info;
    SplitIndependentClusterInfo split_independent_cluster_info;
    SplitNoReverseInfo split_no_reverse_info;
    long timestamp;

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class MultiMergeInfo{
        String main_index;
        ArrayList<String> other_indexs;
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class MergeInfo {
        String main_index;
        String other_index;
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class SplitInfo {
        String index;
        String ppid;
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class SplitSpecifiedClusterInfo {
        String index;
        String ppid;
        String other_index;
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class SplitIndependentClusterInfo {
        String index;
        String ppid;
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class SplitNoReverseInfo {
        String index;
        String ppid;
    }
}
