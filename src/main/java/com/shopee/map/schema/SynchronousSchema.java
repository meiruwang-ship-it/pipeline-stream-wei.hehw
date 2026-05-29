package com.shopee.map.schema;

public interface SynchronousSchema<T> {
    /** 获取文档唯一ID（Index=poiId，Pp=ppId） */
    String getUniqueId();

    /** 获取ES索引名 */
    String getIndexName();

    /** 获取分发状态（DELETE=删除，UPDATE=写入/更新） */
    DistributionSchema.DistributionState getDistributionState();
}
