package com.shopee.map.dashboard;

import com.shopee.map.filter.filterUtils;

import java.util.Collection;
import java.util.Map;


/**
 * @Description
 * @Author wei.hehw
 * @Date 2022/12/28 20:26
 */
public final class EmptyUtils {

    public static boolean isNull(String s) {
        return filterUtils.isNull(s);
    }

    public static boolean isNull(Map map) {
        return null == map || map.isEmpty();
    }

    public static boolean isNull(Collection collection) {
        return null == collection || collection.isEmpty();
    }

    public static boolean isNotNull(String s) {
        return !isNull(s);
    }

    public static boolean isNotNull(Map map) {
        return !isNull(map);
    }

    public static boolean isNotNull(Collection collection) {
        return !isNull(collection);
    }
}
