package com.shopee.map.utils;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.stream.JsonReader;

import java.io.Reader;

public class GsonUtil {
    private static final Gson gson = new Gson();
    /** 仅用于需保留原字符的场景（如 stvw 写 pp 库时 stvw_info 的 URL 不转义 &=）。 */
    private static final Gson gsonNoHtmlEscape = new GsonBuilder().disableHtmlEscaping().create();

    public static String BeanToJson(Object object) {
        // 传入任意类型的 Java 对象。方法返回一个 String 类型的值，即转换后的 JSON 字符串
        String gsonString = null;
        gsonString = gson.toJson(object);
        return gsonString;
    }

    /** 序列化时不进行 HTML 转义（&= 等保持原样），用于与上游发送内容一致的存储。 */
    public static String BeanToJsonNoHtmlEscape(Object object) {
        return object == null ? null : gsonNoHtmlEscape.toJson(object);
    }


    public static <T> T GsonToBean(String gsonString, Class<T> cls) {
        // JSON字符串转换为JavaBean对象
        T t = null;
        t = gson.fromJson(gsonString, cls);
        return t;
    }

    public static <T> T StreamGsonToBean(JsonReader jsonReader, Class<T> cls){
        // 流式对象转换为JavaBean对象
        T t = null;
        if (jsonReader != null){
            t = gson.fromJson(jsonReader,cls);
        }
        return t;
    }


}
