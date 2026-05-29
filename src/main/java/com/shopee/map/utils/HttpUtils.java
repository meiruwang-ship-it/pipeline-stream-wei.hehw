package com.shopee.map.utils;


import org.apache.commons.io.IOUtils;
import org.apache.http.client.methods.CloseableHttpResponse;
import org.apache.http.client.methods.HttpPost;
import org.apache.http.entity.StringEntity;
import org.apache.http.impl.client.CloseableHttpClient;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.impl.conn.PoolingHttpClientConnectionManager;

import java.io.*;
import java.net.HttpURLConnection;
import java.net.URL;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.util.Iterator;
import java.util.Map;
import java.util.Map.Entry;


/**
 * @Description Http 请求utils
 * @Author wei.hehw
 * @Date 2022/11/6 16:15
 */
public class HttpUtils {
    private static final CloseableHttpClient httpClientPool;

    protected HttpUtils() {
        throw new UnsupportedOperationException();
    }

    private static final int MAX_TOTAL = 10;
    private static final int DEFAULT_MAX_PER_ROUTE = 5;

    static {
        PoolingHttpClientConnectionManager cm = new PoolingHttpClientConnectionManager();
        cm.setMaxTotal(MAX_TOTAL);
        cm.setDefaultMaxPerRoute(DEFAULT_MAX_PER_ROUTE);
        httpClientPool = HttpClients.custom().setConnectionManager(cm).build();
    }

    /**
     * @param url        请求地址
     * @param jsonString 参数
     * @return 返回
     */
    public static String post(String url, String jsonString) {
        String result = "";
        HttpPost httpPost = new HttpPost(url);
        httpPost.addHeader("Content-type", "application/json; charset=utf-8");
        httpPost.setHeader("Accept", "application/json");
        httpPost.setEntity(new StringEntity(jsonString, StandardCharsets.UTF_8));
        try (CloseableHttpClient httpClient = HttpClients.createDefault();
             CloseableHttpResponse response = httpClient.execute(httpPost);
             BufferedReader in = new BufferedReader(new InputStreamReader(response.getEntity().getContent(),
                     StandardCharsets.UTF_8))
        ) {

            StringBuffer sb = new StringBuffer();
            String line;
            String nl = System.getProperty("line.separator");
            while ((line = in.readLine()) != null) {
                sb.append(line).append(nl);
            }
            result = sb.toString();
        } catch (IOException e) {
            System.out.println("Post请求异常" + e.getMessage());
            e.printStackTrace();
        }
        return result;
    }


    /**
     * Get请求.
     */
    public static String get(String httpUrl) throws Exception {
        String responseContent = null;
        try {
            URL url = new URL(httpUrl);
            HttpURLConnection conn = (HttpURLConnection) url.openConnection();
            conn.setRequestMethod("GET");
            conn.setDoOutput(true);
            conn.connect();
            StringWriter writer = new StringWriter();
            IOUtils.copy(conn.getInputStream(), writer, StandardCharsets.UTF_8.name());
            responseContent = writer.toString();
            conn.getInputStream();
            conn.disconnect();
        } catch (Exception e) {
            e.printStackTrace();
        }
        return responseContent;
    }

    /**
     * Get请求.
     */
    public static String get(String httpUrl, Map<String, Object> params) {
        if (null != params && params.size() > 0) {
            StringBuffer url = new StringBuffer("?");
            Iterator conn = params.entrySet().iterator();

            while (conn.hasNext()) {
                Entry responseContent = (Entry) conn.next();
                url.append((String) responseContent.getKey()).append("=").append(responseContent.getValue())
                        .append("&");
            }
            httpUrl = httpUrl + url.substring(0, url.length() - 1);
        }

        try {
            URL url1 = new URL(httpUrl);
            HttpURLConnection conn1 = (HttpURLConnection) url1.openConnection();
            conn1.setDoOutput(true);
            conn1.connect();
            StringWriter writer = new StringWriter();
            IOUtils.copy(conn1.getInputStream(), writer, StandardCharsets.UTF_8.name());
            String responseContent1 = writer.toString();
            conn1.disconnect();
            return responseContent1;
        } catch (Exception ex) {
            System.out.println("GET 请求失败 : " + httpUrl);
            ex.printStackTrace();
        }
        throw new RuntimeException("URL 请求失败");
    }

    /**
     * url encode
     *
     * @param input 输入
     * @return
     */
    public static String encode(String input) {

        try {
            return URLEncoder.encode(input, "UTF-8");
        } catch (UnsupportedEncodingException e) {
            return "Issue while encoding" + e.getMessage();
        }
    }

}
