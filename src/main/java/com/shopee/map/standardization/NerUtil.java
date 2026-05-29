package com.shopee.map.standardization;

import com.google.gson.Gson;
import com.shopee.map.schema.Region;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.GsonUtil;
import okhttp3.*;
import org.jetbrains.annotations.NotNull;
import org.junit.Test;

import java.io.IOException;
import java.util.*;

import java.io.StringReader;
import java.util.Properties;

public class NerUtil {
//    public static String nerUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/address-ner/api/process";

    private static final OkHttpClient client = new OkHttpClient().newBuilder().build();
    private static final String idNerUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/address-ner-un/api/process";
    private static final String thNerUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/address-ner-un/api/process";
    private static final String vnNerUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/address-ner-un/api/process";
    private static final String phNerUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/address-ner-un/api/process";
    private static final String myNerUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/address-ner-un/api/process";
    private static final String brNerUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/address-ner-un/api/process";
    private static final String twNerUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/address-ner-un/api/process";
    private static final String sgNerUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/address-ner-un/api/process";

    private static final String thRiskNerUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/address-ner-risk-un/api/process";
    private static final String idRiskNerUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/address-ner-risk-un/api/process";
    private static final String vnRiskNerUrl = "http://sg10.aip.mlp.shopee.io/aip-svc-60/address-ner-risk-un/api/process";
    private static final int MaxRetryTimes = 3;



    private static final Map<String,String> nerUrlMap = new HashMap<>();
    static {
        nerUrlMap.put(Region.TH,thNerUrl);
        nerUrlMap.put(Region.VN,vnNerUrl);
        nerUrlMap.put(Region.PH,phNerUrl);
        nerUrlMap.put(Region.MY,myNerUrl);
        nerUrlMap.put(Region.ID,idNerUrl);
        nerUrlMap.put(Region.BR,brNerUrl);
        nerUrlMap.put(Region.TW,twNerUrl);
        nerUrlMap.put(Region.TH_RISK,thRiskNerUrl);
        nerUrlMap.put(Region.ID_RISK,idRiskNerUrl);
        nerUrlMap.put(Region.ID_RISK_SELLER,idRiskNerUrl);
        nerUrlMap.put(Region.VN_RISK,vnRiskNerUrl);
        nerUrlMap.put(Region.SG,sgNerUrl);
    }
    private static final MediaType mediaType = MediaType.parse("application/json");

    public static NerSchema.NerOutput idNer(NerSchema.NerInput nerInput) throws IOException {
        String inputStr = GsonUtil.BeanToJson(nerInput);
        RequestBody body = RequestBody.create(mediaType, inputStr);
        Request request = new Request.Builder()
                .url(idNerUrl)
                .method("POST", body)
                .addHeader("Content-Type", "application/json")
                .build();
        Response response = client.newCall(request).execute();
        return GsonUtil.GsonToBean(response.body().string(), NerSchema.NerOutput.class);
    }

    public static NerSchema.NewNerOutput Ner(NerSchema.NerInput nerInput,String region) throws Exception {
        String inputStr = GsonUtil.BeanToJson(nerInput);
        RequestBody body = RequestBody.create(mediaType, inputStr);
        Request request = new Request.Builder()
                .url(nerUrlMap.get(region))
                .method("POST", body)
                .addHeader("Content-Type", "application/json")
                .build();
        Response response = null;
        int requestTimes = 0;
        while(true){
            if (requestTimes > 0)
                Thread.sleep(1000);
            try {
                response = client.newCall(request).execute();
                break;
            }catch (Exception e){
                requestTimes++;
                if (requestTimes == MaxRetryTimes)
                    throw e;
            }
        }
        NerSchema.NewNerOutput nerOutput = GsonUtil.GsonToBean(response.body().string(), NerSchema.NewNerOutput.class);
        if (!nerOutput.err_msg.equals("OK")){
            throw  new Exception("result null");
        }
        return nerOutput;
    }

    public static NerSchema.NewNerOutput Ner(NerSchema.NerInput nerInput, String region, TraceMsg traceMsg) throws Exception {
        String inputStr = GsonUtil.BeanToJson(nerInput);
        RequestBody body = RequestBody.create(mediaType, inputStr);
        traceMsg.addEvent("ner_raw_input", inputStr);
        Request request = new Request.Builder()
                .url(nerUrlMap.get(region))
                .method("POST", body)
                .addHeader("Content-Type", "application/json")
                .build();
        Response response = null;
        int requestTimes = 0;
        while(true){
            if (requestTimes > 0)
                Thread.sleep(1000);
            try {
                response = client.newCall(request).execute();
                break;
            }catch (Exception e){
                requestTimes++;
                if (requestTimes == MaxRetryTimes)
                    throw e;
            }
        }
        String respBody = response.body().string();
        NerSchema.NewNerOutput nerOutput = GsonUtil.GsonToBean(respBody, NerSchema.NewNerOutput.class);
        if (!nerOutput.err_msg.equals("OK")){
            traceMsg.addEvent("ner_output_body", respBody);
            throw  new Exception("result null");
        }

        Properties properties = new Properties();
        properties.load(new StringReader("key=" + respBody));
        String s = properties.getProperty("key");
        traceMsg.addEvent("ner_raw_output", s);

        return nerOutput;
    }

}


