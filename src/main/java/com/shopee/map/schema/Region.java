package com.shopee.map.schema;

import java.util.HashMap;
import java.util.Locale;
import java.util.Map;

public class Region {
    public static final String ID = "ID";
    public static final String TH = "TH";
    public static final String PH = "PH";
    public static final String VN = "VN";
    public static final String MY = "MY";
    public static final String PH_RISK = "PH_Risk";
    public static final String BR = "BR";
    public static final String TW = "TW";
    public static final String SG = "SG";
    public static final String TH_RISK = "TH_Risk";
    public static final String ID_RISK = "ID_Risk";
    public static final String VN_RISK = "VN_Risk";
    public static final String ID_RISK_SELLER = "ID_Risk_Seller";


    public static final Map<String, String> region_lang_code_mapping = new HashMap<>();

    static {
        region_lang_code_mapping.put(Region.TH, "th");
        region_lang_code_mapping.put(Region.VN, "vi");
        region_lang_code_mapping.put(Region.ID, "id");
        region_lang_code_mapping.put(Region.PH, "ph");
        region_lang_code_mapping.put(Region.MY, "ms");
        region_lang_code_mapping.put(Region.PH_RISK, "ph");
        region_lang_code_mapping.put(Region.BR, "pt");
        region_lang_code_mapping.put(Region.TH_RISK,"th");
        region_lang_code_mapping.put(Region.TW,"tw");
        region_lang_code_mapping.put(Region.SG, "en");
        region_lang_code_mapping.put(Region.ID_RISK,"id");
        region_lang_code_mapping.put(Region.VN_RISK,"vi");
    }

    public static String getLangCode(String region) {
        return region_lang_code_mapping.get(region);
    }
}