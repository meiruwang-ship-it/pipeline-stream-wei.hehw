package com.shopee.map.filter;

import com.google.gson.Gson;
import com.google.gson.reflect.TypeToken;
import com.shopee.map.utils.AccessUtil;
import org.apache.commons.lang3.StringUtils;
import org.junit.Test;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.shopee.map.utils.AccessUtil.*;

public class filterUtils {
    private static final Pattern specialCharPattern = Pattern.compile("[%^?*\\\\[\\\\]]");

    public static final Set<String> th_official_ad1 = new HashSet<>();
    public static final Set<String> th_official_ad2 = new HashSet<>();
    public static final Set<String> th_official_ad3 = new HashSet<>();



    public static Map<String,Map<String,Set<String>>> id_admin_hierarchy = new HashMap<>();

    public static final Set<String> id_official_ad1 = new HashSet<>();
    public static final Set<String> id_official_ad2 = new HashSet<>();
    public static final Set<String> id_official_ad3 = new HashSet<>();


    public static Map<String, Set<String>> th_admin_hierarchy;
    /** TH 官方 ad1 -> (ad2 -> ad3 列表)，用于 ad3 是否标准的判断 */
    public static Map<String, Map<String, List<String>>> th_admin_hierarchy_ad123;

    public static final Set<String> vn_official_ad1 = new HashSet<>();
    public static final Set<String> vn_official_ad2 = new HashSet<>();
    public static final Set<String> vn_official_ad3 = new HashSet<>();

    // 新的越南官方行政区划数据（2级结构）
    public static final Set<String> vn_official_ad1_new = new HashSet<>();
    public static final Set<String> vn_official_ad2_new = new HashSet<>();

    public static final Map<String,String> my_official_ad1 = new HashMap<>();
    public static final Map<String,String> my_official_ad2 = new HashMap<>();
    public static final Map<String,String> my_official_ad3 = new HashMap<>();

    public static final Map<String,String> my_official_ad4 = new HashMap<>();

    public static final Map<String, String> my_lower_2_normal_mapping = new HashMap<>();


    public static Map<String, Map<String, List<String>>> my_admin2_mapping;
    public static final Map<String, String> vn_lower_2_normal_mapping = new HashMap<>();
    public static Map<String, String> vn_ad2_mapping;
    public static Map<String, String> vn_ad3_mapping;

    public static Map<String, Map<String, Set<String>>> vn_admin_hierarchy;

    // 新的越南行政区划层级关系（2级结构）
    public static Map<String, List<String>> vn_admin_hierarchy_new;
    public static Map<String, Map<String, String>> vn_admin_old_admin_to_new_admin_mapping;

    public static Map<String, Map<String, Map<String,Set<String>>>> ph_admin_hierarchy;
    public static Map<String, String> ph_admin_zipcode_mapping;
    public static Map<String, String> ph_std_ad1;
    public static Map<String, String> ph_std_ad2;
    public static Map<String, String> ph_std_ad3;
    public static Map<String, String> ph_std_ad4;


    public static Map<String, Map<String, Set<String>>> my_admin_hierarchy;
    public static Map<String, String> my_admin4_mapping;


    public static Map<String, Set<String>> br_admin_hierarchy;
    public static Map<String, Set<String>> tw_admin_hierarchy;
    public static Map<String, Set<String>> sg_admin_hierarchy;
    private static final Set<String> nullStrs = new HashSet<>();
    public static final Set<String> sources = new HashSet<>();


    static {
        InputStream inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("vn_official_ad1.txt");
        Scanner scanner = new Scanner(inputStream,"UTF-8");
        while (scanner.hasNextLine()) {
            String s = scanner.nextLine();
            vn_official_ad1.add(s);
            vn_lower_2_normal_mapping.put(s.toLowerCase(), s);
        }
        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("vn_official_ad2.txt");
        scanner = new Scanner(inputStream,"UTF-8");
        while (scanner.hasNextLine()) {
            String s = scanner.nextLine();
            vn_official_ad2.add(s);
            vn_lower_2_normal_mapping.put(s.toLowerCase(), s);
        }
        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("vn_official_ad3.txt");
        scanner = new Scanner(inputStream,"UTF-8");
        while (scanner.hasNextLine()) {
            String s = scanner.nextLine();
            vn_official_ad3.add(s);
            vn_lower_2_normal_mapping.put(s.toLowerCase(), s);
        }
        
        // 加载新的越南官方行政区划数据（2级结构）
        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("vn_official_ad1_new.txt");
        if (inputStream != null) {
            try (Scanner scannerNew1 = new Scanner(inputStream,"UTF-8")) {
                while (scannerNew1.hasNextLine()) {
                    String s = scannerNew1.nextLine();
                    vn_official_ad1_new.add(s);
                    vn_lower_2_normal_mapping.put(s.toLowerCase(), s);
                }
            }
        }
        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("vn_official_ad2_new.txt");
        if (inputStream != null) {
            try (Scanner scannerNew2 = new Scanner(inputStream,"UTF-8")) {
                while (scannerNew2.hasNextLine()) {
                    String s = scannerNew2.nextLine();
                    vn_official_ad2_new.add(s);
                    vn_lower_2_normal_mapping.put(s.toLowerCase(), s);
                }
            }
        }
        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("th_official_ad1.txt");
        scanner = new Scanner(inputStream,"UTF-8");
        while (scanner.hasNextLine()) {
            String s = scanner.nextLine();
            th_official_ad1.add(s);
        }

        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("th_official_ad2.txt");
        scanner = new Scanner(inputStream,"UTF-8");
        while (scanner.hasNextLine()) {
            String s = scanner.nextLine();
            th_official_ad2.add(s);
        }
        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("th_official_ad3.txt");
        if (inputStream != null) {
            scanner = new Scanner(inputStream,"UTF-8");
            while (scanner.hasNextLine()) {
                String s = scanner.nextLine();
                th_official_ad3.add(s);
            }
        }
        Gson gson = new Gson();
        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("vn_ad2_mapping.json");
        vn_ad2_mapping = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, String>>() {
        }.getType());

        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("vn_ad3_mapping.json");
        vn_ad3_mapping = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, String>>() {
        }.getType());

        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("vn_admin_hierarchy.json");
        vn_admin_hierarchy = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, Map<String, Set<String>>>>() {
        }.getType());

        // 加载新的越南行政区划层级关系（2级结构）
        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("vn_admin_hierarchy_new.json");
        vn_admin_hierarchy_new = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, List<String>>>() {
        }.getType());


        // 加载越南行政区新旧映射
        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("vn_admin_hierarchy_mapping.json");
        vn_admin_old_admin_to_new_admin_mapping = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, Map<String, String>>>() {
        }.getType());

        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("th_admin_hierarchy.json");
        th_admin_hierarchy = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String,Set<String>>>() {}.getType());

        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("th_admin_hierarchy_ad123.json");
        th_admin_hierarchy_ad123 = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, Map<String, List<String>>>>() {}.getType());

        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("ph_admin_hierarchy.json");
        ph_admin_hierarchy = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, Map<String, Map<String,Set<String>>>>>() {
        }.getType());

        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("ph_admin_zipcode_mapping.json");
        ph_admin_zipcode_mapping = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, String>>() {
        }.getType());

        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("ph_std_admin1.json");
        ph_std_ad1 = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, String>>() {
        }.getType());
        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("ph_std_admin2.json");
        ph_std_ad2 = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, String>>() {
        }.getType());
        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("ph_std_admin3.json");
        ph_std_ad3 = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, String>>() {
        }.getType());
        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("ph_std_admin4.json");
        ph_std_ad4 = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, String>>() {
        }.getType());


        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("my_admin_hierarchy.json");
        my_admin_hierarchy = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, Map<String, Set<String>>>>() {
        }.getType());

        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("my_ad2_mapping.json");

        my_admin2_mapping =  gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, Map<String, List<String>>>>() {
        }.getType());

        for (String ad1 : my_admin_hierarchy.keySet()) {
            my_official_ad1.put(ad1.toLowerCase(),ad1);
            for (String ad2 : my_admin_hierarchy.get(ad1).keySet()) {
                my_official_ad2.put(ad2.toLowerCase(),ad2);
                for (String ad3 : my_admin_hierarchy.get(ad1).get(ad2)) {
                    my_official_ad3.put(ad3.toLowerCase(),ad3);
                }
            }
        }

        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("my_ad4_mapping.json");
        my_admin4_mapping = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, String>>() {
        }.getType());


        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("id_admin_hierarchy.json");
        id_admin_hierarchy = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, Map<String, Set<String>>>>() {
        }.getType());


        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("br_ad1_ad2_mapping.json");
        br_admin_hierarchy = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, Set<String>>>() {
        }.getType());

        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("tw_ad1_ad2.json");
        tw_admin_hierarchy = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, Set<String>>>() {
        }.getType());

        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("sg_ad1_ad2.json");
        sg_admin_hierarchy = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, Set<String>>>() {
        }.getType());

        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("ph_admin_zipcode_mapping.json");
        ph_admin_zipcode_mapping = gson.fromJson(new InputStreamReader(inputStream, StandardCharsets.UTF_8), new TypeToken<Map<String, String>>() {
        }.getType());


        for (String ad1 : id_admin_hierarchy.keySet()) {
            id_official_ad1.add(ad1);
            for (String ad2 : id_admin_hierarchy.get(ad1).keySet()) {
                id_official_ad2.add(ad2);
                id_official_ad3.addAll(id_admin_hierarchy.get(ad1).get(ad2));
            }
        }



        inputStream = Thread.currentThread().getContextClassLoader().getResourceAsStream("my_official_ad4.txt");
        scanner = new Scanner(inputStream,"UTF-8");
        while (scanner.hasNextLine()) {
            String s = scanner.nextLine();
            my_official_ad4.put(s.toLowerCase(),s);
        }


        nullStrs.add("None");
        nullStrs.add("null");
        nullStrs.add("NULL");
        nullStrs.add("NaN");
        nullStrs.add("nan");
        nullStrs.add("");

        sources.add(Google);
        sources.add(TomTom);
        sources.add(Here);
        sources.add(DataMining);
        sources.add(User);
        sources.add(HotFix);
        sources.add(OldMaterDB);
        sources.add(SpxDriver);
        sources.add(Foody);
        sources.add(AddressStd);
        sources.add(Interpolation);
        sources.add(FoodyAggregate);
        sources.add(FoodyNoAggregate);
        sources.add(ULFillCoordinates);
        sources.add(NoPointInterpolation);
        sources.add(PointInterpolation);
        sources.add(UserUnsaved);
        sources.add(AdminFilled);
        sources.add(ParentPOI);
        sources.add(Generate);
        sources.add(GoogleCrawler);
        sources.add(ZipcodeStd);
        sources.add(GrabCrawler);
        sources.add(ParentChild);
        sources.add(VipMining);
        sources.add(PoiPlatform);
        sources.add(Stat);
        sources.add(Waze);
        sources.add(PolygonFill);
        sources.add(FoodNow);
        sources.add(SGOfficialZipcode);
        sources.add(PolygonData);
        sources.add(Stvw);
    }

    public static boolean hasNoSpecialChar(String s) {
        // return false;
        return !specialCharPattern.matcher(s).find();
    }

    public static boolean isNull(String s) {
        return StringUtils.isBlank(s) || nullStrs.contains(s);
    }

    public static boolean isNotNull(String s) {
        return !isNull(s);
    }

    /**
     * 检查 TH 的 (ad1, ad2, ad3) 是否在官方层级 th_admin_hierarchy_ad123 中。
     * @return true 当且仅当 ad3 非空且存在于 ad1->ad2 下的 ad3 列表中
     */
    public static boolean isThAdmin3Standard(String ad1, String ad2, String ad3) {
        if (StringUtils.isBlank(ad3)) {
            return false;
        }
        if (th_admin_hierarchy_ad123 == null) {
            return false;
        }
        Map<String, List<String>> ad2ToAd3 = th_admin_hierarchy_ad123.get(ad1);
        if (ad2ToAd3 == null) {
            return false;
        }
        List<String> ad3List = ad2ToAd3.get(ad2);
        return ad3List != null && ad3List.contains(ad3);
    }

    public static boolean isVNNewAd1AndAd2(String ad1, String ad2) {
        ad1 = ad1.toLowerCase();
        ad2 = ad2.toLowerCase();
        return vn_admin_hierarchy_new.containsKey(ad1) && vn_admin_hierarchy_new.get(ad1).contains(ad2);
    }

    /**
     * 检测字符串是否包含中文字符
     * @param str 待检测的字符串
     * @return 如果包含中文字符返回true，否则返回false
     */
    public static boolean containsChinese(String str) {
        if (isNull(str)) {
            return false;
        }
        // 中文字符的Unicode范围：\u4e00-\u9fff
        return str.matches(".*[\\u4e00-\\u9fff].*");
    }

    public static void main(String[] args) {
//        System.out.println(vn_official_ad1);
//        System.out.println(br_admin_hierarchy.get("São Paulo").contains("Ribeirão Preto"));
//        System.out.println(vn_admin_old_admin_to_new_admin_mapping);
        System.out.println(vn_admin_hierarchy_new);
    }

}

