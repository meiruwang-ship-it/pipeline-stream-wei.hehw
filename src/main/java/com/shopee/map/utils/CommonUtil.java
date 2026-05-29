package com.shopee.map.utils;

import com.shopee.map.aggregate.UDFResult;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.TraceMsg;
import org.apache.beam.runners.fnexecution.provisioning.StaticGrpcProvisionService;
import org.apache.commons.lang3.StringUtils;

import java.io.*;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.text.Normalizer;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;

import java.util.Comparator;



public class CommonUtil {

    public CommonUtil() throws NoSuchAlgorithmException {
    }
    private static final double EARTH_RADIUS = 6371.0;

    private static double toRadians(double degrees) {
        return Math.toRadians(degrees);
    }

    public static double calculateDistance4PP(PPSchema pp1,PPSchema pp2){
        double lat1 = pp1.getLocation_info().getCenter().getLat();
        double lon1 = pp1.getLocation_info().getCenter().getLon();
        double lat2 = pp2.getLocation_info().getCenter().getLat();
        double lon2 = pp2.getLocation_info().getCenter().getLon();
        return calculateDistance(lat1,lon1,lat2,lon2);
    }
    public static double calculateDistance(double lat1, double lon1, double lat2, double lon2) {
        lat1 = toRadians(lat1);
        lon1 = toRadians(lon1);
        lat2 = toRadians(lat2);
        lon2 = toRadians(lon2);

        double dlat = lat2 - lat1;
        double dlon = lon2 - lon1;

        double a = Math.pow(Math.sin(dlat / 2.0), 2) + Math.cos(lat1) * Math.cos(lat2) * Math.pow(Math.sin(dlon / 2.0), 2);
        double c = 2.0 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a));

        return EARTH_RADIUS * c * 1000;
    }
    public static boolean containsIgnoreCaseAndWhitespace(String str1, String str2) {
        // 去掉空格并转为小写
        String formattedStr1 = str1.replaceAll("\\s", "").toLowerCase();
        String formattedStr2 = str2.replaceAll("\\s", "").toLowerCase();

        // 检查是否包含
        return formattedStr1.contains(formattedStr2);
    }
    public static boolean containsIgnoreCaseAndWhitespaceAndDiacritics(String str1,String str2){
        // 去掉空格并转为小写
        String formattedStr1 = removeVietnameseDiacritics(
                str1.replaceAll("\\s", "")
                        .replace("P.","Phố")
                .replace("Đ.","Đường")
                .replace("Ng.","Ngõ").toLowerCase());
        String formattedStr2 = removeVietnameseDiacritics(
                str2.replaceAll("\\s", "")
                .replace("P.","Phố")
                .replace("Đ.","Đường")
                .replace("Ng.","Ngõ").toLowerCase());        // 检查是否包含
        return StringUtils.isNotBlank(formattedStr2) && formattedStr1.contains(formattedStr2);
    }
    public static boolean containsIgnoreCaseAndWhitespaceAnd(String str1, String str2) {
        // 去掉空格并转为小写
        String formattedStr1 = str1.replaceAll("\\s", "").toLowerCase();
        String formattedStr2 = str2.replaceAll("\\s", "").toLowerCase();

        // 检查是否包含
        return formattedStr1.contains(formattedStr2);
    }
    public static boolean isPunctuationOnly(String str) {
        // 空字符串或 null 返回 false
        if (str == null || str.isEmpty()) {
            return false;
        }

        // 遍历字符串中的每个字符
        for (char c : str.toCharArray()) {
            if (!isPunctuation(c)) {
                return false;
            }
        }

        return true;
    }
    public static String removeVietnameseDiacritics(String input) {
        String normalized = Normalizer.normalize(input, Normalizer.Form.NFD);

        // 使用正则表达式去除越南文变音符号
        Pattern pattern = Pattern.compile("\\p{Mn}");
        String result = pattern.matcher(normalized).replaceAll("");
        return result;
    }

    // 检查字符是否为标点符号
    public static boolean isPunctuation(char c) {
        // 不是字母、数字、空白，并且属于标点符号的 Unicode 范围
        return !Character.isLetterOrDigit(c) && !Character.isWhitespace(c) && !Character.isISOControl(c);
    }

    //    public static ArrayList<Map.Entry<String, Float>> sortByValue(Map<String, Float> m) {
//        ArrayList<Map.Entry<String, Float>> entries = new ArrayList<Map.Entry<String, Float>>(m.entrySet());
//        Collections.sort(entries, (o1, o2) -> o1.getValue() < o2.getValue()? 1:-1);
//        return entries;
//    }
    public static ArrayList<Map.Entry<String, UDFResult>> sortByValue(Map<String, UDFResult> m) {

        class UDFResultComparator implements Comparator<Map.Entry<String, UDFResult>> {
            @Override
            public int compare(Map.Entry<String, UDFResult> d1, Map.Entry<String, UDFResult> d2) {
                return Double.compare(d2.getValue().score, d1.getValue().score);
            }
        }

        ArrayList<Map.Entry<String, UDFResult>> entries = new ArrayList<Map.Entry<String, UDFResult>>(m.entrySet());
//        Collections.sort(entries, (o1, o2) -> o1.getValue().score < o2.getValue().score? 1:-1);
        Collections.sort(entries, new UDFResultComparator());
        return entries;
    }

    public static String intToRoman(String str) {
        if(str == null || "".equals(str))
            return "";
        if (!StringUtils.isNumeric(str)){
            return str;
        }
        int num = Integer.parseInt(str);
        int[] values = {1000,900,500,400,100,90,50,40,10,9,5,4,1};
        String[] symbols = {"M","CM","D","CD","C","XC","L","XL","X","IX","V","IV","I"};

        StringBuilder roman=new StringBuilder();
        for(int i=0;i<values.length;i++){
            while(num>=values[i]){
                roman.append(symbols[i]);
                num-=values[i];
            }
        }
        return roman.toString();
    }


    public static String removeGPlus1(String address) {
        if (StringUtils.isBlank(address))
            return "";
        address = address.replaceAll("unnamed road,", "");
        address = address.replaceAll("unnamed road", "");
        address = address.replaceAll("Unnamed Road", "");
        address = address.replaceAll("Unnamed Road,", "");
        address = address.replaceAll(",", "");
        address = address.replaceAll("[\" \"]+", " ");

        String[] addrList = address.split(" ");
        String gPlusCode = "";
        for (String addr: addrList) {
            if (isGPlusCode(addr)) {
                gPlusCode = addr;
                break;
            }
        }

        List<String> addrListTemp =Arrays.asList(addrList);
        List<String> arrList = new ArrayList<String>(addrListTemp);
        arrList.remove(gPlusCode);

        String rawAddress = String.join(" ", arrList);

        return rawAddress;

    }

    public static boolean isGPlusCode(String str) {
        String REGEX = "^[2-9cfghjmpqrvwx]{1,8}[+][2-9cfghjmpqrvwx]+[0]*[,]*$";
        Pattern pattern = Pattern.compile(REGEX, Pattern.CASE_INSENSITIVE);
        Matcher matcher = pattern.matcher(str);

        boolean lenFlag = false;
        String strForFlag = str.replace("+", "");

        if (strForFlag.length() <= 15) {
            lenFlag = true;
        }


        return matcher.matches() && lenFlag;
    }
    public static String removeGPlus(String address) {
        if (StringUtils.isBlank(address))
            return "";
        address = address.replaceAll("Unnamed, Road","");
        address = address.replaceAll("Unnamed Road,", "");
        address = address.replaceAll("Unnamed Rd,", "");
        address = address.replaceAll("unnamed road,", "");
        address = address.replaceAll("unnamed road", "");
        address = address.replaceAll("Unnamed Road", "");
        address = address.replaceAll("Unnamed Rd", "");
        // 使用正则表达式匹配 Plus Code
        Pattern pattern = Pattern.compile("[a-zA-Z0-9]{4,}\\+[a-zA-Z0-9]{2,3},{0,2}");
        Matcher matcher = pattern.matcher(address);

        // 用空字符串替换 Plus Code
        String result = matcher.replaceAll("");

        return result.trim();
    }

    public static String removePhoneAddress(String address) {
        List<String> possiblePhoneList = getMatchers("\\d[\\d\\s_-]*\\d", address);

        for (String possiblePhone: possiblePhoneList) {
            String phoneClean = possiblePhone.replaceAll("[\\s_-]*", "");
            if (phoneClean.length() > 9){
                address = address.replaceAll(possiblePhone, "");
            }
        }
        if (!isNull(address)) {
            return address;
        } else {
            return "";
        }
    }


    public static boolean isNull(String str) {
        if (str == null)
            return true;
        List<String> nullList = Arrays.asList("None", "null", "NULL", "NaN", "nan", "");
        return nullList.contains(str) || nullList.contains(str.trim());
    }

    public static boolean isNan(String str){
        if (StringUtils.isBlank(str) || str.equals("NaN") || str.equals("nan")){
            return true;
        }
        else return false;
    }

    public static List<String> getMatchers(String regex, String source){
        Pattern pattern = Pattern.compile(regex);
        Matcher matcher = pattern.matcher(source);
        List<String> list = new ArrayList<>();
        while (matcher.find()) {
            list.add(matcher.group());
        }
        return list;
    }

    public static int getLocationConfidence(String source, Boolean geoInfoConfirm, Boolean userAdjusted, Boolean userVerified) {
        if (source.equals(AccessUtil.User)) {
            return userSourceConfidence(geoInfoConfirm, userAdjusted, userVerified);
        }else if(source.equals(AccessUtil.Google)){
            return 65;
        } else if (source.equals(AccessUtil.Here)) {
            return 18;
        } else if (source.equals(AccessUtil.DataMining))
            return 96;
        else if(source.equals(AccessUtil.OldMaterDB))
            return 95;
        return 0;
    }

    public static int getTomTomLocationConfidence(Boolean isPoi) {
        return isPoi ? 65 : 28;
    }


    public static int userSourceConfidence(Boolean geoInfoConfirm, Boolean userAdjusted, Boolean userVerified) {

        String confirm = bool2Str(geoInfoConfirm);
        String adjusted = bool2Str(userAdjusted);
        String verified = bool2Str(userVerified);

        int confidence = 15;

        if (confirm.equals("true") && adjusted.equals("true")){
            confidence = 55;
        } else if (confirm.equals("true") || adjusted.equals("true")) {
            confidence = 45;
        } else if (confirm.equals("false") && adjusted.equals("false")){
            confidence = 40;
        } else if (verified.equals("false")) {
            confidence = 38;
        } else if (adjusted.equals("false")) {
            confidence = 35;
        } else if (verified.equals("true")) {
            confidence = 20;
        } else if (confirm.equals("false")) {
            confidence = 17;
        } else if (!confirm.equals("null") || !adjusted.equals("null")) {
            confidence = 17;
        }

        return confidence;
    }


    public static String bool2Str(Boolean b) {
        if (b == null ) {
            return "null";
        } else if (b == true) {
            return "true";
        } else {
            return "false";
        }
    }

    public static String getAlphaNumericString(int n) {

        // chose a Character random from this String
        String AlphaNumericString = "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
                + "0123456789"
                + "abcdefghijklmnopqrstuvxyz";

        // create StringBuffer size of AlphaNumericString
        StringBuilder sb = new StringBuilder(n);

        for (int i = 0; i < n; i++) {

            // generate a random number between
            // 0 to AlphaNumericString variable length
            int index
                    = (int) (AlphaNumericString.length()
                    * Math.random());

            // add Character one by one in end of sb
            sb.append(AlphaNumericString
                    .charAt(index));
        }

        return sb.toString();
    }

    public static String capitalizeWord(String str) {
        if (isNull(str))
            return "";
        StringBuilder result = new StringBuilder();
        boolean nextTitleCase = true;

        for (char c : str.toCharArray()) {
            if (!Character.isLetterOrDigit(c)) {
                nextTitleCase = true;
            } else if (nextTitleCase) {
                c = Character.toTitleCase(c);
                nextTitleCase = false;
            } else {
                c = Character.toLowerCase(c);
            }
            result.append(c);
        }
        return result.toString();
    }
    public static String capitalizeVietnamese(String str) {
        if (str == null || str.isEmpty()) {
            return str;
        }
        StringBuilder result = new StringBuilder();
        boolean nextTitleCase = true;

        for (char c : str.toCharArray()) {
            if (!Character.isLetterOrDigit(c)) {
                nextTitleCase = true;
            } else if (nextTitleCase) {
                c = Character.toTitleCase(c);
                nextTitleCase = false;
            } else {
                c = Character.toLowerCase(c);
            }
            result.append(c);
        }
        return result.toString();
    }

    public static MessageDigest digest;

    static {
        try {
            digest = MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException(e);
        }
    }


    private static final ThreadLocal<MessageDigest> messageDigestThreadLocal = ThreadLocal.withInitial(() -> {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("Failed to initialize SHA-256 MessageDigest", e);
        }
    });


    public static String sha256(String input) {
        byte[] hash;
        try {
            MessageDigest digest = messageDigestThreadLocal.get();
            hash = digest.digest(input.getBytes(StandardCharsets.UTF_8));
        } catch (Exception e) {
            return "abcde";
        }
        StringBuilder hexString = new StringBuilder();
        for (byte b : hash) {
            String hex = Integer.toHexString(0xff & b);
            if (hex.length() == 1) {
                hexString.append('0');
            }
            hexString.append(hex);
        }
        return hexString.toString();
    }

    public static String romanToInt(String s) {
        HashMap<String, Integer> map = new HashMap<>();
        map.put("I", 1);
        map.put("V", 5);
        map.put("X", 10);
        map.put("L", 50);
        map.put("C", 100);
        map.put("D", 500);
        map.put("M", 1000);
        map.put("IV", 4);
        map.put("IX", 9);
        map.put("XL", 40);
        map.put("XC", 90);
        map.put("CD", 400);
        map.put("CM", 900);
        int res = 0;
        int idx = 0;
        s = s.toUpperCase();
        while(idx<s.length()){
            if(idx+1<s.length()&&map.containsKey(s.substring(idx, idx+2))){
                res += map.getOrDefault(s.substring(idx, idx+2),0);
                idx += 2;
            }else{
                res += map.getOrDefault(s.substring(idx, idx+1),0);
                idx ++;
            }
        }
        return res == 0 || !intToRoman(res+"").equals(s) ? "":res+"";
    }

    public static String getStackTrace(Exception e) {
        StringWriter sw = new StringWriter();
        PrintWriter pw = new PrintWriter(sw);
        e.printStackTrace(pw);
        String ExceptionStackMsg = sw.toString();
        return ExceptionStackMsg;
    }

    public static long getTimeStamp() {
        return System.currentTimeMillis() / 1000;
    }


    public static Map<String, Object> jsonToMap(String json){
        try {
            ObjectMapper objectMapper = new ObjectMapper();
            Map<String, Object> map = objectMapper.readValue(json, Map.class);
            return map;
        } catch (Exception e) {
            Map<String, Object> emptyMap = Collections.emptyMap();
            return emptyMap;
        }

    }

    public static Object jsonToObject(String json){
        try {
            ObjectMapper objectMapper = new ObjectMapper();
            Object o = objectMapper.readValue(json, Object.class);
            return o;
        } catch (Exception e) {
            Object tmp = Collections.emptyMap();
            return tmp;
        }

    }

    public static String getTodayString() {
        return DateTimeFormatter.ofPattern("yyyy-MM-dd", Locale.ENGLISH).format(LocalDateTime.now());
    }

    public static <T extends Serializable> T deepCopy(T object) {
        try {
            ByteArrayOutputStream bos = new ByteArrayOutputStream();
            ObjectOutputStream oos = new ObjectOutputStream(bos);
            oos.writeObject(object);
            oos.flush();
            oos.close();
            bos.close();

            ByteArrayInputStream bis = new ByteArrayInputStream(bos.toByteArray());
            ObjectInputStream ois = new ObjectInputStream(bis);
            T copy = (T) ois.readObject();
            ois.close();
            bis.close();
            return copy;
        } catch (IOException | ClassNotFoundException e) {
            e.printStackTrace();
            return null;
        }
    }

    public static String FindAndReplaceUnmatchedParentheses(String str) {
        Stack<Integer> stack = new Stack<>();

        char[] chars = str.toCharArray();

        // Traverse the string
        for (int i = 0; i < chars.length; i++) {
            char ch = chars[i];

            if (ch == '(') {
                stack.push(i);
            } else if (ch == ')') {
                if (stack.isEmpty()) {
                    chars[i] = Character.MIN_VALUE; // Replace unmatched ')' with a space or any other character
                } else {
                    stack.pop();
                }
            }
        }

        // Any remaining '(' in the stack are unmatched
        while (!stack.isEmpty()) {
            chars[stack.pop()] = Character.MIN_VALUE; // Replace unmatched '(' with a space or any other character
        }

        return new String(chars);
    }

    public static String DeleteBracketInVnFoodyRawAddress(String raw_address, TraceMsg traceMsg) {
        try {
            if (!raw_address.contains("[") && !raw_address.contains("]")) {
                traceMsg.addEvent("raw_address_no_need_delete_bracket", raw_address);
                return raw_address;
            }
            String bottom = GetStringAfterLastBracket(raw_address);
            List<String> list = GetSubStringListInBrackets(raw_address);
            if (list.size() == 0) {
                traceMsg.addEvent("bracket_string_list_empty",raw_address);
                return raw_address;
            }
            List<String> dedupedList = RemoveDuplicatesWithOrder(list);
            List<String> finalList = new ArrayList<>();

//        全局中进一步去重
            String final_address = bottom;
            for (int i=0; i < dedupedList.size(); i++) {
                String s = dedupedList.get(i);
                if (final_address.contains(s)) {
                    continue;
                } else {
                    finalList.add(s);
                    final_address = s + ", " + final_address;
                }
            }

            // 拼接，最后一个不加逗号
            final_address = bottom.trim();
            for (int i = finalList.size() - 1; i >= 0; i--) {
                String s = finalList.get(i).trim();
                final_address = s + ", " + final_address;
            }
            return final_address;

        } catch (Exception e) {
            traceMsg.addEvent("vn_delete_bracket_exception", CommonUtil.getStackTrace(e));
            return "";
        }

    }
    public static String GetStringAfterLastBracket(String input) {
        int lastIndex = input.lastIndexOf(']');
        if (lastIndex != -1 && lastIndex < input.length() - 1) {
            return input.substring(lastIndex + 1);
        } else {
            return input; // 返回空字符串，如果没有找到 ']' 或 ']' 是最后一个字符
        }
    }

    public static List<String> GetSubStringListInBrackets(String s) {

        List<String> result = new ArrayList<>();
        // Define the regular expression pattern to match text inside square brackets
        Pattern pattern = Pattern.compile("\\[(.*?)\\]");
        Matcher matcher = pattern.matcher(s);

        // Find all matches
        while (matcher.find()) {
            // Add the matched substring (without the brackets) to the result list
            result.add(matcher.group(1));
        }
        return result;
    }

    public static List<String> RemoveDuplicatesWithOrder(List<String> list) {
        Set<String> set = new LinkedHashSet<>(list);
        return new ArrayList<>(set);
    }

//    检查一个字符串是阿拉伯数字或者中文数字
    public static boolean IsNumericForTW(String s) {
        try {
            try {
                Integer.parseInt(s);
                return true;
            } catch (Exception e) {
                if (isChineseNumeric(s)) {
                    return true;
                } else {
                    return false;
                }
            }
        } catch (Exception e) {
            return false;
        }

    }

//    检查一个字符串是否为中文数字
    public static boolean isChineseNumeric(String str) {
        if ("".equals(str)) {
            return false;
        }
        for (int i = 0; i < str.length(); i++) {
            char c = str.charAt(i);
            if (!isChineseDigit(c)) {
                return false;
            }
        }
        return true;
    }

    public static boolean isChineseDigit(char c) {
        return (c >= '零' && c <= '九') || c == '十' || c == '百' || c == '千' || c == '万' || c == '亿'
                || c == '壹' || c == '貳' || c == '參' || c == '肆' || c == '伍' || c == '陸' || c == '柒'
                || c == '捌' || c == '玖' || c == '拾' || c == '佰' || c == '仟' || c == '萬' || c == '億';
    }

    public static String removePhAdminBlank(String admin, TraceMsg traceMsg) {
        if (StringUtils.isBlank(admin))
            return "";
        String old = admin;
        admin = admin.trim();
        admin = admin.replace("  ", " ");
        if (!old.equals(admin)) {
            traceMsg.addEvent("admin_adjusted_blank", "old: " + old + ", new: " + admin);
        }
        return admin;
    }

//    https://confluence.shopee.io/pages/viewpage.action?pageId=2596663800
    public static String adjustPhAdmin4(String admin4, TraceMsg traceMsg) {
        if (admin4 == null || admin4.isEmpty()) {
            return "";
        }
        String old = admin4;
//        首字母大写
        admin4 = admin4.substring(0, 1).toUpperCase() + admin4.substring(1);

//        “-”的后边按照大写来处理
        String[] l = admin4.split("-");
        if (l.length > 1) {
            for (int i = 1; i < l.length; i++) {
                String str = l[i];
                String newStr  = str.substring(0, 1).toUpperCase() + str.substring(1);
                l[i] = newStr;
            }
        }
        admin4 = String.join("-", l);

        //        空格“ ”之后的首字母
        l = admin4.split(" ");
        if (l.length > 1) {
            for (int i = 1; i < l.length; i++) {
                String str = l[i];
                String newStr  = str.substring(0, 1).toUpperCase() + str.substring(1);
                l[i] = newStr;
            }
        }
        admin4 = String.join(" ", l);

        //        左括号 “(” 之后首字母
        l = admin4.split("\\(");
        if (l.length > 1) {
            for (int i = 1; i < l.length; i++) {
                String str = l[i];
                String newStr  = str.substring(0, 1).toUpperCase() + str.substring(1);
                l[i] = newStr;
            }
        }
        admin4 = String.join("(", l);

        traceMsg.addEvent("non_std_ad4_adjusted", "old: " + old + ", new: " + admin4);
        return admin4;
    }


    public static  boolean containsChinese(String str) {
        return str != null && str.matches(".*[\\p{IsHan}].*");
    }

    public static String geohash(double latitude, double longitude, int precision) {
        // 使用ch.hsr.geohash库进行编码
        return ch.hsr.geohash.GeoHash.withCharacterPrecision(latitude, longitude, precision).toBase32();
    }






    public static void main(String[] args) {
//        String admin = " metro  manila";
//        System.out.println(removePhAdminBlank(admin, TraceMsg.newAggregateTraceMsg()));

        // String s1 = "之 9, No. 500 樓5, Songshan Rd, Xinyi District, Taipei City, Taiwan 110";
        // String s2 = "Songshan Rd, Xinyi District, Taipei City, Taiwan 110";
        // String s3 = "裕成南路280巷56號";
        // String s4 = "裕成南路280巷56號good hotel";
        // String s5 = "好的开门";

        // System.out.println(s1 + ", \thas chinese: " + containsChinese(s1));
        // System.out.println(s2 + ", \thas chinese: " + containsChinese(s2));
        // System.out.println(s3 + ", \thas chinese: " + containsChinese(s3));
        // System.out.println(s4 + ", \thas chinese: " + containsChinese(s4));
        // System.out.println(s5 + ", \thas chinese: " + containsChinese(s5));
        System.out.println(geohash(-6.175110, 106.708800, 7));
    }

}
