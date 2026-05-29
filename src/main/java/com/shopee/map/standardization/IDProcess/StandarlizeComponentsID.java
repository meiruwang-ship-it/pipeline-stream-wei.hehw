package com.shopee.map.standardization.IDProcess;

import com.shopee.map.filter.filterUtils;
import com.shopee.map.schema.ODSPoiPlatformSchema;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.standardization.InputMessage;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.commons.lang3.StringUtils;

import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.java.tuple.Tuple3;
import org.apache.flink.util.Collector;
import org.junit.Test;

import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.shopee.map.utils.AccessUtil.PoiPlatformOperationUndelete;
import static com.shopee.map.utils.CommonUtil.*;

public class StandarlizeComponentsID implements FlatMapFunction<Tuple3<InputMessage, Map<String, String>, TraceMsg>, Tuple3<InputMessage, Map<String, String>, TraceMsg>> {
    private static final Map<String, Map<String, List<String>>> STD_MAPPING =
            new HashMap<String, Map<String, List<String>>>() {{
                // 添加全称和缩写的映射关系
//        put("place_name_parsed", new HashMap<String, List<String>>() {{
//            put("apartemen", Arrays.asList("apt", "apsrtemen"));
//            put("bengkel", Arrays.asList("bgkl"));
//            put("gedung", Arrays.asList("gd", "gd."));
//            put("jembatan", Arrays.asList("jemb"));
//            put("kampung", Arrays.asList("kp", "kp.", "ko."));
//            put("kavling", Arrays.asList("kav", "kav."));
//            put("kompleks", Arrays.asList("komp", "komplek"));
//            put("kost", Arrays.asList("kos"));
//            put("perumahan", Arrays.asList("perum", "perum."));
//            put("pondok", Arrays.asList("pd", "pd."));
//            put("pondok pesantren", Arrays.asList("pp", "ponpes", "pes"));
//            put("rumah", Arrays.asList("rm", "ruma"));
//            put("Universitas Islam Negeri", Arrays.asList("Uin", "UIN"));
//            put("Kantor Cabang Pembantu", Arrays.asList("KCP"));
//            put("Kantor Cabang Utama", Arrays.asList("KPU"));
//            put("perseroan terbatas", Arrays.asList("pt"));
//            put("sekolah menengah atas", Arrays.asList("sma"));
//            put("masjid", Arrays.asList("mesjid"));
//            put("rumah sakit", Arrays.asList("RS."));
//            put("pasar", Arrays.asList("Ps."));
//            put("dekat", Arrays.asList("deket"));
//            put("depan", Arrays.asList("dpn", "drpan"));
//            put("dalam", Arrays.asList("dlm"));
//            put("seberang", Arrays.asList("sebrang"));
//        }});
        put("jalan_parsed", new HashMap<String, List<String>>() {{
            put("gang", Arrays.asList("gg", "gg."));
            put("jalan", Arrays.asList("jl", "jln", "jl.", "jln."));
            put("kampung", Arrays.asList("kp", "kp.", "ko."));
            put("lorong", Arrays.asList("lr", "lr.", "lrg", "lrg."));
        }});

        put("gang_parsed", new HashMap<String, List<String>>() {{
            put("gang", Arrays.asList("gg", "gg."));
            put("jalan", Arrays.asList("jl", "jln", "jl.", "jln."));
            put("kampung", Arrays.asList("kp", "kp.", "ko."));
            put("lorong", Arrays.asList("lr", "lr.", "lrg", "lrg."));
        }});
        put("jalan_name_parsed", new HashMap<String, List<String>>() {{
            put("gang", Arrays.asList("gg", "gg."));
            put("jalan", Arrays.asList("jl", "jln", "jl.", "jln."));
            put("kampung", Arrays.asList("kp", "kp.", "ko."));
            put("lorong", Arrays.asList("lr", "lr.", "lrg", "lrg."));
        }});
        put("gang_name_parsed", new HashMap<String, List<String>>() {{
            put("gang", Arrays.asList("gg", "gg."));
            put("jalan", Arrays.asList("jl", "jln", "jl.", "jln."));
            put("kampung", Arrays.asList("kp", "kp.", "ko."));
            put("lorong", Arrays.asList("lr", "lr.", "lrg", "lrg."));
        }});
        put("house_number_parsed", new HashMap<String, List<String>>() {{
            put("nomor", Arrays.asList("no", "nomer"));
            put("nomor rumah", Arrays.asList("nomer ruma", "nomer rumah"));
        }});
        put("block_parsed", new HashMap<String, List<String>>() {{
            put("blok", Arrays.asList("blk"));
            put("gedung", Arrays.asList("gd"));
        }});
        put("admin_division_4_parsed", new HashMap<String, List<String>>() {{
            put("desa", Arrays.asList("ds", "des"));
            put("dusun", Arrays.asList("dsn", "dsn."));
            put("kampung", Arrays.asList("kp", "kp.", "ko.", "ko", "kampoeng", "kampong"));
            put("kelurahan", Arrays.asList("kel", "kel."));
        }});
        put("admin_division_4_filled", new HashMap<String, List<String>>() {{
            put("desa", Arrays.asList("ds", "des"));
            put("dusun", Arrays.asList("dsn", "dsn."));
            put("kampung", Arrays.asList("kp", "kp.", "ko.", "ko", "kampoeng", "kampong"));
            put("kelurahan", Arrays.asList("kel", "kel."));
        }});
    }};

    private static final List<String> street_alias = new ArrayList<String>() {{
        add("jalan_parsed");
        add("gang_parsed");
    }};

    // id风控使用：id风控ad1\ad2\ad3\raw_address使用原始透传数据，无需大小写转换，with haodi
    private static final Set<String> risk_admin_keys = new HashSet<String>(){{
        // 风控数据ad关键词
        add("admin_division_1_ods");
        add("admin_division_2_ods");
        add("admin_division_3_ods");
        add("raw_address");
    }};

    private static final Set<String> admin_keys = new HashSet<String>(){{
        // 正常数据ad关键词
        add("original_admin_division_1_ods");
        add("original_admin_division_2_ods");
        add("original_admin_division_3_ods");
        add("original_admin_division_4_ods");
        add("original_raw_address");
        add("ner_result_json");
        add("raw_address");
        add("jalan_number_parsed");
        add("gang_number_parsed");
        add("gang_number");
        add("jalan_number");
        add("original_poi_name");
        add("original_cls_id");
        add("original_node_tp");
        add("original_data_tp");
        add("original_child_name");
        add("poiid");
        add("original_index_id");
        add("polygon");
    }};

    public static Tuple3<String, String,String> ner_street_split(String rawStreet) {
        // 输入是input.f1中key为street的值，键名为"jalan_parsed"和"gang_parsed"
        // ner_street_split 方法的主要功能是将输入的原始街道信息 rawStreet 拆分为街道名称 streetName、街道号码 streetNumber，
        // 并组合得到完整的街道信息 street，最终将这三个结果封装成一个 Tuple3 对象返回。
        String streetName = "";
        String streetNumber = "";
        String street = "";


        String[] tmpSplit = Arrays.stream(rawStreet.split("\\s|,|:|-|\\.")).filter(StringUtils::isNotBlank).toArray(String[]::new);
        // "\\s|,|:|-|\\." 是一个正则表达式，它使用了逻辑或运算符 | 来匹配多个不同的分隔符：
        // \\s：表示匹配任意空白字符，包括空格、制表符、换行符等。
        // ,：表示匹配逗号。
        // :：表示匹配冒号。
        // -：表示匹配连字符。
        // \\.：表示匹配点号，由于点号在正则表达式中有特殊含义，所以需要使用反斜杠进行转义。
        // filter 是流的一个中间操作，用于过滤流中的元素，只保留满足指定条件的元素。
        // StringUtils::isNotBlank 是一个方法引用，它引用了 Apache Commons Lang 库中 StringUtils 类的 isNotBlank 方法。
        // 该方法用于判断一个字符串是否不为空且不只包含空白字符。
        // 因此，这一步操作会过滤掉流中所有为空或仅包含空白字符的字符串。
        // 例如，如果 rawStreet 是 "Street Name, 123 - Building"，
        // 经过 split 方法处理后，会得到一个字符串数组 ["Street", "Name", "123", "Building"]。
        if (rawStreet.isEmpty() || tmpSplit.length == 0) {
            // 如果输入的 rawStreet 为空，或者分割后的数组 tmpSplit 长度为 0，则直接返回包含空字符串的 Tuple3 对象。
            return Tuple3.of(streetName, streetNumber, street);
        }

        String lastElem = tmpSplit[tmpSplit.length - 1];
        // address字段
        if (!lastElem.matches(".*\\b(rt|rw|blk|no)\\b")) {
            // 这段代码主要对字符串 lastElem 进行检查和处理，目的可能是从街道地址相关信息里提取出合适的编号部分。
            // 它会先判断 lastElem 是否包含特定关键字（rt、rw、blk、no），
            // 若不包含，就尝试用正则表达式匹配以字母或数字组合且以数字结尾的部分，并且要求匹配结果长度不超过 5 个字符，
            // 若匹配成功就更新 lastElem 以及 tmpSplit 数组的最后一个元素。
            Pattern pattern = Pattern.compile("(\\w+)(\\d+)$");
            Matcher matcher = pattern.matcher(lastElem);
            if (matcher.find() && matcher.group().length() <= 5) {
                lastElem = matcher.group();
                tmpSplit[tmpSplit.length - 1] = lastElem;
            }
        }
        // 输入是input.f1中key为street的键值对，键名为"jalan_parsed"和"gang_parsed"
        String numResult = ner_check_num(lastElem);
        // private static String ner_check_num(String s) {
        //        return StringUtils.isNumeric(s) ? s : romanToInt(s);
        //    }
        if (StringUtils.isNotBlank(numResult)) {
            // Arrays.copyOf(tmpSplit, tmpSplit.length - 1)：
            // 创建一个新数组，该数组包含 tmpSplit 数组的前 tmpSplit.length - 1 个元素。
            // 这里的目的是排除 tmpSplit 数组的最后一个元素，因为假设最后一个元素是街道号码。
            // String.join(" ", ...)：使用空格 " " 作为分隔符，将新数组中的元素连接成一个字符串，这个字符串即为街道名称 streetName。
            // intToRoman(numResult)：调用 intToRoman 方法，将 numResult 转换为罗马数字，结果赋值给 streetNumber。
            // street = streetName + " " + streetNumber：将街道名称和街道号码用空格连接起来，得到完整的街道信息 street。
            streetName = String.join(" ", Arrays.copyOf(tmpSplit,tmpSplit.length - 1));
            streetNumber = intToRoman(numResult);
            street = streetName + " " + streetNumber;
        } else {
            streetName = String.join(" ", tmpSplit);
            streetNumber = "";
            street = streetName;
        }
        return  Tuple3.of(streetName, streetNumber, street);
    }

    private static String standardize_street_name(String str) {
        if (filterUtils.isNull(str))
            return "";
        str = str.replaceFirst("^(jln(\\.\\s|\\.|\\s))|(jalan\\.?\\s?)", "jalan ");
        str = str.replaceFirst("^(gg(\\.\\s|\\.|\\s))|(gang\\.?\\s?)", "gang ");
        return str;
    }
    private static String full_spelling(String key, String value) {
        if (StringUtils.isBlank(value))
            return "";
        if (!STD_MAPPING.containsKey(key))
            return value;
        key = key.toLowerCase();
        value = value.toLowerCase();
        Map<String, List<String>> stringListMap = STD_MAPPING.get(key);
        for (Map.Entry<String, List<String>> entry : stringListMap.entrySet()) {
            String std_word = entry.getKey();
            List<String> need2repl = entry.getValue();
            for (String repl : need2repl) {
                if (value.startsWith(repl + " "))
                    value = std_word + " " + value.split(" ", 2)[1];
                if (value.contains(" " + repl + " "))
                    value = value.replace(" " + repl + " ", " " + std_word + " ");
                if (repl.charAt(repl.length() - 1) == '.') {
                    if (value.startsWith(repl + " "))
                        value = std_word + " " + value.split(repl, 2)[1];
                    if (value.contains(" " + repl))
                        value = value.replace(" " + repl, " " + std_word + " ");
                }
            }
        }
        if (("jalan_parsed".equals(key) ||"jalan_name_parsed".equals(key) ) && !value.startsWith("jalan"))
            value = "jalan " + value;
        if (("gang_parsed".equals(key) ||"gang_name_parsed".equals(key) ) && !value.startsWith("gang"))
            value = "gang " + value;
        return value.trim();
    }
    private static String ner_check_num(String s) {
        return StringUtils.isNumeric(s) ? s : romanToInt(s);
    }

    @Override
    public void flatMap(Tuple3<InputMessage, Map<String, String>, TraceMsg> input, Collector<Tuple3<InputMessage, Map<String, String>, TraceMsg>> collector) throws Exception {
        if (input.f0.getSource().equals(AccessUtil.Interpolation)) {
            collector.collect(input);
            return;
        }
        InputMessage inputMessage = input.f0;
        String source = input.f0.getSource();
        TraceMsg traceMsg = input.f2;

        if (inputMessage.getSource().equals(AccessUtil.PoiPlatform)) {
            ODSPoiPlatformSchema ods = GsonUtil.GsonToBean(inputMessage.getOds_content(), ODSPoiPlatformSchema.class);
            if (AccessUtil.PoiPlatformOperationDelete.equals(ods.getType())
                    || PoiPlatformOperationUndelete.equals(ods.getType())) {
                // 对poi的delete、undelete操作不需要处理地址内容
                traceMsg.addEvent("skip_standardization", "for poi delete/undelete");
                collector.collect(input);
                return ;
            }
        }

        Map<String,String> standardization_address = new HashMap<>(input.f1);
        input.f2.addEvent("before SA", GsonUtil.BeanToJson(input.f1));
        for (String street : street_alias) {
            // 这段代码的主要功能是遍历 street_alias 列表中的每个街道别名，检查 standardization_address 映射中是否包含该街道别名。
            // 如果包含，则尝试调用 ner_street_split 方法对 input.f1 中对应街道别名的值进行拆分，
            // 然后将拆分结果进行标准化处理后存入 standardization_address 映射中。若在拆分过程中出现异常，会记录异常信息到 traceMsg 中。
            if (standardization_address.containsKey(street)) {
                try {
                    Tuple3<String, String,String> tuples = ner_street_split(input.f1.get(street));
                    // 获得input.f1中Key为street的键值对并进行ner_street_split的操作
                    // Tuple3<StreetName,StreetNum,Street>
                    standardization_address.put(street.replace("_parsed","") + "_name_parsed", standardize_street_name(tuples.f0.trim()));
                    // standardize_street_name主要功能是对输入的字符串 str 进行预处理，
                    // 首先检查字符串是否为空，如果为空则直接返回空字符串；
                    // 然后对字符串进行特定前缀的替换操作，将符合特定规则的街道类型缩写或全称替换为标准的街道类型全称，
                    // 最后返回处理后的字符串
                    // 字符串拼接操作-> <jalan_name_parsed,StreetName>/<gang_name_parsed,StreetName>
                    standardization_address.put(street.replace("_parsed","") + "_number_parsed", tuples.f1.trim());
                    // 字符串拼接操作-> <jalan_number_parsed,StreetNum>/<gang_number_parsed,StreetNum>
                } catch (Exception e) {
                    traceMsg.addEvent("ner_street_split_exception", "input: " + street + ", exception: " + CommonUtil.getStackTrace(e));
                }
            }
        }
        // 对input.f1添加字段<jalang/gang_name_parsed,StreetName>和<jalang/gang_number_parsed,StreetNum>
        standardization_address.forEach((k, v) ->
                standardization_address.put(k,STD_MAPPING.containsKey(k)? full_spelling(k, v):v));
        // 对 standardization_address 这个 Map 中的值（value）进行标准化处理，将其中的缩写替换为全称。
        // STD_MAPPING 是一个嵌套的 Map，它存储了不同键对应的缩写和全称的映射关系。
        // 通过遍历 standardization_address，检查每个键是否存在于 STD_MAPPING 中，
        // 如果存在则调用 full_spelling 方法将值中的缩写替换为全称，否则保持原值不变
        // id风控：id风控ad1\ad2\ad3\raw_address使用原始透传数据，无需大小写转换，with haodi
        standardization_address.forEach((k, v) ->
                standardization_address.
                        put(k,admin_keys.contains(k)
                                || (source.equals(AccessUtil.Risk) && risk_admin_keys.contains(k)
                                || (source.equals(AccessUtil.Risk_Seller) && risk_admin_keys.contains(k))) ?
                                // 卖家风控数据同买家一样
                                // 满足条件使用原始值，否则调用函数处理
                                v: capitalizeVietnamese(v)));
        // capitalizeVietnamese 方法的主要功能是将输入的越南语字符串进行大小写转换处理，
        // 将每个单词的首字母转换为大写，其余字母转换为小写。
        // 这里的 “单词” 以非字母和非数字字符作为分隔。
        for (String street : street_alias) {
            if (standardization_address.containsKey(street)) {
                String street_name = standardization_address.
                        get(street.replace("_parsed","") + "_name_parsed");
                String street_number = standardization_address.
                        get(street.replace("_parsed","") + "_number_parsed");
                standardization_address.put(street,(street_name + " " + street_number).trim());
                // 字符串拼接操作-> <jalan/gang_parsed, street_name + " " + street_number>
            }
        }
        input.f1 = standardization_address;
        input.f2.addEvent("after SA", GsonUtil.BeanToJson(input.f1));
        // 该过程一共添加了三个字段
        // <jalan_name_parsed,StreetName>/<gang_name_parsed,StreetName>
        // <jalan_number_parsed,StreetNum>/<gang_number_parsed,StreetNum>
        // <jalan/gang_parsed, street_name + " " + street_number>
        collector.collect(input);
    }


    @Test
    public void test(){
        String source = AccessUtil.Risk;
        String streetName = "JALAN GRIYA CIMANGIR";
        String ad1 = "SUMATERA BARAT";
        HashMap<String, String> standardization_address = new HashMap<>();
        standardization_address.put("jalan_parsed",streetName);
        standardization_address.put("admin_division_1_ods",ad1);
        standardization_address.put("other_info","ABC DEF");
        for (String street : street_alias) {
            if (standardization_address.containsKey(street)) {
                Tuple3<String, String,String> tuples = ner_street_split(standardization_address.get(street));
                standardization_address.put(street.replace("_parsed","") + "_name_parsed", standardize_street_name(tuples.f0.trim()));
                standardization_address.put(street.replace("_parsed","") + "_number_parsed", tuples.f1.trim());
            }
        }

        standardization_address.forEach((k, v) -> standardization_address.put( k,STD_MAPPING.containsKey(k)? full_spelling(k, v):v));
        standardization_address.forEach((k, v) -> standardization_address.put(k,admin_keys.contains(k) || (source.equals(AccessUtil.Risk) && risk_admin_keys.contains(k))? v: capitalizeVietnamese(v)));
        for (String street : street_alias) {
            if (standardization_address.containsKey(street)) {
                String street_name = standardization_address.get(street.replace("_parsed","") + "_name_parsed");
                String street_number = standardization_address.get(street.replace("_parsed","") + "_number_parsed");
                standardization_address.put(street,(street_name + " " + street_number).trim());
            }
        }

        System.out.println("standardization_address = " + standardization_address);
    }
}

