package com.shopee.map.standardization;

import com.shopee.map.filter.filterUtils;
import com.shopee.map.utils.CommonUtil;
import org.apache.commons.lang3.StringUtils;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.api.java.tuple.Tuple3;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.*;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.shopee.map.utils.CommonUtil.capitalizeWord;
import static com.shopee.map.utils.CommonUtil.romanToInt;
import static com.shopee.map.filter.filterUtils.isNull;
import static com.shopee.map.filter.filterUtils.isNotNull;
public class StandardizationAddress {
    private static final Map<String, Map<String, List<String>>> STD_MAPPING = new HashMap<String, Map<String, List<String>>>() {{
        put("place_name", new HashMap<String, List<String>>() {{
            put("apartemen", Arrays.asList("apt", "apsrtemen"));
            put("bengkel", Arrays.asList("bgkl"));
            put("gedung", Arrays.asList("gd", "gd."));
            put("jembatan", Arrays.asList("jemb"));
            put("kampung", Arrays.asList("kp", "kp.", "ko."));
            put("kavling", Arrays.asList("kav", "kav."));
            put("kompleks", Arrays.asList("komp", "komplek"));
            put("kost", Arrays.asList("kos"));
            put("perumahan", Arrays.asList("perum", "perum."));
            put("pondok", Arrays.asList("pd", "pd."));
            put("pondok pesantren", Arrays.asList("pp", "ponpes", "pes"));
            put("rumah", Arrays.asList("rm", "ruma"));
            put("Universitas Islam Negeri", Arrays.asList("Uin", "UIN"));
            put("Kantor Cabang Pembantu", Arrays.asList("KCP"));
            put("Kantor Cabang Utama", Arrays.asList("KPU"));
            put("perseroan terbatas", Arrays.asList("pt"));
            put("sekolah menengah atas", Arrays.asList("sma"));
            put("masjid", Arrays.asList("mesjid"));
            put("rumah sakit", Arrays.asList("RS."));
            put("pasar", Arrays.asList("Ps."));
            put("dekat", Arrays.asList("deket"));
            put("depan", Arrays.asList("dpn", "drpan"));
            put("dalam", Arrays.asList("dlm"));
            put("seberang", Arrays.asList("sebrang"));
        }});
        put("jalan", new HashMap<String, List<String>>() {{
            put("gang", Arrays.asList("gg", "gg."));
            put("jalan", Arrays.asList("jl", "jln", "jl.", "jln."));
            put("kampung", Arrays.asList("kp", "kp.", "ko."));
            put("lorong", Arrays.asList("lr", "lr.", "lrg", "lrg."));
        }});
        put("gang", new HashMap<String, List<String>>() {{
            put("gang", Arrays.asList("gg", "gg."));
            put("jalan", Arrays.asList("jl", "jln", "jl.", "jln."));
            put("kampung", Arrays.asList("kp", "kp.", "ko."));
            put("lorong", Arrays.asList("lr", "lr.", "lrg", "lrg."));
        }});
        put("jalan_name", new HashMap<String, List<String>>() {{
            put("gang", Arrays.asList("gg", "gg."));
            put("jalan", Arrays.asList("jl", "jln", "jl.", "jln."));
            put("kampung", Arrays.asList("kp", "kp.", "ko."));
            put("lorong", Arrays.asList("lr", "lr.", "lrg", "lrg."));
        }});
        put("gang_name", new HashMap<String, List<String>>() {{
            put("gang", Arrays.asList("gg", "gg."));
            put("jalan", Arrays.asList("jl", "jln", "jl.", "jln."));
            put("kampung", Arrays.asList("kp", "kp.", "ko."));
            put("lorong", Arrays.asList("lr", "lr.", "lrg", "lrg."));
        }});
        put("house_no", new HashMap<String, List<String>>() {{
            put("nomor", Arrays.asList("no", "nomer"));
            put("nomor rumah", Arrays.asList("nomer ruma", "nomer rumah"));
        }});
        put("house_number", new HashMap<String, List<String>>() {{
            put("nomor", Arrays.asList("no", "nomer"));
            put("nomor rumah", Arrays.asList("nomer ruma", "nomer rumah"));
        }});
        put("block", new HashMap<String, List<String>>() {{
            put("blok", Arrays.asList("blk"));
            put("gedung", Arrays.asList("gd"));
        }});
        put("admin_division_4", new HashMap<String, List<String>>() {{
            put("desa", Arrays.asList("ds", "des"));
            put("dusun", Arrays.asList("dsn", "dsn."));
            put("kampung", Arrays.asList("kp", "kp.", "ko.", "ko", "kampoeng", "kampong"));
            put("kelurahan", Arrays.asList("kel", "kel."));
        }});
    }};

    public static final Set<String> nerKeys = new HashSet<String>() {{
        add("admin_division_1");
        add("admin_division_2");
        add("admin_division_3");
        add("admin_division_4");
        add("admin_division_5");
        add("block");
        add("zipcode");
        add("jalan");
        add("jalan_name");
        add("jalan_number");
        add("gang");
        add("gang_name");
        add("gang_number");
        add("place_name");
        add("house_number");
        add("rt");
        add("rw");
    }};

    private static final List<String> street_alias = new ArrayList<String>() {{
        add("jalan");
        add("gang");
    }};

    public static Map<String, String> callNer(String ad1, String ad2, String ad3, String raw_address) throws IOException {
        Map<String, String> results = new HashMap<>();
        NerSchema.NerInput nerInput = new NerSchema.NerInput(raw_address, new NerSchema.ExistingEntities(ad1, ad2, ad3));
        NerSchema.NerOutput ner = NerUtil.idNer(nerInput);
        ner.getResult().forEach(entity -> results.put(entity.type, entity.target_value));
        return results;
    }



    public static Map<String,String> get_standard_address(Map<String,String> nerResults){

        Map<String,String> standardization_address = new HashMap<>(nerResults);
        for (String street : street_alias) {
            if (standardization_address.containsKey(street)) {
                Tuple3<String, String,String> tuples = ner_street_split(nerResults.get(street));
                standardization_address.put(street + "_name", standardize_street_name(tuples.f0.trim()));
                standardization_address.put(street + "_number", (tuples.f1.trim()));
            }
        }
        standardization_address.forEach((k, v) -> standardization_address.put(k, full_spelling(k, v)));
        Tuple2<String, String> fmt_address_tuple = generate_fmt_address(standardization_address);

        standardization_address.put("formatted_address", fmt_address_tuple.f0);
        standardization_address.put("partial_formatted_address", fmt_address_tuple.f1);

        return standardization_address;
    }

    private static String full_spelling(String key, String value) {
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
        if (("jalan".equals(key) ||"jalan_name".equals(key) ) && !value.startsWith("jalan"))
            value = "jalan " + value;
        if (("gang".equals(key) ||"gang_name".equals(key) ) && !value.startsWith("gang"))
            value = "gang " + value;
        return value.trim();
    }
    private static String standardize_street_name(String str) {
        if (filterUtils.isNull(str))
            return "";
        str = str.replaceFirst("^(jln(\\.\\s|\\.|\\s))|(jalan\\.?\\s?)", "jalan ");
        str = str.replaceFirst("^(gg(\\.\\s|\\.|\\s))|(gang\\.?\\s?)", "gang ");
        return str;
    }

    private static Tuple3<String, String,String> ner_street_split(String rawStreet) {
        String streetName = "";
        String streetNumber = "";
        String street = "";

        String[] tmpSplit = rawStreet.split("\\s|,|:|-|\\.");

        if (rawStreet.isEmpty() || tmpSplit.length == 0) {
            return Tuple3.of(streetName, streetNumber, street);
        }

        String lastElem = tmpSplit[tmpSplit.length - 1];

        if (!lastElem.matches(".*\\b(rt|rw|blk|no)\\b")) {
            Pattern pattern = Pattern.compile("(\\w+)(\\d+)$");
            Matcher matcher = pattern.matcher(lastElem);

            if (matcher.find() && matcher.group(2).length() < 5) {
                lastElem = matcher.group(2);
                tmpSplit[tmpSplit.length - 1] = lastElem;
            }
        }
        String numResult = ner_check_num(lastElem);
        if (StringUtils.isNotBlank(numResult)) {
            streetName = String.join(" ", Arrays.copyOf(tmpSplit,tmpSplit.length - 1));
            streetNumber = numResult;
            street = streetName + " " + streetNumber;
        } else {
            streetName = String.join(" ", tmpSplit);
            streetNumber = "";
            street = streetName;
        }
        return  Tuple3.of(streetName, streetNumber, street);
    }
    private static String ner_check_num(String s) {
        return StringUtils.isNumeric(s) ? s : romanToInt(s);
    }

    public static Tuple2<String, String> generate_fmt_address(Map<String, String> obj) {
        String poi_name = capitalizeWord(obj.getOrDefault("place_name", ""));
        String jalan_name = capitalizeWord(obj.getOrDefault("jalan_name", ""));
        String jalan_number = obj.getOrDefault("jalan_number", "");
        jalan_number = CommonUtil.intToRoman(jalan_number);
        String jalan = (isNotNull(jalan_name) ? jalan_name : "") + " " + (isNotNull(jalan_number)? jalan_number:"");

        String gang_name = capitalizeWord(obj.getOrDefault("gang_name", ""));
        String gang_number = obj.getOrDefault("gang_number", "");

        String gang = (isNotNull(gang_name) ? gang_name : "") + " " + (isNotNull(gang_number)? gang_number:"");

        String block = capitalizeWord(obj.getOrDefault("block", ""));
        String house_number = obj.getOrDefault("house_number", "");
        String rt = obj.getOrDefault("rt", "");
        String rw = obj.getOrDefault("rw", "");

        String street_part = ((isNotNull(jalan)?jalan:"") + " " + (isNotNull(gang)?gang:"")).trim();
        String block_part = isNotNull(block)? "Blok "+  block : "";
        String house_number_part = isNotNull(house_number) ? "No. " +house_number : "" ;

        String street_block_house_com = street_part;
        if (isNotNull(block_part))
            street_block_house_com += " " + block_part;
        if (isNotNull(house_number_part))
            street_block_house_com += " " + house_number_part;
        street_block_house_com = street_block_house_com.trim();

        String rt_rw = "";

        if (!"".equals(rt)) {
            rt_rw = "RT." + rt;
            if (!"".equals(rw))
                rt_rw += "/RW." + rw;
        } else if (!"".equals(rw)) {
            rt_rw += "/RW." + rw;
        }

        String admin_division_1 = capitalizeWord(obj.getOrDefault("admin_division_1", ""));
        String zipcode = obj.getOrDefault("zipcode", "");

        if (isNotNull(zipcode))
            admin_division_1 += " " + zipcode;

        String admin_division_2 = capitalizeWord(obj.getOrDefault("admin_division_2", ""));
        String admin_division_3 = capitalizeWord(obj.getOrDefault("admin_division_3", ""));
        String admin_division_4 = capitalizeWord(obj.getOrDefault("admin_division_4", ""));
        String admin_division_5 = capitalizeWord(obj.getOrDefault("admin_division_5", ""));

        String country = "Indonesia";

        List<String> partial_fmt_components = new ArrayList<>();

        if (isNotNull(poi_name))
            partial_fmt_components.add(poi_name);

        partial_fmt_components.add(street_block_house_com);
        partial_fmt_components.add(rt_rw);
        partial_fmt_components.add(admin_division_5);
        partial_fmt_components.add(admin_division_4);
        partial_fmt_components = partial_fmt_components.stream().filter(filterUtils::isNotNull).collect(Collectors.toList());

        String partial_fmt = String.join(", ", partial_fmt_components).trim();

        partial_fmt_components.add(admin_division_3);
        partial_fmt_components.add(admin_division_2);
        partial_fmt_components.add(admin_division_1);
        partial_fmt_components.add(country);
        partial_fmt_components = partial_fmt_components.stream().filter(filterUtils::isNotNull).collect(Collectors.toList());

        String fmt = String.join(", ", partial_fmt_components).trim();
        return new Tuple2<>(fmt, partial_fmt);
    }

}
