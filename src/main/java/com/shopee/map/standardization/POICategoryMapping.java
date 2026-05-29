package com.shopee.map.standardization;

import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.lang.reflect.Type;
import java.util.LinkedList;
import java.util.List;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class POICategoryMapping {
    List<NormalEntry> NormalEntryList;


    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    public static class NormalEntry {
        String code;
        String name;
        int level;
        List<NormalEntry> details;
        List<String> keywords;
    }

    public static List<NormalEntry> POICategoryMappingNew() {
        String temp = "[\n" +
                "   {\n" +
                "     \"code\": \"40\",\n" +
                "     \"name\": \"Business-level\",\n" +
                "     \"level\": 1,\n" +
                "     \"details\": [\n" +
                "        {\n" +
                "           \"code\": \"03\",\n" +
                "           \"name\": \"Financial services\",\n" +
                "           \"level\": 2,\n" +
                "           \"details\": [\n" +
                "              {\n" +
                "                 \"code\": \"002\",\n" +
                "                 \"name\": \"Bank\",\n" +
                "                 \"level\": 3,\n" +
                "                 \"details\": [\n" +
                "                    {\n" +
                "                       \"code\": \"001\",\n" +
                "                       \"name\": \"Islamic banks\",\n" +
                "                       \"level\": 4,\n" +
                "                       \"keywords\": [\n" +
                "                          \"bri syariah\",\n" +
                "                          \"bni syariah\",\n" +
                "                          \"mandiri syariah\",\n" +
                "                          \"syariah\",\n" +
                "                          \"bank syariah\"\n" +
                "                       ]\n" +
                "                    },\n" +
                "                    {\n" +
                "                       \"code\": \"002\",\n" +
                "                       \"name\": \"State banks\",\n" +
                "                       \"level\": 4,\n" +
                "                       \"keywords\": [\n" +
                "                          \"bri\",\n" +
                "                          \"bank bri\",\n" +
                "                          \"bni\",\n" +
                "                          \"bank bni\",\n" +
                "                          \"mandiri\",\n" +
                "                          \"bank mandiri\",\n" +
                "                          \"btn\",\n" +
                "                          \"bank btn\"\n" +
                "                       ]\n" +
                "                    },\n" +
                "                    {\n" +
                "                       \"code\": \"003\",\n" +
                "                       \"name\": \"Private banks\",\n" +
                "                       \"level\": 4,\n" +
                "                       \"keywords\": [\n" +
                "                          \"bca\",\n" +
                "                          \"bank bca\",\n" +
                "                          \"btpn\",\n" +
                "                          \"bank btpn\",\n" +
                "                          \"cimb niaga\",\n" +
                "                          \"bank mega\",\n" +
                "                          \"bank permata\"\n" +
                "                       ]\n" +
                "                    },\n" +
                "                    {\n" +
                "                       \"code\": \"004\",\n" +
                "                       \"name\": \"Foreign banks\",\n" +
                "                       \"level\": 4,\n" +
                "                       \"keywords\": [\n" +
                "                          \"bank uob'\",\n" +
                "                          \"standard chartered\",\n" +
                "                          \"citibank\",\n" +
                "                          \"MUFG bank\",\n" +
                "                          \"Bank of china\",\n" +
                "                          \"bank OCBC\",\n" +
                "                          \"bank DBS\",\n" +
                "                          \"bank of america\"\n" +
                "                       ]\n" +
                "                    },\n" +
                "                    {\n" +
                "                       \"code\": \"005\",\n" +
                "                       \"name\": \"Regional banks\",\n" +
                "                       \"level\": 4,\n" +
                "                       \"keywords\": [\n" +
                "                          \"Bank BPD Bali\",\n" +
                "                          \"Bank BPD DIY\",\n" +
                "                          \"Bank Banten\",\n" +
                "                          \"Bank Bengkulu\",\n" +
                "                          \"Bank BJB\",\n" +
                "                          \"Bank DKI\",\n" +
                "                          \"Bank Jambi\",\n" +
                "                          \"Bank Jateng\",\n" +
                "                          \"Bank Jatim\",\n" +
                "                          \"Bank Kalbar\",\n" +
                "                          \"Bank Kalsel\",\n" +
                "                          \"Bank Kalteng\",\n" +
                "                          \"Bank Kaltimtara\",\n" +
                "                          \"Bank Lampung\",\n" +
                "                          \"Bank Maluku Malut\",\n" +
                "                          \"Bank Nagari\",\n" +
                "                          \"Bank NTT\",\n" +
                "                          \"Bank Papua\",\n" +
                "                          \"Bank Riau Kepri\",\n" +
                "                          \"Bank Sulselbar\",\n" +
                "                          \"Bank Sulteng\",\n" +
                "                          \"Bank Sultra\",\n" +
                "                          \"Bank BSG\",\n" +
                "                          \"Bank Sumsel Babel\",\n" +
                "                          \"Bank Sumut\"\n" +
                "                       ]\n" +
                "                    },\n" +
                "                    {\n" +
                "                       \"code\": \"006\",\n" +
                "                       \"name\": \"Other banks\",\n" +
                "                       \"level\": 4,\n" +
                "                       \"keywords\": [\n" +
                "                          \"bank\"\n" +
                "                       ]\n" +
                "                    }\n" +
                "                 ]\n" +
                "              }\n" +
                "           ]\n" +
                "        },\n" +
                "        {\n" +
                "           \"code\": \"07\",\n" +
                "           \"name\": \"Consumer goods\",\n" +
                "           \"level\": 2,\n" +
                "           \"details\": [\n" +
                "              {\n" +
                "                 \"code\": \"002\",\n" +
                "                 \"name\": \"Grocery\",\n" +
                "                 \"level\": 3,\n" +
                "                 \"details\": [\n" +
                "                    {\n" +
                "                       \"code\": \"001\",\n" +
                "                       \"name\": \"Convenience store\",\n" +
                "                       \"level\": 4,\n" +
                "                       \"keywords\": [\n" +
                "                          \"Indomaret\",\n" +
                "                          \"Alfamart\",\n" +
                "                          \"Alfa Express\",\n" +
                "                          \"Circle K\",\n" +
                "                          \"Family Mart\",\n" +
                "                          \"Lawson\",\n" +
                "                          \"7-Eleven\",\n" +
                "                          \"mini mart\"\n" +
                "                       ]\n" +
                "                    },\n" +
                "                    {\n" +
                "                       \"code\": \"002\",\n" +
                "                       \"name\": \"Supermarket\",\n" +
                "                       \"level\": 4,\n" +
                "                       \"keywords\": [\n" +
                "                          \"Alfa midi\",\n" +
                "                          \"Farmers Market\",\n" +
                "                          \"Transmart\",\n" +
                "                          \"Carrefour\",\n" +
                "                          \"The Foodhall\",\n" +
                "                          \"Foodmart\",\n" +
                "                          \"Indogrosir\",\n" +
                "                          \"Kem Chicks\",\n" +
                "                          \"Lotte Mart\",\n" +
                "                          \"Superindo\",\n" +
                "                          \"Total Buah Segar\",\n" +
                "                          \"Ranch Market\",\n" +
                "                          \"Papaya Fresh Gallery\",\n" +
                "                          \"Prima Freshmart\",\n" +
                "                          \"Hypermarket\",\n" +
                "                          \"Hypermart\",\n" +
                "                          \"supermart\"\n" +
                "                       ]\n" +
                "                    }\n" +
                "                 ]\n" +
                "              }\n" +
                "           ]\n" +
                "        }\n" +
                "     ]\n" +
                "  },\n" +
                "  {\n" +
                "     \"code\": \"30\",\n" +
                "     \"name\": \"\",\n" +
                "     \"level\": 1,\n" +
                "     \"details\": [\n" +
                "        {\n" +
                "           \"code\": \"03\",\n" +
                "           \"name\": \"Healthcare\",\n" +
                "           \"level\": 2,\n" +
                "           \"details\": [\n" +
                "              {\n" +
                "                 \"code\": \"001\",\n" +
                "                 \"name\": \"Hospital\",\n" +
                "                 \"level\": 3,\n" +
                "                 \"details\": [\n" +
                "                    {\n" +
                "                       \"code\": \"001\",\n" +
                "                       \"name\": \"Government hospital\",\n" +
                "                       \"level\": 4,\n" +
                "                       \"keywords\": [\n" +
                "                          \"RSUD Sibuhuan\",\n" +
                "                          \"RSUD TUAN RONDAHAIM\",\n" +
                "                          \"RSUD TAPAN\",\n" +
                "                          \"RSUD Teluk Kuantan\",\n" +
                "                          \"RSU Noongan\",\n" +
                "                          \"RSUD Tengku Sulung\",\n" +
                "                          \"RSUD KABUPATEN KEPULAUAN MERANTI\",\n" +
                "                          \"RSUD Nurdin Hamzah\",\n" +
                "                          \"RSUD Talang Ubi\",\n" +
                "                          \"RSU Lahat\",\n" +
                "                          \"RSUD Lagita\",\n" +
                "                          \"RSUD Kaur\",\n" +
                "                          \"RSUD Lebong\",\n" +
                "                          \"RSU May Jen HM Ryacudu\",\n" +
                "                          \"RSUD Mesuji\",\n" +
                "                          \"RSUD Natuna\",\n" +
                "                          \"RSUD Dabo\",\n" +
                "                          \"RSUD Encik Mariyam\",\n" +
                "                          \"RSUD PAMEUNGPEUK KAB. GARUT\",\n" +
                "                          \"RSUD Ngimbang\",\n" +
                "                          \"RSUD Awet Muda Narmada\",\n" +
                "                          \"RS Penyangga Perbatasan Betun\",\n" +
                "                          \"RSU Bajawa\",\n" +
                "                          \"RSU Sambas\",\n" +
                "                          \"RSU Pemangkat\",\n" +
                "                          \"RSU Dr Rubini Mempawah\",\n" +
                "                          \"RSUD Kab.Sekadau\",\n" +
                "                          \"RUMAH SAKIT UMUM DAERAH SULTAN MUHAMMAD JAMALUDIN 1\",\n" +
                "                          \"RSUD Kuala Pembuang\",\n" +
                "                          \"RSUD MAS AMSYAR KASONGAN\",\n" +
                "                          \"RSUD Kotabaru\",\n" +
                "                          \"RSUD H Damanhuri Barabai\",\n" +
                "                          \"RSUD Malinau\",\n" +
                "                          \"rumah sakit gerbang sehat mahulu\",\n" +
                "                          \"RSUD TRIKORA SALAKAN\",\n" +
                "                          \"RSUD Poso\",\n" +
                "                          \"RSUD RAJA TOMBOLOTUTU\",\n" +
                "                          \"RSUD Kab.Konawe Utara\",\n" +
                "                          \"RSUD Kab.Seram Bagian Timur\",\n" +
                "                          \"RSUD Besuki Situbondo\",\n" +
                "                          \"RS PRATAMA GEMA SANTI NUSA PENIDA\",\n" +
                "                          \"RS PRATAMA GIRI EMAS\",\n" +
                "                          \"RS BERGERAK SUMBA TENGAH\",\n" +
                "                          \"RSU Lubuk Basung\",\n" +
                "                          \"rsud\",\n" +
                "                          \"rsup\",\n" +
                "                          \"rs umum daerah\",\n" +
                "                          \"rs umum pusat\"\n" +
                "                       ]\n" +
                "                    },\n" +
                "                    {\n" +
                "                       \"code\": \"002\",\n" +
                "                       \"name\": \"Private general hospital\",\n" +
                "                       \"level\": 4,\n" +
                "                       \"keywords\": [\n" +
                "                          \"rs siloam\",\n" +
                "                          \"rs mitra\",\n" +
                "                          \"rs ciputra\",\n" +
                "                          \"rs pelni\",\n" +
                "                          \"rsu bunda\",\n" +
                "                          \"rs atma jaya\",\n" +
                "                          \"rs pondok indah\",\n" +
                "                          \"rsu jakarta medistra\",\n" +
                "                          \"rs abdi waluyo\",\n" +
                "                          \"rs bhakti mulia\",\n" +
                "                          \"rs pluit\",\n" +
                "                          \"rs pusat pertamina\",\n" +
                "                          \"rs husada\"\n" +
                "                       ]\n" +
                "                    },\n" +
                "                    {\n" +
                "                       \"code\": \"003\",\n" +
                "                       \"name\": \"Private specialist hospital\",\n" +
                "                       \"level\": 4,\n" +
                "                       \"keywords\": [\n" +
                "                          \"rs khusus\",\n" +
                "                          \"rsk\",\n" +
                "                          \"rsia\",\n" +
                "                          \"rs mata\",\n" +
                "                          \"rs jantung\"\n" +
                "                       ]\n" +
                "                    },\n" +
                "                    {\n" +
                "                       \"code\": \"004\",\n" +
                "                       \"name\": \"Other hospital\",\n" +
                "                       \"level\": 4,\n" +
                "                       \"keywords\": [\n" +
                "                          \"rs\"\n" +
                "                       ]\n" +
                "                    }\n" +
                "                 ]\n" +
                "              },\n" +
                "              {\n" +
                "                 \"code\": \"006\",\n" +
                "                 \"name\": \"Pharmacy\",\n" +
                "                 \"level\": 3,\n" +
                "                 \"details\": [\n" +
                "                    {\n" +
                "                       \"code\": \"001\",\n" +
                "                       \"name\": \"Pharmacy\",\n" +
                "                       \"level\": 4,\n" +
                "                       \"keywords\": [\n" +
                "                          \"apotek\",\n" +
                "                          \"apotik\",\n" +
                "                          \"toko obat\"\n" +
                "                       ]\n" +
                "                    }\n" +
                "                 ]\n" +
                "              }\n" +
                "           ]\n" +
                "        },\n" +
                "        {\n" +
                "           \"code\": \"06\",\n" +
                "           \"name\": \"Places of worship\",\n" +
                "           \"level\": 2,\n" +
                "           \"details\": [\n" +
                "              {\n" +
                "                 \"code\": \"001\",\n" +
                "                 \"name\": \"Mosque\",\n" +
                "                 \"level\": 3,\n" +
                "                 \"details\": [\n" +
                "                    {\n" +
                "                       \"code\": \"001\",\n" +
                "                       \"name\": \"Mosque\",\n" +
                "                       \"level\": 4,\n" +
                "                       \"keywords\": [\n" +
                "                          \"mesjid\",\n" +
                "                          \"masjid\"\n" +
                "                       ]\n" +
                "                    }\n" +
                "                 ]\n" +
                "              }\n" +
                "           ]\n" +
                "        },\n" +
                "        {\n" +
                "           \"code\": \"13\",\n" +
                "           \"name\": \"Commercial\",\n" +
                "           \"level\": 2,\n" +
                "           \"details\": [\n" +
                "              {\n" +
                "                 \"code\": \"001\",\n" +
                "                 \"name\": \"Shopping mall\",\n" +
                "                 \"level\": 3,\n" +
                "                 \"details\": [\n" +
                "                    {\n" +
                "                       \"code\": \"001\",\n" +
                "                       \"name\": \"Shopping mall\",\n" +
                "                       \"level\": 4,\n" +
                "                       \"keywords\": [\n" +
                "                          \"mall\",\n" +
                "                          \"mal\"\n" +
                "                       ]\n" +
                "                    }\n" +
                "                 ]\n" +
                "              }\n" +
                "           ]\n" +
                "        }\n" +
                "     ]\n" +
                "  }\n" +
                "]";

        TypeToken typeToken = new TypeToken<List<NormalEntry>>() {};
        Type type = typeToken.getType();

        Gson gson = new Gson();
        List<NormalEntry> mapping = gson.fromJson(temp, type);

//        System.out.println("mapping" + mapping);
//        String json = gson.toJson(mapping);
//        System.out.println("mapping json:" + json);

        return mapping;
    }

}



