package com.shopee.map.standardization;

import com.shopee.map.schema.Region;
import com.shopee.map.utils.GsonUtil;

import java.io.*;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2025/4/2 15:57
 */
public class test {
    public static void main(String[] args) throws Exception {
//        String raw_address = "Komplek Taman Bumi Prima Blok P 13, Jalan Pesantren Blok P-13, Cibabat, Cimahi Utara";
//        String ad1 = "JAWA BARAT";
//        String ad2 = "KOTA CIMAHI";
//        String ad3 = "CIMAHI UTARA";
//
//
//        NerSchema.NerInput nerInput = new NerSchema.NerInput("my", raw_address, new NerSchema.ExistingEntities(ad1,ad2,ad3));
//        System.out.println(GsonUtil.BeanToJson(nerInput));
//        NerSchema.NewNerOutput ner = NerUtil.Ner(nerInput, Region.MY);
//        System.out.println(ner.err_msg);
//        String res = GsonUtil.BeanToJson(ner);
//        System.out.println(res);

        String inputFile = "src/main/java/com/shopee/map/standardization/input.csv";
        String outputFile = "src/main/java/com/shopee/map/standardization/output.csv";

        try {
            FileReader fileReader = new FileReader(inputFile);
            BufferedReader bufferedReader = new BufferedReader(fileReader);

            FileWriter fileWriter = new FileWriter(outputFile);
            BufferedWriter bufferedWriter = new BufferedWriter(fileWriter);

            String line;
            while ((line = bufferedReader.readLine()) != null) {
                String[] columns = line.split(",");
                NerSchema.NerInput nerInput = new NerSchema.NerInput("sg", columns[0], new NerSchema.ExistingEntities(columns[1],columns[2],columns[3]));
                System.out.println(GsonUtil.BeanToJson(nerInput));
                NerSchema.NewNerOutput ner = NerUtil.Ner(nerInput, Region.SG);
                String res = GsonUtil.BeanToJson(ner);
                System.out.println(res);

                // Write the NER result to the output file
                bufferedWriter.write(res);
                bufferedWriter.newLine();
            }

            bufferedReader.close();
            bufferedWriter.close();
        } catch (IOException e) {
            e.printStackTrace();
        }
    }
}
