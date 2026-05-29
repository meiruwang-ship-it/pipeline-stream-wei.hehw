package com.shopee.map.dashboard;

import com.shopee.map.schema.StatisticSchema;
import org.apache.flink.api.common.functions.AggregateFunction;

import java.util.Map;

import static com.shopee.map.dashboard.EmptyUtils.isNotNull;


/**
 * @Description
 * @Author wei.hehw
 * @Date 2022/12/28 11:24
 */
public class StandardCoverAggregateFunction implements AggregateFunction<StatisticSchema.StandardSchema, StatisticSchema.StandardCoverSchema, StatisticSchema.StandardCoverSchema> {

    @Override
    public StatisticSchema.StandardCoverSchema createAccumulator() {
        return new StatisticSchema.StandardCoverSchema();
    }

    @Override
    public StatisticSchema.StandardCoverSchema add(StatisticSchema.StandardSchema standardSchema, StatisticSchema.StandardCoverSchema standardCoverSchema) {
        // 来一条数据总数+1
        Map<String, Long> map = standardCoverSchema.getFieldMap();
        //如果有这个key，就返回这个key 的值；如果没有这个key，就初始化一个
        map.put("total", map.getOrDefault("total", 0L) + 1);
        map.put("lat_lng", map.getOrDefault("lat_lng", 0L) + 1);
        if (null != standardSchema.getPpSchema()) {
            if(null != standardSchema.getPpSchema().getAdmin_info()) {
                if(null != standardSchema.getPpSchema().getAdmin_info().getAdmin_division()) {
                    if(null != standardSchema.getPpSchema().getAdmin_info().getAdmin_division().getAdmin_division_1()
                            && isNotNull(standardSchema.getPpSchema().getAdmin_info().getAdmin_division().getAdmin_division_1().getValue())) {
                        map.put("admin_division_1", map.getOrDefault("admin_division_1", 0L) + 1);
                    }
                    if(null != standardSchema.getPpSchema().getAdmin_info().getAdmin_division().getAdmin_division_2()
                            && isNotNull(standardSchema.getPpSchema().getAdmin_info().getAdmin_division().getAdmin_division_2().getValue())) {
                        map.put("admin_division_2", map.getOrDefault("admin_division_2", 0L) + 1);
                    }
                    if(null != standardSchema.getPpSchema().getAdmin_info().getAdmin_division().getAdmin_division_3()
                            && isNotNull(standardSchema.getPpSchema().getAdmin_info().getAdmin_division().getAdmin_division_3().getValue())) {
                        map.put("admin_division_3", map.getOrDefault("admin_division_3", 0L) + 1);
                    }
                    if(null != standardSchema.getPpSchema().getAdmin_info().getAdmin_division().getAdmin_division_4()
                            && isNotNull(standardSchema.getPpSchema().getAdmin_info().getAdmin_division().getAdmin_division_4().getValue())) {
                        map.put("admin_division_4", map.getOrDefault("admin_division_4", 0L) + 1);
                    }
                    if(isNotNull(standardSchema.getPpSchema().getAdmin_info().getAdmin_division().getRegion())){
                        map.put("region", map.getOrDefault("region", 0L) + 1);
                    }
                }
                if(isNotNull(standardSchema.getPpSchema().getAdmin_info().getZipcode())){
                    map.put("zipcode", map.getOrDefault("zipcode", 0L) + 1);
                }
            }

            if (null != standardSchema.getPpSchema().getAddress_info()) {
                if(isNotNull(standardSchema.getPpSchema().getAddress_info().getAlias_formatted_address())){
                    map.put("alias_formatted_address", map.getOrDefault("alias_formatted_address", 0L) + 1);
                }
                if(null != standardSchema.getPpSchema().getAddress_info().getAddress_component()) {
                    if(isNotNull(standardSchema.getPpSchema().getAddress_info().getAddress_component().getArea_info())){
                        map.put("area_1", map.getOrDefault("area_1", 0L) + 1);
                    }
                    if(isNotNull(standardSchema.getPpSchema().getAddress_info().getAddress_component().getHouse_number())){
                        map.put("house_number", map.getOrDefault("house_number", 0L) + 1);
                    }
                    if(isNotNull(standardSchema.getPpSchema().getAddress_info().getAddress_component().getRoom_number())){
                        map.put("room_number", map.getOrDefault("room_number", 0L) + 1);
                    }
                    if(isNotNull(standardSchema.getPpSchema().getAddress_info().getAddress_component().getStreet_info())){
                        map.put("street_1", map.getOrDefault("street_1", 0L) + 1);
                    }
                    if(isNotNull(standardSchema.getPpSchema().getAddress_info().getAddress_component().getStreet_info())){
                        map.put("street_2", map.getOrDefault("street_2", 0L) + 1);
                    }
                    if(isNotNull(standardSchema.getPpSchema().getAddress_info().getAddress_component().getStreet_info())){
                        map.put("street_3", map.getOrDefault("street_3", 0L) + 1);
                    }
                    if(isNotNull(standardSchema.getPpSchema().getAddress_info().getAddress_component().getStreet_info())){
                        map.put("street_4", map.getOrDefault("street_4", 0L) + 1);
                    }
                }
                if(isNotNull(standardSchema.getPpSchema().getAddress_info().getFormatted_address())){
                    map.put("formatted_address", map.getOrDefault("formatted_address", 0L) + 1);
                }
                if(isNotNull(standardSchema.getPpSchema().getAddress_info().getPartial_formatted_address())){
                    map.put("partial_formatted_address", map.getOrDefault("partial_formatted_address", 0L) + 1);
                }
                if(isNotNull(standardSchema.getPpSchema().getAddress_info().getRaw_address())){
                    map.put("raw_address", map.getOrDefault("raw_address", 0L) + 1);
                }
            }

            if (null != standardSchema.getPpSchema().getLocation_info()) {
                if(isNotNull(standardSchema.getPpSchema().getLocation_info().getGeometry())){
                    map.put("geometry", map.getOrDefault("geometry", 0L) + 1);
                }
            }
            if (null != standardSchema.getPpSchema().getPoi_info().getName_info()) {
                if(isNotNull(standardSchema.getPpSchema().getPoi_info().getName_info().getName())){
                    map.put("poi_name", map.getOrDefault("poi_name", 0L) + 1);
                }
            }
        }

        //map.put("longitude", map.getOrDefault("longitude", 0L) + 1);

        return standardCoverSchema;
    }

    @Override
    public StatisticSchema.StandardCoverSchema getResult(StatisticSchema.StandardCoverSchema standardCoverSchema) {
        return standardCoverSchema;
    }

    @Override
    public StatisticSchema.StandardCoverSchema merge(StatisticSchema.StandardCoverSchema standardCoverSchema, StatisticSchema.StandardCoverSchema acc1) {
        StatisticSchema.StandardCoverSchema result = new StatisticSchema.StandardCoverSchema();
        Map<String, Long> re1 = standardCoverSchema.getFieldMap();
        Map<String, Long> re2 = acc1.getFieldMap();
        re1.forEach((key1, value1) -> {
            re2.merge(key1, value1, Long::sum);
        });
        result.setFieldMap(re2);
        return result;
    }
}
