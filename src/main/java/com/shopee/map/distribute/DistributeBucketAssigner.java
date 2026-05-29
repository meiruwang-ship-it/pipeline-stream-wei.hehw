package com.shopee.map.distribute;

import com.shopee.map.schema.DistributeSchema;
import org.apache.flink.core.io.SimpleVersionedSerializer;
import org.apache.flink.streaming.api.functions.sink.filesystem.BucketAssigner;
import org.apache.flink.streaming.api.functions.sink.filesystem.bucketassigners.SimpleVersionedStringSerializer;

import java.text.SimpleDateFormat;
import java.util.Date;

public class DistributeBucketAssigner implements BucketAssigner<DistributeSchema, String> {
    private final Integer minuteInterval;

    public DistributeBucketAssigner(Integer minuteInterval){
        this.minuteInterval = minuteInterval;
    }


    @Override
    public String getBucketId(DistributeSchema distributeSchema, Context context) {
        // 根据真实时间来切分
        Date dateInfo = new Date();
        SimpleDateFormat dateFormat = new SimpleDateFormat("yyyy-MM-dd");
        SimpleDateFormat hourFormat = new SimpleDateFormat("HH");
        SimpleDateFormat minuteFormat = new SimpleDateFormat("mm");
        String date = dateFormat.format(dateInfo);
        String hour = hourFormat.format(dateInfo);
        int minuteSlice = Integer.parseInt(minuteFormat.format(dateInfo)) / this.minuteInterval;

        String region = distributeSchema.getRegion();


        return "grass_date="+date+"/"+"hour="+hour+"/"+"region="+region+"/";
    }

    @Override
    public SimpleVersionedSerializer<String> getSerializer() {

        return SimpleVersionedStringSerializer.INSTANCE;
    }
}
