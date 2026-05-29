package com.shopee.map.utils;

import com.shopee.map.schema.Region;
import org.hashids.Hashids;

import java.security.SecureRandom;

public class GenerateID {
    private static final SecureRandom random = new SecureRandom();
    private static final String[] randomRegion = {"0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "a", "b", "c", "d", "e", "f"};
    public static String generateIndexId(String region) {
        Hashids hashids = new Hashids(region);
        return randomRegion[random.nextInt(16)] +
                randomRegion[random.nextInt(16)] + region +
                hashids.encode(random.nextInt(100000000), System.currentTimeMillis() - 1667232000000L);
    }

    public static String generateIndexId(String region,String base) {
        // 父子poi零件专用，增加source尾缀，方便识别父子poi零件数据
        Hashids hashids = new Hashids(region);
        if (base.equals(AccessUtil.ParentChild)){
            return randomRegion[random.nextInt(16)] +
                    randomRegion[random.nextInt(16)] + region +
                    hashids.encode(random.nextInt(100000000), System.currentTimeMillis() - 1667232000000L)+base;

        }
        // PH风控转用，base为原始order_id
        if (region.equals(Region.PH_RISK)){
            return randomRegion[random.nextInt(16)] +
                    randomRegion[random.nextInt(16)] + region +
                    base;
        }

        // TH/ID风控专用，base为unique_id,直接使用unique_id
        return base;

    }

    public static void main(String[] args) {
        String index_id = generateIndexId("ID");
        System.out.println(index_id);
        System.out.println(index_id.length());
    }
}
