package com.shopee.map.fusion;

import com.shopee.map.utils.GsonUtil;
import org.junit.jupiter.api.Test;

import java.util.Date;

import static org.junit.jupiter.api.Assertions.*;

public class FusionConfigTest {

    public static void main(String[] args) throws Exception {
        FusionConfig fusionConfig = new FusionConfig(true);
        fusionConfig.fusionConfig.list(System.out);
        System.out.println(GsonUtil.BeanToJson(fusionConfig.fusionConfig));
    }

}