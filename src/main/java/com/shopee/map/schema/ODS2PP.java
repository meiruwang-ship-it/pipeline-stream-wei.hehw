package com.shopee.map.schema;

import com.shopee.map.standardization.InputMessage;

import java.util.Map;

public interface ODS2PP{
    Map<String,String> ods_extract(InputMessage inputMessage);

}
