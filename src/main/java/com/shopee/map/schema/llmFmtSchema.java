package com.shopee.map.schema;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@AllArgsConstructor
@NoArgsConstructor
public class llmFmtSchema {
    String language_detection;
    String original_address;
    String poi;
    String zipcode;
    String fmtaddress;
    String PartialFmt;
    String extended_information;

    public String getFmtaddress() {
        return fmtaddress;
    }

    public String getPartialFmt() {
        return PartialFmt;
    }
}
