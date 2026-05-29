package com.shopee.map.schema;

import lombok.*;

import java.util.ArrayList;

@Data
@AllArgsConstructor
@Getter
@Setter
@NoArgsConstructor
public class StandardSchema {
    private String pp_id;
    private String index_id;
    private String other_index_id;
    private String source;
    private String message_type;
    private ArrayList<String> other_index_ids;
}
