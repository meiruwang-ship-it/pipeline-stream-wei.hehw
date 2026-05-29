package com.shopee.map.schema;

import com.shopee.map.control.Control;
import lombok.*;

import java.io.Serializable;
import java.util.*;
import java.util.stream.Collectors;

@Data
@Getter
@NoArgsConstructor
public class ControlMQSchema implements Cloneable, Serializable {
    private ControlAggregateSchema ControlAggregateSchema;  // 聚合使用
    private ControlFusionSchema firstControlFusionSchema;  // 融合使用，需要保留的index信息
    private ControlFusionSchema secondControlFusionSchema;  // 融合使用，需要删除的index信息

    private ControlMultiFusionSchema controlMultiFusionSchema; // 多成品merge场景使用，存放待删除的pp_ids、index_ids；

    private ControlAddParentchildRelationSchema controlAddParentchildRelationSchema;


    public ControlMQSchema(ControlAggregateSchema ControlAggregateSchema) {
        this.ControlAggregateSchema = ControlAggregateSchema;
    }

    public ControlMQSchema(ControlFusionSchema firstControlFusionSchema) {
        this.firstControlFusionSchema = firstControlFusionSchema;
    }

    public ControlMQSchema(ControlFusionSchema firstControlFusionSchema, ControlFusionSchema secondControlFusionSchema) {
        this.firstControlFusionSchema = firstControlFusionSchema;
        this.secondControlFusionSchema = secondControlFusionSchema;
    }

    public ControlMQSchema(ControlFusionSchema firstControlFusionSchema,ControlMultiFusionSchema controlMultiFusionSchema){
        this.firstControlFusionSchema = firstControlFusionSchema;
        this.controlMultiFusionSchema = controlMultiFusionSchema;

    }

    public ControlMQSchema(ControlAddParentchildRelationSchema controlAddParentchildRelationSchema) {
        this.controlAddParentchildRelationSchema = controlAddParentchildRelationSchema;
    }

    @Override
    public ControlMQSchema clone() throws CloneNotSupportedException {
        ControlMQSchema clone = (ControlMQSchema) super.clone();
        clone.setControlAggregateSchema(this.getControlAggregateSchema() == null ?null:this.getControlAggregateSchema().clone());
        clone.setFirstControlFusionSchema(this.getFirstControlFusionSchema() == null?null:this.getFirstControlFusionSchema().clone());
        clone.setSecondControlFusionSchema(this.getSecondControlFusionSchema() == null?null:this.getSecondControlFusionSchema().clone());
        return clone;
    }

    @Data
    @Getter
    @Setter
    @AllArgsConstructor

    // 总控with聚合信息交互
    @NoArgsConstructor
    public static class ControlAggregateSchema implements Cloneable,Serializable {
        private String pp_id;
        private List<String> reverse_index_ids;


        @Override
        public ControlMQSchema.ControlAggregateSchema clone() throws CloneNotSupportedException {
            ControlMQSchema.ControlAggregateSchema clone = (ControlMQSchema.ControlAggregateSchema) super.clone();
            if (this.getReverse_index_ids() != null){
                clone.setReverse_index_ids(new ArrayList<>(this.getReverse_index_ids()));
            }
            else clone.setReverse_index_ids(new ArrayList<>());

            return clone;
        }
    }

    @Getter
    @Setter
    @ToString
    @AllArgsConstructor
    // 总控with融合信息交互
    @NoArgsConstructor
    public static class ControlFusionSchema implements Cloneable,Serializable{
        private String index_id;
        private List<String> pp_ids;
        private String del_pp_id;
        private String reverse_pp_id;
        private String add_pp_id;
        /*
        reverse_no_relatioship_pp_id：针对零件解绑->重新自然流设计
        该pp_id从index_id上分拆后不写反关系，发给聚合自然聚。
         */
        private String reverse_no_relatioship_pp_id;

        private OperationType operationType;
        // 存储需要在extra_info中删除或添加的值
        private Map<String,String> label_map;

        public ControlFusionSchema(String index_id){
            this.index_id = index_id;
        }


        public ControlFusionSchema(String index_id,Map<String,String> label_map,OperationType operationType){
            this.index_id = index_id;
            this.operationType = operationType;
            this.label_map = label_map;
        }

        public ControlFusionSchema(String index_id,List<String> pp_ids,String del_pp_id,String reverse_pp_id,String add_pp_id,String reverse_no_relatioship_pp_id){
            this.index_id = index_id;
            this.pp_ids = pp_ids;
            this.del_pp_id = del_pp_id;
            this.reverse_pp_id = reverse_pp_id;
            this.add_pp_id = add_pp_id;
            this.reverse_no_relatioship_pp_id = reverse_no_relatioship_pp_id;
        }

        public ControlFusionSchema(String index_id,List<String> pp_ids,String del_pp_id,String reverse_pp_id,String add_pp_id){
            this.index_id = index_id;
            this.pp_ids = pp_ids;
            this.del_pp_id = del_pp_id;
            this.reverse_pp_id = reverse_pp_id;
            this.add_pp_id = add_pp_id;
        }

        @Override
        public ControlFusionSchema clone() throws CloneNotSupportedException {

            ControlFusionSchema clone = (ControlFusionSchema) super.clone();
            if (this.getPp_ids() != null){
                clone.setPp_ids(new ArrayList<>(this.getPp_ids()));
            }
            else  clone.setPp_ids(new ArrayList<>());
            return clone;

        }
    }

    @AllArgsConstructor
    @NoArgsConstructor
    @Data
    @ToString
    public static class ControlMultiFusionSchema implements Cloneable,Serializable {
        /*
        * 多成品融合场景专用，存储待删除的index_ids与pp_ids
        * */
        private ArrayList<String> index_ids;
        private ArrayList<String> pp_ids;
        private String del_pp_id;
        private String reverse_pp_id;
        private String add_pp_id;

        public ControlMultiFusionSchema(ArrayList<String> index_ids,ArrayList<String> pp_ids){
            this.index_ids = index_ids;
            this.pp_ids = pp_ids;
        }

        @Override
        protected ControlMultiFusionSchema clone() throws CloneNotSupportedException {
            ControlMultiFusionSchema clone = (ControlMultiFusionSchema)super.clone();
            if (this.getIndex_ids() != null){
                clone.setIndex_ids(new ArrayList<>(this.getIndex_ids()));
            }
            else clone.setIndex_ids(new ArrayList<>());
            if (this.getPp_ids() != null){
                clone.setPp_ids(new ArrayList<>(this.getPp_ids()));
            }
            else clone.setPp_ids(new ArrayList<>());
            return clone;
        }
    }

    @Data
    @AllArgsConstructor
    @NoArgsConstructor
    @ToString
    public static class ControlAddParentchildRelationSchema implements Cloneable,Serializable{
        private String index_id;
        private String node_tp;  // parent:标明当前index_id为父点，parentInfo不可为空 or child：标明当前index_id为子点，childInfo不可为空
        private HashMap<String,String> parentInfo;  //存放父点对应的子点信息，key为子点index_id，value为子点的short_name
        private ArrayList<String> childInfo; //存放子点对应的信息，0:父点index_id，1：子点的short_name；

        public ControlAddParentchildRelationSchema(String index_id,String node_tp,HashMap<String,String> parentInfo){
            this.index_id = index_id;
            this.node_tp = node_tp;
            this.parentInfo = parentInfo;
        }

        public ControlAddParentchildRelationSchema(String index_id,String node_tp,ArrayList<String> childInfo){
            this.index_id = index_id;
            this.node_tp = node_tp;
            this.childInfo = childInfo;
        }

        @Override
        protected ControlAddParentchildRelationSchema clone() throws CloneNotSupportedException {
            ControlAddParentchildRelationSchema clone = (ControlAddParentchildRelationSchema) super.clone();
            HashMap<String, String> copyparentInfo = new HashMap<>(this.getParentInfo());
            ArrayList<String> copychildInfo = new ArrayList<>(this.getChildInfo());
            clone.setParentInfo(copyparentInfo);
            clone.setChildInfo(copychildInfo);
            return clone;
        }
    }




}
