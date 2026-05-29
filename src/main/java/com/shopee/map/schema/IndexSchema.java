package com.shopee.map.schema;


import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
@Data
@AllArgsConstructor
@NoArgsConstructor
@ToString(callSuper = true)
public class IndexSchema extends InfoSchema {
    String index_id;
    public String getId(){
        return index_id;
    }
    public String getArea(String area, String lang_code) {
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getArea_info().get(area).get(lang_code).getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }

    public String getRouting() {
        String region = this.getRegion();
        String routing = "";
        if (Region.ID.equals(region)) {
            routing = this.getAdmin3();
        } else if (Region.TH.equals(region)) {
            routing = this.getAdmin2();
        } else if (Region.VN.equals(region)) {
            routing = this.getAdmin2();
        } else if (Region.PH.equals(region) ) {
            routing = this.getAdmin3();
        } else if (Region.PH_RISK.equals(region)){
            routing = this.getAdmin4();
        } else if (Region.MY.equals(region)){
            routing = this.getAdmin2();
        } else if (Region.BR.equals(region)){
            routing = this.getAdmin2();
        } else if (Region.TW.equals(region)){
            routing = this.getAdmin2();
        } else if (Region.SG.equals(region)){
            routing = Region.SG;
        }
        return routing;
    }


    public String getAreaNumber(String area, String lang_code) {
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getArea_info().get(area).get(lang_code).getArea_number();
        }catch (Exception e){
            return result;
        }
        return result;
    }

    public String getStreetValue(String street,String lang_code){
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getStreet_info().get(street).get(lang_code).getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getStreetName(String street,String lang_code){
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getStreet_info().get(street).get(lang_code).getStreet_name();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getStreetNumber(String street,String lang_code){
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getStreet_info().get(street).get(lang_code).getStreet_number();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getFormattedAddress(String lang_code){
        String result = null;
        try{
            result = this.getAddress_info().getFormatted_address().get(lang_code);
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getPartialFormattedAddress(String lang_code){
        String result = null;
        try{
            result = this.getAddress_info().getPartial_formatted_address().get(lang_code);
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getPoiName(String lang_code){
        String result = null;
        try{
            result = this.getPoi_info().getName_info().getName().get(lang_code);
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getRawAddress(){
        String result = null;
        try{
            result = ((AddressInfo.Value)(this.getAddress_info().getRaw_address().toArray()[0])).getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }

    public String getRegion(){
        return this.getAdmin_info().getAdmin_division().getRegion();
    }


    public String getZipcode() {
        String result = null;
        try{
            result = this.getAdmin_info().getZipcode().get(0);
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getHouseNumber() {
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getHouse_number();
        }catch (Exception e){
            return result;
        }
        return result;
    }

    public String getBuildingNumber() {
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getBuilding_number();
        }catch (Exception e){
            return result;
        }
        return result;
    }


    public String getFloorNumber() {
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getFloor_number();
        }catch (Exception e){
            return result;
        }
        return result;
    }


    public String getRoomNumber() {
        String result = null;
        try{
            result = this.getAddress_info().getAddress_component().getRoom_number();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getAdmin1(){
        String result = null;
        try{
            result = this.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getAdmin2(){
        String result = null;
        try{
            result = this.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getAdmin3(){
        String result = null;
        try{
            result = this.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getAdmin4(){
        String result = null;
        try{
            result = this.getAdmin_info().getAdmin_division().getAdmin_division_4().getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }
    public String getAdmin5(){
        String result = null;
        try{
            result = this.getAdmin_info().getAdmin_division().getAdmin_division_5().getValue();
        }catch (Exception e){
            return result;
        }
        return result;
    }

    public String getCompletenessType() {
        String completenessType = null;
        try {
            completenessType = this.getExtra_info().get("completeness_type");
        }
        catch (Exception e){
            return completenessType;
        }
        return completenessType;
    }
}
