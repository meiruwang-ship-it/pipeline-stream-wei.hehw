package com.shopee.map.schema;

import com.google.gson.Gson;
import com.shopee.map.utils.GsonUtil;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;

import java.util.*;

@Data
@AllArgsConstructor
@NoArgsConstructor
@ToString(callSuper = true)
public class PPSchema extends InfoSchema {
    String pp_id;

    public String GetCountry() {
        return this.getAdmin_info().getAdmin_division().getRegion();
    }

    public String getId(){
        return pp_id;
    }

    public static final Comparator<PPSchema> AddressComparator = new Comparator<PPSchema>() {
        @Override
        public int compare(PPSchema p1, PPSchema p2) {
            if (Integer.parseInt(p1.getExtra_info().get("completeness_type")) !=  Integer.parseInt(p2.getExtra_info().get("completeness_type")))
                return Integer.compare(Integer.parseInt(p1.getExtra_info().get("completeness_type")),Integer.parseInt(p2.getExtra_info().get("completeness_type")));
            if (Double.parseDouble(p1.getExtra_info().get("admin_division_3_confidence")) != Double.parseDouble(p2.getExtra_info().get("admin_division_3_confidence")))
                return Double.compare(Double.parseDouble(p1.getExtra_info().get("admin_division_3_confidence")),Double.parseDouble(p2.getExtra_info().get("admin_division_3_confidence")));
            return Integer.compare(p1.getCommon_info().getConfidence(),p2.getCommon_info().getConfidence());
        }
    };


    public int GetPlaceType() {
        int place_type = 0;
        try {
            place_type = this.getPlace_type();
        } catch (Exception e) {
        }
        return place_type;
    }

    public int GetPlaceType(String region) {
        return GetPlaceType();
    }


    public String GetAdmin1() {
        try {
            String ad4 = this.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
            ad4 = this.nullToEmpty(ad4);
            return ad4;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetAdmin1(String region) {
        return GetAdmin1();
    }

    public String GetAdmin2() {
        try {
            String ad4 = this.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
            ad4 = this.nullToEmpty(ad4);
            return ad4;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetAdmin2(String region) {
        return GetAdmin2();
    }

    public String GetAdmin3() {
        try {
            String ad4 = this.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
            ad4 = this.nullToEmpty(ad4);
            return ad4;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetAdmin3(String region) {
        return GetAdmin3();
    }

    public String GetAdmin4() {
        try {
            String ad4 = this.getAdmin_info().getAdmin_division().getAdmin_division_4().getValue();
            ad4 = this.nullToEmpty(ad4);
            return ad4;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetAdmin4(String region) {
        return GetAdmin4();
    }

    public String GetAdmin5() {
        try {
            String ad4 = this.getAdmin_info().getAdmin_division().getAdmin_division_5().getValue();
            ad4 = this.nullToEmpty(ad4);
            return ad4;
        } catch (Exception e) {
            return "";
        }
    }
    public String GetAdmin5(String region) {
        return GetAdmin5();
    }

    public String GetZipcode() {
        try {
            String ad4 = this.getAdmin_info().getZipcode().get(0);
            ad4 = this.nullToEmpty(ad4);
            return ad4;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetZipcode(String region) {
        return GetZipcode();
    }

    public String GetRW() {
        try {
            String rt = this.getAddress_info().getAddress_component().getArea_info().get("area_1").get("id").getValue();
            rt = this.nullToEmpty(rt);
            return rt;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetRT() {
        try {
            String rt = this.getAddress_info().getAddress_component().getArea_info().get("area_2").get("id").getValue();
            rt = this.nullToEmpty(rt);
            return rt;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetJalanName() {
        try {
            String rt = this.getAddress_info().address_component.street_info.get("street_1").get("id").getStreet_name();
            rt = this.nullToEmpty(rt);
            return rt;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetJalanNum() {
        try {
            String rt = this.getAddress_info().address_component.street_info.get("street_1").get("id").getStreet_number();
            rt = this.nullToEmpty(rt);
            return rt;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetGangName() {
        try {
            String rt = this.getAddress_info().address_component.street_info.get("street_2").get("id").getStreet_name();
            rt = this.nullToEmpty(rt);
            return rt;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetGangNum() {
        try {
            String rt = this.getAddress_info().address_component.street_info.get("street_2").get("id").getStreet_number();
            rt = this.nullToEmpty(rt);
            return rt;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetHouseNum() {
        try {
            String rt = this.getAddress_info().getAddress_component().getHouse_number();
            rt = this.nullToEmpty(rt);
            return rt;
        } catch (Exception e) {
            return "";
        }
    }
    public String GetHouseNum(String region) {
        return GetHouseNum();
    }

    public String GetPartialFormattedAddress() {
        try {
            String addr = this.getAddress_info().getPartial_formatted_address().get("id");
            addr = this.nullToEmpty(addr);
            return addr;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetFormattedAddress() {
        try {
            String addr = this.getAddress_info().getFormatted_address().get("id");
            addr = this.nullToEmpty(addr);
            return addr;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetFormattedAddress(String region) {
        try {
            String r = region.trim().toLowerCase();
            String addr = this.getAddress_info().getFormatted_address().get(r);
            addr = this.nullToEmpty(addr);
            return addr;
        } catch (Exception e) {
            return "";
        }
    }


    public String GetPoiName() {
        try {
            String addr = this.getPoi_info().getName_info().getName().get("id");
            addr = this.nullToEmpty(addr);
            return addr;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetPoiName(String region) {
        try {
            String langcode = Region.getLangCode(region);
            String addr = this.getPoi_info().getName_info().getName().get(langcode);
            addr = this.nullToEmpty(addr);
            return addr;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetBlock() {
        try {
            String rt = this.getAddress_info().getAddress_component().getArea_info().get("area_3").get("id").getValue();
            rt = this.nullToEmpty(rt);
            return rt;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetBuildingNumber() {
        try {
            String rt = this.getAddress_info().getAddress_component().getBuilding_number();
            rt = this.nullToEmpty(rt);
            return rt;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetBlock(String region) {
        try {
            String rt = "";
            String r = region.trim().toLowerCase();
            switch (r) {
                case Region.ID:
                    rt = this.getAddress_info().getAddress_component().getArea_info().get("area_3").get("id").getValue();
                case Region.TH:
                    rt = this.getAddress_info().getAddress_component().getArea_info().get("area_1").get("th").getValue();
            }

            rt = this.nullToEmpty(rt);
            return rt;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetTHFloorNumber() {
        try {
            String rt = this.getAddress_info().getAddress_component().getFloor_number();
            rt = this.nullToEmpty(rt);
            return rt;
        } catch (Exception e) {
            return "";
        }
    }

    public String GetTHRoomNumber() {
        try {
            String rt = this.getAddress_info().getAddress_component().getRoom_number();
            rt = this.nullToEmpty(rt);
            return rt;
        } catch (Exception e) {
            return "";
        }
    }



    public static String getStreet(PPSchema pp) {

        return "Jalan Desa Sumberdadi";
    }


    public String getArea(String area, String lang_code) {
        String result = null;
        try {
            result = this.getAddress_info().getAddress_component().getArea_info().get(area).get(lang_code).getValue();
        } catch (Exception e) {
        }
        result = this.nullToEmpty(result);

        return result;
    }

    public String getAreaNumber(String area, String lang_code) {
        String result = null;
        try {
            result = this.getAddress_info().getAddress_component().getArea_info().get(area).get(lang_code).getArea_number();
        } catch (Exception e) {
        }
        result = this.nullToEmpty(result);

        return result;
    }

    public String getStreetName(String street, String lang_code) {
        String result = null;
        try {
            result = this.getAddress_info().getAddress_component().getStreet_info().get(street).get(lang_code).getStreet_name();
        } catch (Exception e) {

        }
        result = this.nullToEmpty(result);

        return result;
    }

    public String getStreetValue(String street, String lang_code) {
        String result = null;
        try {
            result = this.getAddress_info().getAddress_component().getStreet_info().get(street).get(lang_code).getValue();
        } catch (Exception e) {

        }
        result = this.nullToEmpty(result);

        return result;
    }



    public String getStreetNumber(String street, String lang_code) {
        String result = null;
        try {
            result = this.getAddress_info().getAddress_component().getStreet_info().get(street).get(lang_code).getStreet_number();
        } catch (Exception e) {
        }
        result = this.nullToEmpty(result);

        return result;
    }

    public String getFormattedAddress(String lang_code) {
        String result = null;
        try {
            result = this.getAddress_info().getFormatted_address().get(lang_code.toLowerCase());
        } catch (Exception e) {
        }
        result = this.nullToEmpty(result);

        return result;
    }

    public String getPartialFormattedAddress(String lang_code) {
        String result = null;
        try {
            result = this.getAddress_info().getPartial_formatted_address().get(lang_code.toLowerCase());
        } catch (Exception e) {
        }
        result = this.nullToEmpty(result);
        return result;
    }

    public String getPoiName(String lang_code) {
        String result = null;
        try {
            result = this.getPoi_info().getName_info().getName().get(lang_code);
        } catch (Exception e) {
        }
        result = this.nullToEmpty(result);
        return result;
    }

    public String getZipcode() {
        String result = null;
        try {
            result = this.getAdmin_info().getZipcode().get(0);
        } catch (Exception e) {
        }
        result = this.nullToEmpty(result);

        return result;
    }
    public String getZipcode(String region) {
        return getZipcode();
    }


    public String getHouseNumber() {
        String result = null;
        try {
            result = this.getAddress_info().getAddress_component().getHouse_number();
        } catch (Exception e) {
        }
        result = this.nullToEmpty(result);

        return result;
    }
    public String getHouseNumber(String region) {
        return getHouseNumber();
    }

    public String getRoomNumber(){
        String result = null;
        try {
            result = this.getAddress_info().getAddress_component().getRoom_number();
        }
        catch (Exception ignored){}
        result = nullToEmpty(result);
        return result;
    }

    public String getFloorNumber(){
        String result = null;
        try {
            result = this.getAddress_info().getAddress_component().getFloor_number();
        }
        catch (Exception ignored){}
        result = nullToEmpty(result);
        return result;
    }

    public String getLng() {
        String result = null;
        try {
            result = this.getLocation_info().getCenter().getLon() + "";
        } catch (Exception e) {
        }
        result = this.nullToEmpty(result);

        return result;
    }

    public String getLat() {
        String result = null;
        try {
            result = this.getLocation_info().getCenter().getLat() + "";
        } catch (Exception e) {
        }
        result = this.nullToEmpty(result);

        return result;
    }

    public String getAreaTag(String area, String lang_code) {
        String result = null;
        try {
            result = this.getAddress_info().getAddress_component().getArea_info().get(area).get(lang_code).getTag();
        } catch (Exception e) {
        }
        result = this.nullToEmpty(result);

        return result;
    }

    public String getStreetTag(String street, String lang_code) {
        String result = null;
        try {
            result = this.getAddress_info().getAddress_component().getStreet_info().get(street).get(lang_code).getTag();

        } catch (Exception e) {
        }
        result = this.nullToEmpty(result);

        return result;
    }

    public String getRawAddress() {
        String result = null;
        try {
            result = ((AddressInfo.Value)(this.getAddress_info().getRaw_address().stream().toArray()[0])).getValue();
        } catch (Exception e) {
        }
        result = this.nullToEmpty(result);
        return result;
    }



    /**
     * @param oldPPSchema 从hbase获取的数据
     * @return Boolean
     * @Author wei.hehw
     * @Description 判断pp数据关键字段是否变化
     * @Date 2022/11/23 16:34
     **/
    public Boolean importantColumnEquals(PPSchema oldPPSchema) {
        // 关键字段(poi_info、address_info、place_type、location_info) 是否一致
        if (this.getPoi_info().equals(oldPPSchema.getPoi_info())
                && this.getAddress_info().equals(oldPPSchema.getAddress_info())
                && this.getPlace_type() == oldPPSchema.getPlace_type()
                && this.getLocation_info().equals(oldPPSchema.getLocation_info())) {
            return true;
        } else {
            return false;
        }
    }

    public String nullToEmpty(String s) {
        if (s == null) {
            s = "";
        }
        return s;
    }
}