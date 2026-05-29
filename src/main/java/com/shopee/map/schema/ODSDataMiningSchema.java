package com.shopee.map.schema;

import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import lombok.*;

import static com.shopee.map.utils.CommonUtil.capitalizeWord;
import java.util.*;

/**
 * @Description
 * @Author wei.hehw
 * @Date 2022/11/16 14:56
 */

public class ODSDataMiningSchema {
//    private String information_id;
//    private Boolean is_deleted;
//    private String poi_info;
//    private String address_info;
//    private String admin_info;
//    private String location_info;
//    private String algorithm_version;
//    private String extra_info;
//    private Integer ctime;
//    private Integer mtime;
//    private Integer place_type;
//    private String is_entity;

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    @EqualsAndHashCode(callSuper = true)
    @ToString(callSuper = true)
    public static class ODSDataMining extends ODSAbstractSource {
        private String information_id;
        private Boolean is_deleted;
        private PoiInfo poi_info;
        private AddressInfo address_info;
        private AdminInfo admin_info;
        private LocationInfo location_info;
        private String algorithm_version;
        private ExtraInfo extra_info;
        private Integer ctime;
        private Integer mtime;
        private Integer place_type;
        private String is_entity;

        @Override
        public String provideRawId() {
            return information_id;
        }

        @Override
        public PPSchema transPP() {

            PPSchema pp = new PPSchema();
            //pp.setPp_id(getInformation_id());
            // is_deleted
            pp.set_deleted(getIs_deleted());
            //place_type
            pp.setPlace_type(getPlace_type());
            //extra_info
            //common_info
            pp.setCommon_info(getDataMiningCommonInfo());
            //poi_info
            pp.setPoi_info(getDataMiningPoiInfo());
            //address_info
            pp.setAddress_info(getDataMiningAddressInfo());
            //admin_info
            pp.setAdmin_info(getDataMiningAdminInfo());
            //location_info
            pp.setLocation_info(getDataMiningLocationInfo());
            if (null != pp.getLocation_info() && null != pp.getLocation_info().getCenter()) {
                pp.getCommon_info().setConfidence(pp.getLocation_info().getCenter().getConfidence());
            }
            return pp;
        }

        private InfoSchema.PoiInfo getDataMiningPoiInfo() {
            InfoSchema.PoiInfo poiInfo = new InfoSchema.PoiInfo();
            poiInfo.setName_info(getDataMiningNameInfo());
            poiInfo.setCategory(getDataMingCategory());
            return poiInfo;
        }

        private InfoSchema.PoiInfo.Category getDataMingCategory() {
            InfoSchema.PoiInfo.Category category = new InfoSchema.PoiInfo.Category();
            return null;
        }

        private InfoSchema.PoiInfo.NameInfo getDataMiningNameInfo() {
            InfoSchema.PoiInfo.NameInfo nameInfo = new InfoSchema.PoiInfo.NameInfo();
            nameInfo.setName(getDataMiningName());
            nameInfo.setAlias_name(getDataMiningAliasName());
            return nameInfo;
        }

        private Set<InfoSchema.PoiInfo.NameInfo.Value> getDataMiningAliasName() {
            Set<InfoSchema.PoiInfo.NameInfo.Value> alias_name = new HashSet<>();

            if (null != getPoi_info()
                    && null != getPoi_info().getName_info()
                    && null != getPoi_info().getName_info().getAlias_name()
                    && getPoi_info().getName_info().getAlias_name().size() > 0
            ){
                for (Address address : getPoi_info().getName_info().getAlias_name()) {
                    InfoSchema.PoiInfo.NameInfo.Value value = new InfoSchema.PoiInfo.NameInfo.Value();
                    value.setLang_code(address.getLang_code());
                    value.setValue(address.getValue());
                    alias_name.add(value);
                }
            }
            return alias_name;
        }

        private Map<String, String> getDataMiningName() {
            Map<String, String> name = new HashMap<>();
            if(null != getPoi_info()
                    && null != getPoi_info().getName_info()
                    && null != getPoi_info().getName_info().getName()
                    && null != getPoi_info().getName_info().getName().getId()
            ){
                String value = getPoi_info().getName_info().getName().getId().getValue();
                String lang_code = getPoi_info().getName_info().getName().getId().getLang_code();
                name.put(lang_code, value);
            }
            return name;
        }

        @Override
        public Map<String, String> buildStandardParam() {
            return Collections.emptyMap();
        }

        @Override
        public Double getLat() {
            return null;
        }

        @Override
        public Double getLon() {
            return null;
        }

        @Override
        public String getPlaceName() {
            return null;
        }

        private InfoSchema.CommonInfo getDataMiningCommonInfo() {
            InfoSchema.CommonInfo commonInfo = new InfoSchema.CommonInfo();
            // 数据源名称
            commonInfo.setSource_name(AccessUtil.DataMining);
            commonInfo.setSource_version(getAlgorithm_version());
            return commonInfo;
        }

        private InfoSchema.LocationInfo getDataMiningLocationInfo() {
            InfoSchema.LocationInfo locationInfo = new InfoSchema.LocationInfo();
            locationInfo.setCenter(getDataMiningCenter());
            if (null != getLocation_info()) {
                locationInfo.setGeometry(getLocation_info().getGeometry());
            }

            return locationInfo;
        }

        private InfoSchema.LocationInfo.Center getDataMiningCenter() {
            InfoSchema.LocationInfo.Center center = new InfoSchema.LocationInfo.Center();
            if (null != getLocation_info() && null != getLocation_info().getCenter()) {
                center.setLat(getLocation_info().getCenter().getLatitude());
                center.setLon(getLocation_info().getCenter().getLongitude());
                center.setConfidence(CommonUtil.getLocationConfidence(AccessUtil.DataMining,false,false,false));
            }

            return center;
        }


        private InfoSchema.AdminInfo getDataMiningAdminInfo() {
            InfoSchema.AdminInfo adminInfo = new InfoSchema.AdminInfo();
            adminInfo.setZipcode(getDataMiningZipcode());
            adminInfo.setAdmin_division(getDataMiningAdminDivision());
            return adminInfo;
        }

        private InfoSchema.AdminInfo.AdminDivision getDataMiningAdminDivision() {
            InfoSchema.AdminInfo.AdminDivision adminDivision = new InfoSchema.AdminInfo.AdminDivision();
            adminDivision.setAdmin_division_1(getDataMiningAdminDivision1());
            adminDivision.setAdmin_division_2(getDataMiningAdminDivision2());
            adminDivision.setAdmin_division_3(getDataMiningAdminDivision3());
            adminDivision.setAdmin_division_4(getDataMiningAdminDivision4());
            return adminDivision;
        }

        private InfoSchema.AdminInfo.AdminDivision.Value getDataMiningAdminDivision1() {
            InfoSchema.AdminInfo.AdminDivision.Value value = new InfoSchema.AdminInfo.AdminDivision.Value();
            if (null != getAdmin_info() && null != getAdmin_info().getAdmin_division()
                    && null != getAdmin_info().getAdmin_division().getAdmin_division_1()) {
                value.setValue(capitalizeWord(getAdmin_info().getAdmin_division().getAdmin_division_1().getValue()));
            }
            return value;
        }

        private InfoSchema.AdminInfo.AdminDivision.Value getDataMiningAdminDivision2() {
            InfoSchema.AdminInfo.AdminDivision.Value value = new InfoSchema.AdminInfo.AdminDivision.Value();
            if (null != getAdmin_info() && null != getAdmin_info().getAdmin_division()
                    && null != getAdmin_info().getAdmin_division().getAdmin_division_2()) {
                value.setValue(capitalizeWord(getAdmin_info().getAdmin_division().getAdmin_division_2().getValue()));
            }
            return value;
        }

        private InfoSchema.AdminInfo.AdminDivision.Value getDataMiningAdminDivision3() {
            InfoSchema.AdminInfo.AdminDivision.Value value = new InfoSchema.AdminInfo.AdminDivision.Value();
            if (null != getAdmin_info() && null != getAdmin_info().getAdmin_division()
                    && null != getAdmin_info().getAdmin_division().getAdmin_division_3()) {
                value.setValue(capitalizeWord(getAdmin_info().getAdmin_division().getAdmin_division_3().getValue()));
            }
            return value;
        }

        private InfoSchema.AdminInfo.AdminDivision.Value getDataMiningAdminDivision4() {
            InfoSchema.AdminInfo.AdminDivision.Value value = new InfoSchema.AdminInfo.AdminDivision.Value();
            if (null != getAdmin_info() && null != getAdmin_info().getAdmin_division()
                    && null != getAdmin_info().getAdmin_division().getAdmin_division_4()) {
                value.setValue(capitalizeWord(getAdmin_info().getAdmin_division().getAdmin_division_4().getValue()));
            }
            return value;
        }

        private List<String> getDataMiningZipcode() {
            List<String> zipcode = new ArrayList<>();
            if (null != getAdmin_info() && null != getAdmin_info().getZipcode()) {
                zipcode.add(getAdmin_info().getZipcode().getValue());
            }
            return zipcode;
        }

        private InfoSchema.AddressInfo getDataMiningAddressInfo() {
            InfoSchema.AddressInfo addressInfo = new InfoSchema.AddressInfo();
            addressInfo.setFormatted_address(getDataMiningFormatted_address());
            addressInfo.setAlias_formatted_address(getDataMiningAliasFormattedAddress());
            addressInfo.setPartial_formatted_address(getDataMiningPartialFormattedAddress());
            addressInfo.setAddress_component(getDataMiningAddressComponent());
            return addressInfo;
        }

        private Map<String, String> getDataMiningPartialFormattedAddress() {
            Map<String, String> partialFormattedAddress = new HashMap<>();
            if (null != getAddress_info() && null != getAddress_info().getPartial_formatted_address()
                    && null != getAddress_info().getPartial_formatted_address().getId()) {
                partialFormattedAddress.put(getAddress_info().getPartial_formatted_address().getId().getLang_code(),
                        getAddress_info().getPartial_formatted_address().getId().getValue());
            }
            return partialFormattedAddress;
        }

        private Map<String, String> getDataMiningFormatted_address() {
            Map<String, String> formattedAddress = new HashMap<>();
            if (null != getAddress_info() && null != getAddress_info().getFormatted_address()
                    && null != getAddress_info().getFormatted_address().getId()) {
                formattedAddress.put(getAddress_info().getFormatted_address().getId().getLang_code(),
                        getAddress_info().getFormatted_address().getId().getValue());
            }
            return formattedAddress;
        }

        private InfoSchema.AddressInfo.AddressComponent getDataMiningAddressComponent() {
            InfoSchema.AddressInfo.AddressComponent addressComponent = new InfoSchema.AddressInfo.AddressComponent();

            addressComponent.setArea_info(getDataMiningAreaInfo());
            addressComponent.setStreet_info(getDataMiningStreet());
            if (null != getAddress_info() && null != getAddress_info().getAddress_component()) {
                addressComponent.setBuilding_number(getAddress_info().getAddress_component().getBuilding_number());
                addressComponent.setFloor_number(getAddress_info().getAddress_component().getFloor_number());
                addressComponent.setRoom_number(getAddress_info().getAddress_component().getRoom_number());
                if (null != getAddress_info().getAddress_component().getHouse_number()) {
                    addressComponent.setHouse_number(getAddress_info().getAddress_component().getHouse_number().getValue());
                }
            }

            addressComponent.setOthers(getDataMiningOthers());
            return addressComponent;
        }

        private Map<String, String> getDataMiningOthers() {
            Map<String, String> others = new HashMap<>();
            if (null != getAddress_info() && null != getAddress_info().getAddress_component()
                    && null != getAddress_info().getAddress_component().getOthers()
                    && null != getAddress_info().getAddress_component().getOthers().getPlace_name()) {
                others.put(null, getAddress_info().getAddress_component().getOthers().getPlace_name().getValue());
            }
            return others;
        }

        private Map<String, Map<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>> getDataMiningStreet() {
            Map<String, Map<String, InfoSchema.AddressInfo.AddressComponent.StreetValue>> street_info = new HashMap<>();
            Map<String, InfoSchema.AddressInfo.AddressComponent.StreetValue> street_1 = new HashMap<>();

            if (null != getAddress_info() && null != getAddress_info().getAddress_component()
                    && null != getAddress_info().getAddress_component().getStreet_info()
                    && null != getAddress_info().getAddress_component().getStreet_info().getStreet_1()
                    && null != getAddress_info().getAddress_component().getStreet_info().getStreet_1().getId()) {
                String lang_code = getAddress_info().getAddress_component().getStreet_info().getStreet_1().getId().getLang_code();
                InfoSchema.AddressInfo.AddressComponent.StreetValue streetValue
                        = new InfoSchema.AddressInfo.AddressComponent.StreetValue();
                streetValue.setLang_code(lang_code);
                streetValue.setValue(getAddress_info().getAddress_component().getStreet_info().getStreet_1().getId().getValue());
                streetValue.setStreet_number(getAddress_info().getAddress_component().getStreet_info().getStreet_1().getId().getStreet_number());
                streetValue.setTag(getAddress_info().getAddress_component().getStreet_info().getStreet_1().getId().getTag());
                street_1.put(lang_code, streetValue);
                street_info.put("street_1", street_1);
            }
            return street_info;
        }

        private Map<String, Map<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>> getDataMiningAreaInfo() {
            Map<String, Map<String, InfoSchema.AddressInfo.AddressComponent.AreaValue>> area_info = new HashMap<>();


            if (null != getAddress_info() && null != getAddress_info().getAddress_component()
                    && null != getAddress_info().getAddress_component().getArea_info()
                    && null != getAddress_info().getAddress_component().getArea_info().getArea_1()
                    && null != getAddress_info().getAddress_component().getArea_info().getArea_1().getId()) {
                Map<String, InfoSchema.AddressInfo.AddressComponent.AreaValue> area_1 = new HashMap<>();
                String lang_code = getAddress_info().getAddress_component().getArea_info().getArea_1().getId().getLang_code();
                InfoSchema.AddressInfo.AddressComponent.AreaValue areaValue = new InfoSchema.AddressInfo.AddressComponent.AreaValue();
                areaValue.setValue(getAddress_info().getAddress_component().getArea_info().getArea_1().getId().getValue());
                areaValue.setLang_code(lang_code);
                areaValue.setTag(getAddress_info().getAddress_component().getArea_info().getArea_1().getId().getTag());

                area_1.put(lang_code, areaValue);
                area_info.put("area_1", area_1);
            }

            if (null != getAddress_info() && null != getAddress_info().getAddress_component()
                    && null != getAddress_info().getAddress_component().getArea_info()
                    && null != getAddress_info().getAddress_component().getArea_info().getArea_2()
                    && null != getAddress_info().getAddress_component().getArea_info().getArea_2().getId()) {
                Map<String, InfoSchema.AddressInfo.AddressComponent.AreaValue> area_2 = new HashMap<>();
                String lang_code = getAddress_info().getAddress_component().getArea_info().getArea_2().getId().getLang_code();
                InfoSchema.AddressInfo.AddressComponent.AreaValue areaValue = new InfoSchema.AddressInfo.AddressComponent.AreaValue();
                areaValue.setValue(getAddress_info().getAddress_component().getArea_info().getArea_2().getId().getValue());
                areaValue.setLang_code(lang_code);
                areaValue.setTag(getAddress_info().getAddress_component().getArea_info().getArea_2().getId().getTag());

                area_2.put(lang_code, areaValue);
                area_info.put("area_2", area_2);
            }
            return area_info;
        }

        private Set<InfoSchema.AddressInfo.Value> getDataMiningAliasFormattedAddress() {
            Set<InfoSchema.AddressInfo.Value> aliasFormattedAddress = new HashSet<>();
            if (null != getAddress_info() && null != getAddress_info().getAlias_formatted_address()
                    && !getAddress_info().getAlias_formatted_address().isEmpty()) {
                for (Address alias_formatted_address : getAddress_info().getAlias_formatted_address()) {
                    InfoSchema.AddressInfo.Value value = new InfoSchema.AddressInfo.Value();
                    value.setValue(alias_formatted_address.getValue());
                    value.setLang_code(alias_formatted_address.getLang_code());
                    aliasFormattedAddress.add(value);
                }
            }
            return aliasFormattedAddress;
        }


    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class AddressInfo {
        private FormattedAddress formatted_address;
        private List<Address> alias_formatted_address;
        private FormattedAddress partial_formatted_address;
        private List<Address> raw_address;
        private AddressComponent address_component;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class AdminInfo {
        private Code zipcode;
        private AdminDivision admin_division;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class LocationInfo {
        private Center center;
        private String geometry;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ExtraInfo {
        private List<String> DS_source;
        private List<String> target_place_id;
        private List<String> DS_score;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Center {
        private Double latitude;
        private Double longitude;
        private String source_version;
        private Integer confidence;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Code {
        private String value;
        private String source_version;
        private Integer confidence;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class AdminDivision {
        private Code admin_division_1;
        private Code admin_division_2;
        private Code admin_division_3;
        private Code admin_division_4;
        private Code admin_division_5;
        private Code admin_division_6;
        private Code admin_division_7;
        private Code admin_division_8;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class FormattedAddress {
        private Address id;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Address {
        private String lang_code;
        private String value;
        private String source_version;
        private Integer confidence;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class AddressComponent {
        private AreaInfo area_info;
        private StreetInfo street_info;
        private String building_number;
        private String floor_number;
        private String room_number;
        private Code house_number;
        private Other others;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Other {
        private Code place_name;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class AreaInfo {
        private Area area_1;
        private Area area_2;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Area {
        private AreaDet id;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class AreaDet {
        private String lang_code;
        private String value;
        private String tag;
        private String source_version;
        private Integer confidence;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class StreetInfo {
        private Street1 street_1;
        /*
        "street_info": {
            "street_1": {
                "id": {
                    "lang_code": "id",
                            "value": "jalan jalak",
                            "street_number": "2",
                            "tag": "jalan",
                            "source_version": "2022-08-05",
                            "confidence": 20
                }
            }
        }*/
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class Street1 {
        private StreetDet id;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class StreetDet {
        private String lang_code;
        private String value;
        private String street_number;
        private String tag;
        private String source_version;
        private String confidence;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class PoiInfo {
        private PoiNameInfo name_info;
        private Code category;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class PoiNameInfo {
        private PoiName name;
        private List<Address> alias_name;
    }

    @Data
    @NoArgsConstructor
    @AllArgsConstructor
    public static class PoiName {
        private Address id;
    }


}
