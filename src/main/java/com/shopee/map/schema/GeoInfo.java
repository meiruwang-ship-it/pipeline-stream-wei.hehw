package com.shopee.map.schema;

public class GeoInfo {

    /**
     * region : {"latitude":-6.9431072,"longitude":107.6144342}
     * user_verified : false
     * user_adjusted : false
     */

    private RegionBean region;
    private Boolean user_verified;
    private Boolean user_adjusted;
    private Boolean geoinfo_confirm;

    public RegionBean getRegion() {
        return region;
    }

    public void setRegion(RegionBean region) {
        this.region = region;
    }

    public Boolean isUser_verified() {
        return user_verified;
    }

    public void setUser_verified(boolean user_verified) {
        this.user_verified = user_verified;
    }

    public Boolean isUser_adjusted() {
        return user_adjusted;
    }

    public void setUser_adjusted(boolean user_adjusted) {
        this.user_adjusted = user_adjusted;
    }

    public Boolean isGeoinfo_confirm() {
        return geoinfo_confirm;
    }

    public void setGeoinfo_confirm(boolean geoinfo_confirm) {
        this.geoinfo_confirm = geoinfo_confirm;
    }

    public static class RegionBean {
        /**
         * latitude : -6.9431072
         * longitude : 107.6144342
         */

        private double latitude;
        private double longitude;

        public double getLatitude() {
            return latitude;
        }

        public void setLatitude(double latitude) {
            this.latitude = latitude;
        }

        public double getLongitude() {
            return longitude;
        }

        public void setLongitude(double longitude) {
            this.longitude = longitude;
        }

        @Override
        public String toString() {
            return "RegionBean{" +
                    "latitude=" + latitude +
                    ", longitude=" + longitude +
                    '}';
        }
    }

    @Override
    public String toString() {
        return "GeoInfo{" +
                "region=" + region +
                ", user_verified=" + user_verified +
                ", user_adjusted=" + user_adjusted +
                '}';
    }
}
