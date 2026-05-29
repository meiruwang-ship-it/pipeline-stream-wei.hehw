package com.shopee.map.schema;

public class ODSPPMappingSchema {
    private String odsID;
    private String PPID;

    public String getOdsID() {
        return odsID;
    }

    public void setOdsID(String odsID) {
        this.odsID = odsID;
    }

    public String getPPID() {
        return PPID;
    }

    public void setPPID(String PPID) {
        this.PPID = PPID;
    }

    @Override
    public String toString() {
        return "ODSPPMappingSchema{" +
                "odsID='" + odsID + '\'' +
                ", PPID='" + PPID + '\'' +
                '}';
    }

    public ODSPPMappingSchema(String odsID, String PPID) {
        this.odsID = odsID;
        this.PPID = PPID;
    }
}
