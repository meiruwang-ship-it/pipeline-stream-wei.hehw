package com.shopee.map.schema;

import com.shopee.map.aggregate.AggregateConst;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.Getter;
import lombok.Setter;

import java.util.Date;

@Data
@AllArgsConstructor
@Getter
@Setter
public class ODSUserSchema {
    private TraceMsg traceMsg;
    /**
     * _hoodie_commit_time : 20221031082531063
     * _hoodie_commit_seqno : 20221031082531063_21_1528663
     * _hoodie_record_key : id:71970,_event.database:shopee_account_address_id_db,_event.table:buyer_address_tab_00000869
     * _hoodie_partition_path :
     * _hoodie_file_name : 5d595a02-a27a-47da-b49a-387f3f37ab56-0_21-40517-2599575_20221031082531063.parquet
     * _hoodie_event_time : 1667174341000
     * _decoded_extinfo : {
     "geoinfo": "{\"region\":{\"latitude\":-6.9431072,\"longitude\":107.6144342},\"user_verified\":false,\"user_adjusted\":false}",
     "place_id": "",
     "client_id": 102,
     "geocache": {
     },
     "is_invalid": false,
     "validation_rule_version": 0
     }
     * _event : {"type":"update","ts_ms":1667174341644,"name":"debezium.898845","ts":1667174341,"database":"shopee_account_address_id_db","table":"buyer_address_tab_00000869","gtid":"f2c07041-e6cf-11ec-847a-4cd98fa59829:1581759471","file":"mysql-bin.001103","position":1035279358}
     * id : 71970
     * userid : 1673869
     * name : pillowfaceid
     * phone : 6289609508280
     * country : ID
     * state : JAWA BARAT
     * city : KOTA BANDUNG
     * address : Jln. Kembar Timur 2 No. 8 Bandung
     (PAGAR KUNING, kalau sudah sampai klakson aja ya)
     * status : 2
     * ctime : 1447373743
     * mtime : 1667174341
     * zipcode : 40251
     * deftime : 1447373743
     * full_address :
     * district : REGOL
     * town :
     * logistics_status : 0
     * icno :
     */

    private String _hoodie_commit_time;
    private String _hoodie_commit_seqno;
    private String _hoodie_record_key;
    private String _hoodie_partition_path;
    private String _hoodie_file_name;
    private long _hoodie_event_time;
    private String _decoded_extinfo;
    private EventBean _event;
    private int id;
    private int userid;
    private String name;
    private String phone;
    private String country;
    private String state;
    private String city;
    private String address;
    private int status;
    private int ctime;
    private int mtime;
    private String zipcode;
    private int deftime;
    private String full_address;
    private String district;
    private String town;
    private int logistics_status;
    private String icno;

    public String get_hoodie_commit_time() {
        return _hoodie_commit_time;
    }

    public void set_hoodie_commit_time(String _hoodie_commit_time) {
        this._hoodie_commit_time = _hoodie_commit_time;
    }

    public String get_hoodie_commit_seqno() {
        return _hoodie_commit_seqno;
    }

    public void set_hoodie_commit_seqno(String _hoodie_commit_seqno) {
        this._hoodie_commit_seqno = _hoodie_commit_seqno;
    }

    public String get_hoodie_record_key() {
        return _hoodie_record_key;
    }

    public void set_hoodie_record_key(String _hoodie_record_key) {
        this._hoodie_record_key = _hoodie_record_key;
    }

    public String get_hoodie_partition_path() {
        return _hoodie_partition_path;
    }

    public void set_hoodie_partition_path(String _hoodie_partition_path) {
        this._hoodie_partition_path = _hoodie_partition_path;
    }

    public String get_hoodie_file_name() {
        return _hoodie_file_name;
    }

    public void set_hoodie_file_name(String _hoodie_file_name) {
        this._hoodie_file_name = _hoodie_file_name;
    }

    public long get_hoodie_event_time() {
        return _hoodie_event_time;
    }

    public void set_hoodie_event_time(long _hoodie_event_time) {
        this._hoodie_event_time = _hoodie_event_time;
    }

    public String get_decoded_extinfo() {
        return _decoded_extinfo;
    }

    public void set_decoded_extinfo(String _decoded_extinfo) {
        this._decoded_extinfo = _decoded_extinfo;
    }

    public EventBean get_event() {
        return _event;
    }

    public void set_event(EventBean _event) {
        this._event = _event;
    }

    public int getId() {
        return id;
    }

    public void setId(int id) {
        this.id = id;
    }

    public int getUserid() {
        return userid;
    }

    public void setUserid(int userid) {
        this.userid = userid;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getPhone() {
        return phone;
    }

    public void setPhone(String phone) {
        this.phone = phone;
    }

    public String getCountry() {
        return country;
    }

    public void setCountry(String country) {
        this.country = country;
    }

    public String getState() {
        return state;
    }

    public void setState(String state) {
        this.state = state;
    }

    public String getCity() {
        return city;
    }

    public void setCity(String city) {
        this.city = city;
    }

    public String getAddress() {
        return address;
    }

    public void setAddress(String address) {
        this.address = address;
    }

    public int getStatus() {
        return status;
    }

    public void setStatus(int status) {
        this.status = status;
    }

    public int getCtime() {
        return ctime;
    }

    public void setCtime(int ctime) {
        this.ctime = ctime;
    }

    public int getMtime() {
        return mtime;
    }

    public void setMtime(int mtime) {
        this.mtime = mtime;
    }

    public String getZipcode() {
        return zipcode;
    }

    public void setZipcode(String zipcode) {
        this.zipcode = zipcode;
    }

    public int getDeftime() {
        return deftime;
    }

    public void setDeftime(int deftime) {
        this.deftime = deftime;
    }

    public String getFull_address() {
        return full_address;
    }

    public void setFull_address(String full_address) {
        this.full_address = full_address;
    }

    public String getDistrict() {
        return district;
    }

    public void setDistrict(String district) {
        this.district = district;
    }

    public String getTown() {
        return town;
    }

    public void setTown(String town) {
        this.town = town;
    }

    public int getLogistics_status() {
        return logistics_status;
    }

    public void setLogistics_status(int logistics_status) {
        this.logistics_status = logistics_status;
    }

    public String getIcno() {
        return icno;
    }

    public void setIcno(String icno) {
        this.icno = icno;
    }

    public static class EventBean {
        /**
         * type : update
         * ts_ms : 1667174341644
         * name : debezium.898845
         * ts : 1667174341
         * database : shopee_account_address_id_db
         * table : buyer_address_tab_00000869
         * gtid : f2c07041-e6cf-11ec-847a-4cd98fa59829:1581759471
         * file : mysql-bin.001103
         * position : 1035279358
         */

        private String type;
        private long ts_ms;
        private String name;
        private int ts;
        private String database;
        private String table;
        private String gtid;
        private String file;
        private int position;

        public String getType() {
            return type;
        }

        public void setType(String type) {
            this.type = type;
        }

        public long getTs_ms() {
            return ts_ms;
        }

        public void setTs_ms(long ts_ms) {
            this.ts_ms = ts_ms;
        }

        public String getName() {
            return name;
        }

        public void setName(String name) {
            this.name = name;
        }

        public int getTs() {
            return ts;
        }

        public void setTs(int ts) {
            this.ts = ts;
        }

        public String getDatabase() {
            return database;
        }

        public void setDatabase(String database) {
            this.database = database;
        }

        public String getTable() {
            return table;
        }

        public void setTable(String table) {
            this.table = table;
        }

        public String getGtid() {
            return gtid;
        }

        public void setGtid(String gtid) {
            this.gtid = gtid;
        }

        public String getFile() {
            return file;
        }

        public void setFile(String file) {
            this.file = file;
        }

        public int getPosition() {
            return position;
        }

        public void setPosition(int position) {
            this.position = position;
        }
    }

    /**
     * @Author wei.hehw
     * @Description 初始化TraceMsg对象
     * @Date 2022/11/28 15:50
     * @param msg
     * @param originalMsg
     * @return void
     **/
    public void initTraceMsg(TraceMsg msg, String originalMsg){
        traceMsg = msg;
        String priority;
        long timeMilli = (new Date()).getTime() / 1000;
        if (timeMilli % 2 == 0 ) {
            priority = AggregateConst.lowLable;

        } else {
            priority = AggregateConst.highLabel;
        }
        traceMsg.priority = priority;
        traceMsg.raw_message = originalMsg;
        traceMsg.pp_id = String.format("%s_%s", getId(), getUserid());
    }
}



