package com.shopee.map.access;

import com.shopee.map.schema.*;
import com.shopee.map.utils.AccessUtil;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;

public class Core  {

    public static MsgInfo processODS(InputMessage inputMessage) {
        try {
            String source = inputMessage.source;
            String region  = inputMessage.region;

            if (source.equals(AccessUtil.User)) {
                // user源ods处理
                MsgInfo msgInfo = null;
                if (region.equals(Region.TH)) {
                    msgInfo = ODSUser.processUserTH(inputMessage);
                }else if (region.equals(Region.ID)) {
                    msgInfo = ODSSource.process(inputMessage, ODSUserSchemaTH.class);
                }else if (region.equals(Region.PH)) {
                    msgInfo = ODSSource.process(inputMessage, ODSInformationSchema.class);
                }else if (region.equals(Region.MY) || region.equals(Region.VN) || region.equals(Region.BR) || region.equals(Region.TW)
                        || region.equals(Region.SG)) {
                    msgInfo = ODSSource.process(inputMessage, ODSUserSchemaTH.class);
                }
                if (msgInfo != null) {
                    return msgInfo;
                }
            } else if (source.equals(AccessUtil.Google)){
                MsgInfo msgInfo = null;
                if (region.equals(Region.PH)){
                    msgInfo = ODSSource.process(inputMessage, ODSInformationSchema.class);
                } else if (region.equals(Region.TH)){
                    msgInfo = ODSGoogle.processGoogle(inputMessage);
                } else if (region.equals(Region.MY) || region.equals(Region.ID) || region.equals(Region.VN) || region.equals(Region.BR) || region.equals(Region.TW)
                        || region.equals(Region.SG)) {
                    msgInfo = ODSSource.process(inputMessage, ODSGoogleSchema.class);
                }
                if (msgInfo != null) {
                    return msgInfo;
                }
            } else if(source.equals(AccessUtil.TomTom)) {
                // Tomtom源ods处理
                MsgInfo msgInfo = ODSSource.process(inputMessage, ODSTomTomSchema.class);
                if (msgInfo != null) {
                    return msgInfo;
                }
            } else if(source.equals(AccessUtil.Here)) {
                // Here源ods处理
                MsgInfo msgInfo = null;
                if (region.equals(Region.TH)) {
                    msgInfo = ODSHere.processHereTH(inputMessage);
                } else if (region.equals(Region.ID)) {
                    msgInfo = ODSSource.process(inputMessage, ODSHereSchema.class);
                } else if (region.equals(Region.VN)) {
                    msgInfo = ODSHere.processHereVN(inputMessage);
                } else if (region.equals(Region.PH)) {
                    msgInfo = ODSSource.process(inputMessage, ODSInformationSchema.class);
                } else if (region.equals(Region.MY)) {
                    msgInfo = ODSSource.process(inputMessage, ODSHereSchemaTH.class);
                }
                if (msgInfo != null) {
                    return msgInfo;
                }
            } else if(source.equals(AccessUtil.DataMining)) {
                //data mining源ods处理
                MsgInfo msgInfo = ODSSource.process(inputMessage, ODSDataMiningSchema.ODSDataMining.class);
                if (msgInfo != null) {
                    return msgInfo;
                }
            }  else if(source.equals(AccessUtil.HotFix)) {
                //热修源 ods 处理
                MsgInfo msgInfo = ODSHotFix.process(inputMessage);
                if (msgInfo != null) {
                    return msgInfo;
                }
            }  else if(source.equals(AccessUtil.Operation)) {
                // 运营源 ods 处理
                MsgInfo msgInfo = ODSOperation.process(inputMessage);
                if (msgInfo != null) {
                    return msgInfo;
                }
            } else if(source.equals(AccessUtil.OldMaterDB)) {
                // 老母库数据入库
                MsgInfo msgInfo = ODSOldIndex.process(inputMessage);
                if (msgInfo != null) {
                    return msgInfo;
                }
            } else if(source.equals(AccessUtil.SpxDriver)) {
                MsgInfo msgInfo = null;
                if (region.equals(Region.TH)) {
                    msgInfo = ODSSPX.process(inputMessage);
                } else if (region.equals(Region.MY) || region.equals(Region.BR) || region.equals(Region.TW)) {
                    msgInfo = ODSSource.process(inputMessage, ODSSPXSchemaMY.class);
                } else if (region.equals(Region.ID) || region.equals(Region.PH)){
                    msgInfo = ODSFoody.processTH(inputMessage);
                } else if (region.equals(Region.VN)) {
                    msgInfo = ODSSource.process(inputMessage, ODSSPXSchema.class);
                }
                if (msgInfo != null) {
                    return msgInfo;
                }
            } else if(source.equals(AccessUtil.Foody)) {
                MsgInfo msgInfo = null;
                if (region.equals(Region.VN)) {
                    // vn foody累积数据处理
                    msgInfo = ODSFoody.process(inputMessage);
                } else if (region.equals(Region.MY)) {
                    msgInfo = ODSSource.process(inputMessage, ODSFoodySchemaMY.class);
                } else if (region.equals(Region.ID)){
                    msgInfo = ODSFoody.processTH(inputMessage);
                }
                if (msgInfo != null) {
                    return msgInfo;
                }
            }else if(source.equals(AccessUtil.FoodyAggregate)
                    || source.equals(AccessUtil.FoodyNoAggregate)
                    || source.equals(AccessUtil.UserUnsaved)) {
                // th/vn hongyi提供foody源ods处理
                MsgInfo msgInfo = ODSFoody.processTH(inputMessage);
                if (msgInfo != null) {
                    return msgInfo;
                }
            }
            // 结构同pp的所有源处理
            else if(source.equals(AccessUtil.Interpolation)
                    || source.equals(AccessUtil.ULFillCoordinates)
                    || source.equals(AccessUtil.NoPointInterpolation)
                    || source.equals(AccessUtil.PointInterpolation)) {
                MsgInfo msgInfo;
                if (region.equals("VN")){
                    msgInfo = Interpolation.processVN(inputMessage);
                }
                else msgInfo = Interpolation.processTH(inputMessage);
                if (msgInfo != null) {
                    return msgInfo;
                }
            }
            // risk
            else if(source.equals(AccessUtil.Risk)) {
                MsgInfo msgInfo = ODSSource.process(inputMessage, ODSRiskSchema.class);
                if (msgInfo != null) {
                    return msgInfo;
                }
            }

            else if(source.equals(AccessUtil.AdminFilled)) {
                MsgInfo msgInfo = null;
                if (region.equals(Region.MY)) {
                    // my ad12有误修复
                    msgInfo = ODSSource.process(inputMessage, ODSAdminFilledSchema.class);
                } else if (region.equals(Region.TH)) {
                    msgInfo = Interpolation.processTH(inputMessage);
                }
                if (msgInfo != null) {
                    return msgInfo;
                }
            }
            // id 父poi
            else if(source.equals(AccessUtil.ParentPOI)) {
                MsgInfo msgInfo = ODSSource.process(inputMessage, ODSOldIndexSchema.class);
                if (msgInfo != null) {
                    return msgInfo;
                }
            }
            // google抓取
            else if(source.equals(AccessUtil.GoogleCrawler)) {
                MsgInfo msgInfo = ODSSource.process(inputMessage, ODSGoogleSchema.class);
                if (msgInfo != null) {
                    return msgInfo;
                }
            }
            else if(source.equals(AccessUtil.Waze)) {
                MsgInfo msgInfo = ODSSource.process(inputMessage, ODSWazeSchema.class);
                if (msgInfo != null) {
                    return msgInfo;
                }
            }
            // grab_crawler
            else if(source.equals(AccessUtil.GrabCrawler)) {
                MsgInfo msgInfo = ODSSource.process(inputMessage, GrabCrawlerSchema.class);
                // grab数据处理逻辑
                if (msgInfo != null) {
                    return msgInfo;
                }
            }
            else if (source.equals(AccessUtil.ParentChild)) {
                MsgInfo msgInfo = ODSSource.process(inputMessage, ParentChildSchema.class);
                if (msgInfo != null){
                    return msgInfo;
                }

            }
            else if (source.equals(AccessUtil.PoiPlatform)) {
                MsgInfo msgInfo = ODSSource.process(inputMessage, ODSPoiPlatformSchema.class);
                if (msgInfo != null){
                    return msgInfo;
                }

            }
            else if (source.equals(AccessUtil.FoodNow)) {
                MsgInfo msgInfo = ODSSource.process(inputMessage, ODSFoodNowSchema.class);
                if (msgInfo != null){
                    return msgInfo;
                }

            }
            else if (source.equals(AccessUtil.SGOfficialZipcode)) {
                MsgInfo msgInfo = ODSSource.process(inputMessage, ODSSGOfficialZipcode.class);
                if (msgInfo != null){
                    return msgInfo;
                }
            }
            // stvw：数据格式 pp，可选 index_id；不为空则绑定指定 index，为空则自然入库
            else if (source.equals(AccessUtil.Stvw)) {
                MsgInfo msgInfo = ODSStvw.process(inputMessage);
                if (msgInfo != null) {
                    return msgInfo;
                }
            }
        } catch (Exception e) {
            e.printStackTrace();
            return null;
        }
        return null;
    }
}
