package com.shopee.map.aggregate;

import co.elastic.clients.elasticsearch.ElasticsearchClient;
import co.elastic.clients.elasticsearch._types.FieldValue;
import co.elastic.clients.elasticsearch._types.query_dsl.Query;
import co.elastic.clients.elasticsearch.core.SearchRequest;
import co.elastic.clients.elasticsearch.core.SearchResponse;
import co.elastic.clients.elasticsearch.core.search.Hit;
import co.elastic.clients.util.ObjectBuilder;
import com.shopee.map.schema.IndexESSchema;
import com.shopee.map.schema.PPSchema;
import com.shopee.map.schema.Region;
import com.shopee.map.schema.TraceMsg;
import com.shopee.map.utils.AccessUtil;
import com.shopee.map.utils.CommonUtil;
import com.shopee.map.utils.GsonUtil;
import org.apache.flink.util.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.naming.directory.SearchResult;
import javax.swing.colorchooser.AbstractColorChooserPanel;
import java.io.IOException;
import java.util.*;

public class Recall {

    private static final Logger logger= LoggerFactory.getLogger(Recall.class);

//    public static List<IndexESSchema> recallByPP(ElasticsearchClient es, PPSchema pp, String region, int recallSize, TraceMsg traceMsg, AggregateConfig config) {
    public static RecallResult recallByPP(AggregateMessage aggregateMessage, ElasticsearchClient es, PPSchema pp, String region, int recallSizeArg, TraceMsg traceMsg, AggregateConfig config) {

        ArrayList<IndexESSchema> recalledESData = new ArrayList<>();
        ArrayList<AggregateScore> scoreList = new ArrayList<>();
        RecallResult result = new RecallResult(recalledESData, scoreList);
        try {

            String index = getIndex(region,config);
            int recallSize =  recallSizeArg;
            if (AccessUtil.statLable.equals(aggregateMessage.priority)) {
//                如果是扩展通道的处理数据，从pp中获取index和size
                index = getEsIndexFromPP(pp);
                recallSize = getEsRecallNumFromPP(pp);
            }

            SearchResponse<IndexESSchema> search = null;
            Date date1 = new Date();
            //This method returns the time in millis
//            SearchRequest request = getRequest(pp, index, recallSize);
            SearchRequest request = getRegionRequest(region, pp, index, recallSize, traceMsg);
            String queryJson = request.toString();
            traceMsg.addEvent("recall_es_request", queryJson);
            long timeMilli1 = date1.getTime();
            search = es.search(request, IndexESSchema.class);
            Date date2 = new Date();
            //This method returns the time in millis
            long timeMilli12 = date2.getTime();
            long diff = timeMilli12 - timeMilli1;

            long took = search.took();

//            traceMsg.message_type = "es_response_json";
//            traceMsg.message_content = search.toString();
//            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

            traceMsg.message_type = "es_query_took";
            traceMsg.message_content = took + "";
            traceMsg.query_es_time = took;
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

            traceMsg.message_type = "es_query_and_transform_total_took";
            traceMsg.message_content = diff + "";
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            if (search.shards().failed().intValue() > 0) {
                traceMsg.message_type = "es_has_failed_shards";
                traceMsg.message_content = "es_failed_shards_number: " + search.shards().failed().toString();
                traceMsg.has_error = true;
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
                traceMsg.addErrorCode(AggregateConst.ECODE_ES_EXCEPTION_FAILED_SHARDS);
            }
            for (Hit<IndexESSchema> hit : search.hits().hits()) {
                IndexESSchema tmp = hit.source();
                recalledESData.add(hit.source());
                scoreList.add(new AggregateScore(hit.source().getPlace_id(), hit.score()));
            }
        } catch (IOException e) {
            traceMsg.message_type = "es_query_exception";
            traceMsg.message_content = CommonUtil.getStackTrace(e);
            traceMsg.has_error = true;
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            traceMsg.addErrorCode(AggregateConst.ECODE_ES_EXCEPTION);
        }
        return result;

    }


    public static String getIndex(String region, AggregateConfig config) {
        switch (region) {
            case Region.ID:
                return config.es_index_id;
            case Region.TH:
                return config.es_index_th;
            case Region.VN:
                return config.es_index_vn;
            case Region.PH:
                return config.es_index_ph;
            case Region.PH_RISK:
                return config.es_index_ph_risk;
            case Region.MY:
                return config.es_index_my;
            case Region.BR:
                return config.es_index_br;
            case Region.TW:
                return config.es_index_tw;
            case Region.SG:
                return config.es_index_sg;
            default:
                return config.es_index_id;
        }
    }

    public static String getEsIndexFromPP(PPSchema pp) {
        return pp.getExtra_info().getOrDefault(AggregateConst.pp_extra_key_es_index, "no_exist_index");
    }

    public static int getEsRecallNumFromPP(PPSchema pp) {
        String s = pp.getExtra_info().getOrDefault(AggregateConst.pp_extra_key_es_recall_num, "30");
        return (int)Double.parseDouble(s);
    }

    public static SearchRequest getRegionRequest(String region, PPSchema pp, String index, int recallSize, TraceMsg traceMsg) {
        SearchRequest request;
        switch (region) {
            case Region.ID:
//                request =  getRequest(pp, index, recallSize);
//                 use a simple query
                request =  getIDRequestSimple(pp, index, recallSize, traceMsg);
                break;
            case Region.TH:
                request = getThRequest(pp, index, recallSize);
                break;
            case Region.VN:
                request = getVNRequest1(pp, index, recallSize);
                break;
            case Region.PH:
                request = getPHRequest2(pp, index, recallSize);
                break;
            case Region.PH_RISK:
                request = getPHRequest(pp, index, recallSize);
                break;
            case Region.MY:
                request = getMYRequest2(pp, index, recallSize);
                break;
            case Region.BR:
                request = getBRRequest2(pp, index, recallSize);
                break;
            case Region.TW:
                request = getTWRequest1(pp, index, recallSize);
                break;
            case Region.SG:
                request = getSGRequest1(pp, index, recallSize);
                break;
            default:
                request = getIDRequestSimple(pp, index, recallSize, traceMsg);
                break;
        }
        return request;
    }

    public static void batchRequestByIndexID(AggregateMessage aggregateMessage, ElasticsearchClient es, String index, List<String> IdList, TraceMsg traceMsg) {
        List<IndexESSchema>recalledESData = new ArrayList<>();
        List<AggregateScore>recalledScore = new ArrayList<>();
        List<List> result = new ArrayList<>();
        result.add(recalledESData);
        result.add(recalledScore);
        List<FieldValue> fieldValueList = new ArrayList<>();
        for (String id: IdList) {
            fieldValueList.add(FieldValue.of(id));
        }



        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q->q
                        .terms(t->t.field("_id").terms(v->v.value(fieldValueList))))
                .size(fieldValueList.size())
                .build();
        String queryJson = request.toString();
        traceMsg.addEvent("es_batch_request", queryJson);
        SearchResponse<IndexESSchema> search = null;
        ArrayList<AggregateScore> scoreList = new ArrayList<>();
        try {
            search = es.search(request, IndexESSchema.class);
            long took = search.took();
            traceMsg.message_type = "es_query_took";
            traceMsg.message_content = took + "";
            traceMsg.query_es_time = took;
            traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);

            if (search.shards().failed().intValue() > 0) {
                traceMsg.message_type = "es_batch_has_failed_shards";
                traceMsg.message_content = "es_batch_failed_shards_number: " + search.shards().failed().toString();
                traceMsg.addEvent(traceMsg.message_type, traceMsg.message_content);
            }
            for (Hit<IndexESSchema> hit : search.hits().hits()) {
                IndexESSchema tmp = hit.source();
                aggregateMessage.esDatas.add(hit.source());
                aggregateMessage.vectorEsDatas.add(hit.source());
                aggregateMessage.esDatasScoreListSorted.add(new AggregateScore(hit.source().getPlace_id(), hit.score()));
            }
            return;
        } catch (Exception e) {
            traceMsg.addEvent("es_batch_search_exception", CommonUtil.getStackTrace(e));
        }
        return;
    }

//    default, for id
    public static SearchRequest getRequest(PPSchema pp, String index, int recallSize) {
        String admin1 = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        String admin2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String admin3 = pp.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
        String admin = admin1 + " " + admin2 + " " + admin3;

        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q -> q
                        .bool(b -> b
                                .filter(f -> f
                                        .term(t -> t.field("address.admin").value(admin))
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.poi_name").boost(1f).query(pp.GetPoiName()).fuzziness("2").maxExpansions(3).prefixLength(1)
                                        )
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.rt").boost(0.8f).query(pp.GetRT())
                                        )
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.rw").boost(0.8f).query(pp.GetRW())
                                        )
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.admin_division_4").boost(1f).query(pp.GetAdmin4()).fuzziness("2").maxExpansions(3).prefixLength(1)
                                        )
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.jalan_name").boost(1f).query(pp.GetJalanName()).fuzziness("2").maxExpansions(3).prefixLength(1)
                                        )
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.jalan_number").boost(0.8f).query(pp.GetRW())
                                        )
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.gang_name").boost(1f).query(pp.GetJalanName()).fuzziness("2").maxExpansions(3).prefixLength(1)
                                        )
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.gang_number").boost(0.8f).query(pp.GetRW())
                                        )
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.house_number").boost(0.8f).query(pp.GetRW())
                                        )
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("info.place_type").boost(1f).query(pp.GetPlaceType())
                                        )
                                )
                        )
                )
                .size(recallSize)
                .routing(admin3)
                .timeout("50ms")
                .build();
        return request;
    }

    public static SearchRequest getIDRequestSimple(PPSchema pp, String index, int recallSize, TraceMsg traceMsg) {
        if (pp.getCommon_info().getSource_name().equals(AccessUtil.Stat)) {
            return getIDRequestStat(pp, index, recallSize, traceMsg);
        }
        String admin1 = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        String admin2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String admin3 = pp.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
        String admin = admin1 + " " + admin2 + " " + admin3;
        String routing = admin3;

        String house_number = pp.GetHouseNum();
        if ("".equals(house_number)) {
//            NOT has house number
            SearchRequest request = new SearchRequest.Builder().index(index)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin").value(admin))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                    )
                                    .should(sd -> sd
                                            .match(m -> m
                                                    .field("address.partial_formatted_address").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(Region.ID))
                                            )
                                    )
                            )
                    )
                    .size(recallSize)
                    .routing(routing)
                    .build();
            return request;
        } else {
//            HAS house number
            SearchRequest request = new SearchRequest.Builder().index(index)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin").value(admin))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.partial_formatted_address").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(Region.ID))
                                            )
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.house_number").boost(2.5f).query(house_number)
                                            )
                                    )
                            )
                    )
                    .size(recallSize)
                    .routing(routing)
                    .build();
            return request;
        }


    }

    public static SearchRequest getIDRequestStat(PPSchema pp, String index, int recallSize, TraceMsg traceMsg) {
        String admin1 = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        String admin2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String admin3 = pp.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
        String admin4 = pp.getAdmin_info().getAdmin_division().getAdmin_division_4().getValue();
        String admin = admin1 + " " + admin2 + " " + admin3;
        String routing = admin3;

        if (pp.getPartialFormattedAddress(Region.ID).isEmpty()) {
            traceMsg.addEvent("pfmt_is_empty", "");
        } else {
            traceMsg.addEvent("pfmt_is_not_empty", "");
        }

        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q -> q
                        .bool(b -> b
                                .filter(f -> f
                                        .term(t -> t.field("address.admin").value(admin))
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.partial_formatted_address").boost(1f).fuzziness("AUTO:3,6").maxExpansions(3).minimumShouldMatch("60%").prefixLength(1).query(pp.getPartialFormattedAddress(Region.ID))
//                                                .field("address.partial_formatted_address").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(Region.ID))
                                        )
                                )
                        )
                )
                .size(recallSize)
                .routing(routing)
                .build();
        return request;
    }


    public static SearchRequest getThRequest(PPSchema pp, String index, int recallSize) {
        String admin1 = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        String admin2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String routing = admin2;
        String lang_code = Region.getLangCode(Region.TH);
        String house_number = pp.getHouseNumber();
        if (!"".equals(house_number)) {
//            pp HAS house number
            SearchRequest request = new SearchRequest.Builder().index(index)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_1").value(admin1))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_2").value(admin2))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                            )
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.house_number").boost(2.5f).query(house_number)
                                            )
                                    )
                            )
                    )
                    .size(recallSize)
                    .routing(routing)
                    .build();
            return request;
        }

        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q -> q
                        .bool(b -> b
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_1").value(admin1))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_2").value(admin2))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                        )
                                )
                        )
                )
                .size(recallSize)
                .routing(routing)
                .build();
        return request;
    }

    public static SearchRequest getVNRequest(PPSchema pp, String index, int recallSize) {
        String admin1 = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        String admin2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String admin3 = pp.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
        String routing = admin3;
        String lang_code = Region.getLangCode(Region.VN);
        String house_number = pp.getHouseNumber();
        if (!"".equals(house_number)) {
//            pp HAS house number
            SearchRequest request = new SearchRequest.Builder().index(index)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_1").value(admin1))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_2").value(admin2))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_3").value(admin3))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                            )
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.house_number").boost(2.5f).query(house_number)
                                            )
                                    )
                            )
                    )
                    .size(recallSize)
                    .routing(routing)
                    .build();
            return request;
        }

        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q -> q
                        .bool(b -> b
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_1").value(admin1))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_2").value(admin2))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_3").value(admin3))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                        )
                                )
                        )
                )
                .size(recallSize)
                .routing(routing)
                .build();
        return request;
    }

    // 支持vn admin 2级， routing使用ad2
    public static SearchRequest getVNRequest1(PPSchema pp, String index, int recallSize) {
        String admin1 = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        String admin2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String routing = admin2;
        String lang_code = Region.getLangCode(Region.VN);
        String house_number = pp.getHouseNumber();
        if (!"".equals(house_number)) {
//            pp HAS house number
            SearchRequest request = new SearchRequest.Builder().index(index)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_1").value(admin1))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_2").value(admin2))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                            )
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.house_number").boost(2.5f).query(house_number)
                                            )
                                    )
                            )
                    )
                    .size(recallSize)
                    .routing(routing)
                    .build();
            return request;
        }

        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q -> q
                        .bool(b -> b
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_1").value(admin1))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_2").value(admin2))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                        )
                                )
                        )
                )
                .size(recallSize)
                .routing(routing)
                .build();
        return request;
    }

    public static SearchRequest getPHRequest1(PPSchema pp, String index, int recallSize) {
        String lang_code = Region.getLangCode(Region.PH);
        String admin3 = pp.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
        String routing = admin3;
        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q -> q
                        .bool(b -> b
                                .filter(f -> f
                                        .term(t -> t.field("address.formatted_address").value(pp.getFormattedAddress(lang_code)))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                )
                        )
                )
                .size(recallSize)
                .routing(routing)
                .build();
        return request;
    }

    public static SearchRequest getPHRequest2(PPSchema pp, String index, int recallSize) {
        if (pp.getCommon_info().getSource_name().equals(AccessUtil.Stat)) {
            return getPHRequestStat(pp, index, recallSize);
        }
        String admin1 = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        String admin2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String admin3 = pp.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
        String admin4 = pp.getAdmin_info().getAdmin_division().getAdmin_division_4().getValue();
        String routing = admin3;
        String lang_code = Region.getLangCode(Region.PH);
        String house_number = pp.getHouseNumber();
        if (!"".equals(admin4)) {
            // pp has ad4, use ad4 as filter
            if (!"".equals(house_number)) {
//            pp HAS house number, it is building_number in es, caution!!! only for ph now
                SearchRequest request = new SearchRequest.Builder().index(index)
                        .query(q -> q
                                .bool(b -> b
                                        .filter(f -> f
                                                .term(t -> t.field("address.admin_division_1").value(admin1))
                                        )
                                        .filter(f -> f
                                                .term(t -> t.field("address.admin_division_2").value(admin2))
                                        )
                                        .filter(f -> f
                                                .term(t -> t.field("address.admin_division_3").value(admin3))
                                        )
                                        .filter(f -> f
                                                .term(t -> t.field("address.admin_division_4").value(admin4))
                                        )
                                        .filter(f -> f
                                                .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                        )
                                        .must(sd -> sd
                                                .match(m -> m
                                                        .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                                )
                                        )
                                        .must(sd -> sd
                                                .match(m -> m
                                                        .field("address.building_number").boost(2.5f).query(house_number)
                                                )
                                        )
                                )
                        )
                        .size(recallSize)
                        .routing(routing)
                        .build();
                return request;
            }

            SearchRequest request = new SearchRequest.Builder().index(index)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_1").value(admin1))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_2").value(admin2))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_3").value(admin3))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_4").value(admin4))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                    )
                                    .should(sd -> sd
                                            .match(m -> m
                                                    .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                            )
                                    )
                            )
                    )
                    .size(recallSize)
                    .routing(routing)
                    .build();
            return request;

        }

        if (!"".equals(house_number)) {
//            pp HAS house number, it is building_number in es, caution!!! only for ph now
            SearchRequest request = new SearchRequest.Builder().index(index)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_1").value(admin1))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_2").value(admin2))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_3").value(admin3))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                            )
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.building_number").boost(2.5f).query(house_number)
                                            )
                                    )
                            )
                    )
                    .size(recallSize)
                    .routing(routing)
                    .build();
            return request;
        }

        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q -> q
                        .bool(b -> b
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_1").value(admin1))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_2").value(admin2))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_3").value(admin3))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                        )
                                )
                        )
                )
                .size(recallSize)
                .routing(routing)
                .build();
        return request;
    }

    public static SearchRequest getPHRequestStat(PPSchema pp, String index, int recallSize) {
        String admin1 = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        String admin2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String admin3 = pp.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
        String admin4 = pp.getAdmin_info().getAdmin_division().getAdmin_division_4().getValue();
        String routing = admin3;
        String lang_code = Region.getLangCode(Region.PH);
        if (!"".equals(admin4)) {
//            pp HAS house number, it is building_number in es, caution!!! only for ph now
            SearchRequest request = new SearchRequest.Builder().index(index)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_1").value(admin1))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_2").value(admin2))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_3").value(admin3))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_4").value(admin4))
                                    )
//                                    .filter(f -> f
//                                            .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
//                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                            )
                                    )
                            )
                    )
                    .size(recallSize)
                    .routing(routing)
                    .build();
            return request;
        }

        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q -> q
                        .bool(b -> b
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_1").value(admin1))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_2").value(admin2))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_3").value(admin3))
                                )
//                                .filter(f -> f
//                                        .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
//                                )
                                .must(sd -> sd
                                        .match(m -> m
                                                .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).query(pp.getPartialFormattedAddress(lang_code))
                                        )
                                )
                        )
                )
                .size(recallSize)
                .routing(routing)
                .build();
        return request;
    }

    public static SearchRequest getPHRequest(PPSchema pp, String index, int recallSize) {
        String admin1 = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        String admin2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String admin3 = pp.getAdmin_info().getAdmin_division().getAdmin_division_3().getValue();
        String admin4 = pp.getAdmin_info().getAdmin_division().getAdmin_division_4().getValue();
        String routing = admin4;
        String lang_code = Region.getLangCode(Region.PH);
        String house_number = pp.getHouseNumber();
        if (!"".equals(house_number)) {
//            pp HAS house number
            SearchRequest request = new SearchRequest.Builder().index(index)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_1").value(admin1))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_2").value(admin2))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_3").value(admin3))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                            )
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.house_number").boost(2.5f).query(house_number)
                                            )
                                    )
                            )
                    )
                    .size(recallSize)
                    .routing(routing)
                    .build();
            return request;
        }

        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q -> q
                        .bool(b -> b
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_1").value(admin1))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_2").value(admin2))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_3").value(admin3))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                        )
                                )
                        )
                )
                .size(recallSize)
                .routing(routing)
                .build();
        return request;
    }

    public static SearchRequest getMYRequest(PPSchema pp, String index, int recallSize) {
        String lang_code = Region.getLangCode(Region.MY);
        String admin2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String routing = admin2;
        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q -> q
                        .bool(b -> b
                                .filter(f -> f
                                        .term(t -> t.field("address.formatted_address").value(pp.getFormattedAddress(lang_code)))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                )
                        )
                )
                .size(recallSize)
                .routing(routing)
                .build();
        return request;
    }

    public static SearchRequest getMYRequest2(PPSchema pp, String index, int recallSize) {
        String lang_code = Region.getLangCode(Region.MY);
        String admin1 = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        String admin2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String routing = admin2;
        String house_number = pp.getHouseNumber();
        if (!"".equals(house_number)) {
//            pp HAS house number
            SearchRequest request = new SearchRequest.Builder().index(index)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_1").value(admin1))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_2").value(admin2))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                            )
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.house_number").boost(2.5f).query(house_number)
                                            )
                                    )
                            )
                    )
                    .size(recallSize)
                    .routing(routing)
                    .build();
            return request;
        }
        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q -> q
                        .bool(b -> b
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_1").value(admin1))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_2").value(admin2))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                        )
                                )
                        )
                )
                .size(recallSize)
                .routing(routing)
                .build();
        return request;
    }

    public static SearchRequest getBRRequest1(PPSchema pp, String index, int recallSize) {
        String lang_code = Region.getLangCode(Region.BR);
        String admin2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String routing = admin2;
        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q -> q
                        .bool(b -> b
                                .filter(f -> f
                                        .term(t -> t.field("address.formatted_address").value(pp.getFormattedAddress(lang_code)))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                )
                        )
                )
                .size(recallSize)
                .routing(routing)
                .build();
        return request;
    }

    public static SearchRequest getTWRequest1(PPSchema pp, String index, int recallSize) {
        String lang_code = Region.getLangCode(Region.TW);
        String admin2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String routing = admin2;
        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q -> q
                        .bool(b -> b
                                .filter(f -> f
                                        .term(t -> t.field("address.formatted_address").value(pp.getFormattedAddress(lang_code)))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                )
                        )
                )
                .size(recallSize)
                .routing(routing)
                .build();
        return request;
    }

    public static SearchRequest getSGRequest1(PPSchema pp, String index, int recallSize) {
        String lang_code = Region.getLangCode(Region.SG);
//        String admin2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String routing = Region.SG;
        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q -> q
                        .bool(b -> b
                                .filter(f -> f
                                        .term(t -> t.field("address.formatted_address").value(pp.getFormattedAddress(lang_code)))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                )
                        )
                )
                .size(recallSize)
                .routing(routing)
                .build();
        return request;
    }

    public static SearchRequest getBRRequest2(PPSchema pp, String index, int recallSize) {
        String lang_code = Region.getLangCode(Region.BR);
        String admin1 = pp.getAdmin_info().getAdmin_division().getAdmin_division_1().getValue();
        String admin2 = pp.getAdmin_info().getAdmin_division().getAdmin_division_2().getValue();
        String house_number = pp.getHouseNumber();
        String routing = admin2;
        if (!"".equals(house_number)) {
//            pp HAS house number
            SearchRequest request = new SearchRequest.Builder().index(index)
                    .query(q -> q
                            .bool(b -> b
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_1").value(admin1))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("address.admin_division_2").value(admin2))
                                    )
                                    .filter(f -> f
                                            .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                            )
                                    )
                                    .must(sd -> sd
                                            .match(m -> m
                                                    .field("address.house_number").boost(2.5f).query(house_number)
                                            )
                                    )
                            )
                    )
                    .size(recallSize)
                    .routing(routing)
                    .build();
            return request;
        }
        SearchRequest request = new SearchRequest.Builder().index(index)
                .query(q -> q
                        .bool(b -> b
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_1").value(admin1))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("address.admin_division_2").value(admin2))
                                )
                                .filter(f -> f
                                        .term(t -> t.field("info.place_type").value(pp.GetPlaceType()))
                                )
                                .should(sd -> sd
                                        .match(m -> m
                                                .field("address.partial_formatted_address").minimumShouldMatch("60%").boost(1f).fuzziness("AUTO").query(pp.getPartialFormattedAddress(lang_code))
                                        )
                                )
                        )
                )
                .size(recallSize)
                .routing(routing)
                .build();
        return request;
    }
}
