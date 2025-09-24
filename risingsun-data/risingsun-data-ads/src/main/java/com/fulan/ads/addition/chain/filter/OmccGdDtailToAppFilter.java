package com.fulan.ads.addition.chain.filter;

import com.fulan.ads.addition.chain.AbstractFiledFilterProcessHandler;
import com.fulan.core.base.constants.Constants;
import org.apache.commons.lang.StringUtils;

import java.util.Map;

/**
 * @CLASSNAME ClaimDwdApprovedUnadjustedFilter
 * @DESCRIPTION 核损待理算数据同步过滤
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/10/27 10:52
 * @VSERSION 1.0
 **/
public class OmccGdDtailToAppFilter extends AbstractFiledFilterProcessHandler {

    public OmccGdDtailToAppFilter(){
        this.filterTableNameSet.add("ZHLP_T002_CLAIM_DWD_CC_GD_DETAIL_INFO");
    }

    @Override
    public Boolean filterHandler(String topic,String tableName,String rowKey,Map<String, String> context) {
        return true;
    }

    @Override
    public Map<String, String> transforDataHandler(String topic, String tableName, String rowKey, Map<String, String> context, String operationType) {
        String call_request = context.get("call_request");
        String detail_type = context.get("detail_type");
        String remindtimes = context.get("remindtimes");
        if ("BY".equals(call_request)){
            context.put("by_type",detail_type);
            context.put("by_num",remindtimes);
            context.remove("fact_reason");//去掉投诉原因字段
        }
        if ("CB".equals(call_request)){
            context.put("cb_type",detail_type);
            context.put("cb_num",remindtimes);
            context.remove("fact_reason");//去掉投诉原因字段
        }
        if ("TS".equals(call_request)){
            context.put("ts_type",detail_type);
            context.put("ts_num",remindtimes);
        }
        return context;
    }

    @Override
    public String transforTableNameHandler(String topic, String tableName, String rowKey, Map<String, String> context) {
        String call_request = context.get("call_request");
        String lastTableName = "";
        switch(call_request){
            case "BY": lastTableName = "CLAIM_DWD_CC_BYGD_DETAIL_INFO";break;
            case "CB": lastTableName = "CLAIM_DWD_CC_CBGD_DETAIL_INFO";break;
            case "TS": lastTableName = "CLAIM_DWD_CC_TSGD_DETAIL_INFO";break;
            default:break;
        }
        return lastTableName;
    }

    @Override
    public void removeHandler(String topic, String tableName, String rowKey, Map<String, String> context) {
        context.entrySet().removeIf(m ->
                m.getKey().startsWith("gd_no_")
                        || m.getKey().startsWith("regist_no_")
                        || m.getKey().startsWith("call_request_")
                        || m.getKey().startsWith("cur_nodecode_")
                        || m.getKey().startsWith("remindtimes_")
                        || m.getKey().startsWith("gd_insert_time_")
                        || m.getKey().startsWith("risk_code_")
        );
    }

    @Override
    public boolean returnEmpty(String lastTableName, Map<String, String> transForDataMap, Map<String, String> context) {
        return false;
    }

}
