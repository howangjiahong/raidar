package com.fulan.ads.addition.chain.filter;

import com.fulan.ads.addition.chain.AbstractFiledFilterProcessHandler;
import org.apache.commons.lang.StringUtils;
import java.util.Map;

/**
 * @CLASSNAME ClaimDwdApprovedUnadjustedFilter
 * @DESCRIPTION 核损待理算数据同步过滤
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/10/27 10:52
 * @VSERSION 1.0
 **/
public class OmccRpNumCombinerFilter extends AbstractFiledFilterProcessHandler {

    public OmccRpNumCombinerFilter(){
        this.filterTableNameSet.add("ZHLP_T002_CLAIM_DWS_CC_RP_NUM");
    }

    @Override
    public Boolean filterHandler(String topic,String tableName,String rowKey,Map<String, String> context) {
        return true;
    }

    @Override
    public Map<String, String> transforDataHandler(String topic, String tableName, String rowKey, Map<String, String> context, String operationType) {
        String cb_retention_regist_num = StringUtils.defaultIfEmpty(context.get("cb_retention_regist_num"),"0");
        String cb_retention_policy_num = StringUtils.defaultIfEmpty(context.get("cb_retention_policy_num"),"0");
        String cb_retention_num = stringSum(cb_retention_regist_num,cb_retention_policy_num);

        String by_retention_regist_num = StringUtils.defaultIfEmpty(context.get("by_retention_regist_num"),"0");
        String by_retention_policy_num = StringUtils.defaultIfEmpty(context.get("by_retention_policy_num"),"0");
        String by_retention_num = stringSum(by_retention_regist_num,by_retention_policy_num);

        String ts_retention_regist_num = StringUtils.defaultIfEmpty(context.get("ts_retention_regist_num"),"0");
        String ts_retention_policy_num = StringUtils.defaultIfEmpty(context.get("ts_retention_policy_num"),"0");
        String ts_retention_num = stringSum(ts_retention_regist_num,ts_retention_policy_num);

        context.put("cb_retention_num",cb_retention_num);
        context.put("by_retention_num",by_retention_num);
        context.put("ts_retention_num",ts_retention_num);

        return context;
    }

    @Override
    public String transforTableNameHandler(String topic, String tableName, String rowKey, Map<String, String> context) {
        return tableName;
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
