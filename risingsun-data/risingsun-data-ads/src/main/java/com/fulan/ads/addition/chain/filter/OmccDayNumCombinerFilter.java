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
public class OmccDayNumCombinerFilter extends AbstractFiledFilterProcessHandler {

    public OmccDayNumCombinerFilter() {
        this.filterTableNameSet.add("ZHLP_T002_CLAIM_DWS_CC_DAY_NUM");
    }

    @Override
    public Boolean filterHandler(String topic, String tableName, String rowKey, Map<String, String> context) {
        return true;
    }

    @Override
    public Map<String, String> transforDataHandler(String topic, String tableName, String rowKey, Map<String, String> context, String operationType) {
        String by_policy_num = StringUtils.defaultIfEmpty(context.get("by_policy_num"), "0");
        String by_regist_num = StringUtils.defaultIfEmpty(context.get("by_regist_num"), "0");
        String by_num = stringSum(by_policy_num, by_regist_num);

        String cb_regist_num = StringUtils.defaultIfEmpty(context.get("cb_regist_num"), "0");
        String cb_policy_num = StringUtils.defaultIfEmpty(context.get("cb_policy_num"), "0");
        String cb_num = stringSum(cb_regist_num, cb_policy_num);

        String ts_regist_num = StringUtils.defaultIfEmpty(context.get("ts_regist_num"), "0");
        String ts_policy_num = StringUtils.defaultIfEmpty(context.get("ts_policy_num"), "0");
        String ts_num = stringSum(ts_regist_num, ts_policy_num);

        String cb_3_regist_num = StringUtils.defaultIfEmpty(context.get("cb_3_regist_num"), "0");
        String cb_3_policy_num = StringUtils.defaultIfEmpty(context.get("cb_3_policy_num"), "0");
        String more_3_cb_rp_num = stringSum(cb_3_regist_num, cb_3_policy_num);

        context.put("by_num", by_num);
        context.put("cb_num", cb_num);
        context.put("ts_num", ts_num);
        context.put("more_3_cb_rp_num", more_3_cb_rp_num);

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
