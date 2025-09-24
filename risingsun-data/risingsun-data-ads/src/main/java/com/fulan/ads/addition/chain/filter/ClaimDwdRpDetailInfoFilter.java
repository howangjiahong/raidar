package com.fulan.ads.addition.chain.filter;

import com.fulan.ads.addition.chain.AbstractFiledFilterProcessHandler;
import org.apache.commons.lang3.StringUtils;
import java.util.Map;

/**
 * @CLASSNAME ClaimDwdRpDetailInfoFilter
 * @DESCRIPTION 过滤日期格式不符合的数据
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/10/30 18:41
 * @VSERSION 1.0
 **/
public class ClaimDwdRpDetailInfoFilter extends AbstractFiledFilterProcessHandler {

    public  ClaimDwdRpDetailInfoFilter(){
        this.filterTableNameSet.add("ZHLP_T002_CLAIM_DWD_RP_DETAIL_INFO");
    }

    @Override
    public Boolean filterHandler(String topic, String tableName,String rowKey, Map<String, String> context) {
        return true;
    }

    @Override
    public Map<String, String> transforDataHandler(String topic, String tableName, String rowKey, Map<String, String> context, String operationType) {
        String statisticTime = context.get("statistic_time");
        if(StringUtils.isNotEmpty(statisticTime) && statisticTime.length()>10){
            statisticTime = statisticTime.substring(0,10);
            context.put("statistic_time",statisticTime);
        }
        return context;
    }

    @Override
    public String transforTableNameHandler(String topic, String tableName, String rowKey, Map<String, String> context) {
        return tableName;
    }

    @Override
    public void removeHandler(String topic, String tableName, String rowKey, Map<String, String> context) {

    }

    @Override
    public boolean returnEmpty(String lastTableName, Map<String, String> transForDataMap, Map<String, String> context) {
        String scnPrplregist = context.get("scn_tab_clmbusi_prplregist_prplregist");
        if(StringUtils.isEmpty(scnPrplregist)){
            return true;
        }
        return false;
    }
}
