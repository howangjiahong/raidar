package com.fulan.ads.addition.chain.filter;

import com.fulan.ads.addition.chain.AbstractFiledFilterProcessHandler;
import org.apache.commons.lang.StringUtils;

import java.util.Map;

/**
 * @CLASSNAME ClaimDwdUndecidedLess1WFilter
 * @DESCRIPTION 万下未决数据同步过滤
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/10/27 10:52
 * @VSERSION 1.0
 **/
public class ClaimDwdUndecidedLess1WFilter extends AbstractFiledFilterProcessHandler {

    public ClaimDwdUndecidedLess1WFilter(){
        this.filterTableNameSet.add("ZHLP_T002_CLAIM_DWD_UNDECIDED_LESS1W");
    }

    @Override
    public Boolean filterHandler(String topic,String tableName,String rowKey,Map<String, String> context) {
        String claimdate = context.get("claimdate");
        String less1wType = context.get("less1wType");
        boolean isfilter = false;
        if(StringUtils.isNotEmpty(claimdate)
                && "1".equals(less1wType)){
            isfilter = true;
        }
        return isfilter;
    }

    @Override
    public Map<String, String> transforDataHandler(String topic, String tableName, String rowKey, Map<String, String> context, String operationType) {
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
        return false;
    }
}
