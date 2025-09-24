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
public class ClaimDwdApprovedUnadjustedFilter extends AbstractFiledFilterProcessHandler {

    public  ClaimDwdApprovedUnadjustedFilter(){
        this.filterTableNameSet.add("ZHLP_T002_CLAIM_DWD_APPROVED_UNADJUSTED");
    }

    @Override
    public Boolean filterHandler(String topic,String tableName,String rowKey,Map<String, String> context) {
        String sumlossapproval = context.get("sumlossapproval");
        String endtime = context.get("endtime");
        boolean isfilter = false;
        if(StringUtils.isNotEmpty(sumlossapproval)
                && StringUtils.isNotEmpty(endtime)){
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
