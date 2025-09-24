package com.fulan.ads.addition.chain.filter;

import com.fulan.ads.addition.chain.AbstractFiledFilterProcessHandler;
import org.apache.commons.lang3.StringUtils;
import java.util.Map;

/**
 * @CLASSNAME ClaimDwdMaxSurveyUserSignFilter
 * @DESCRIPTION TODO
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/12/16 18:52
 * @VSERSION 1.0
 **/
public class ClaimDwdMaxSurveyUserSignFilter extends AbstractFiledFilterProcessHandler {

    public  ClaimDwdMaxSurveyUserSignFilter(){
        this.filterTableNameSet.add("ZHLP_T002_CLAIM_DWD_MAX_SURVEY_USER_SIGN");
    }

    @Override
    public Boolean filterHandler(String topic, String tableName, String rowKey, Map<String, String> context) {
        return true;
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
        context.entrySet().removeIf(m ->
                m.getKey().startsWith("urc_check_")
        );
    }

    @Override
    public boolean returnEmpty(String lastTableName, Map<String, String> transForDataMap, Map<String, String> context) {
        String scbPrpduser=context.get("scn_tab_clmbusi_prpduser_prpduser");
        if(StringUtils.isEmpty(scbPrpduser)){
            return true;
        }
        return false;
    }
 }
