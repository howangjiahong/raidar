package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.hbase.util.PrintLogUtil_V2;
import org.apache.commons.lang3.StringUtils;

import java.math.BigDecimal;

/**
 * 万下未决
 * 当报案为混保交强和商业时,立案时间选小的
 * wz
 */
public class CalculateClaimDateHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {

        String regist_BI = params[0][0];
        String damageflag_BI = params[1][0];
        String endcasedate_BI = params[2][0];
        String recancelflag_BI = params[3][0];
        String bi_claim_date = params[4][0];

        String regist_CI = params[5][0];
        String damageflag_CI = params[6][0];
        String endcasedate_CI = params[7][0];
        String recancelflag_CI = params[8][0];
        String ci_claim_date = params[9][0];

//        PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "CalculateClaimDateHandler", "BI:"+regist_BI+"|"+damageflag_BI+"|"+endcasedate_BI+"|"+recancelflag_BI+"|"+bi_claim_date);
//        PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "CalculateClaimDateHandler", "CI:"+regist_CI+"|"+damageflag_CI+"|"+endcasedate_CI+"|"+recancelflag_CI+"|"+ci_claim_date);
//        PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "CalculateClaimDateHandler", "BI_CLAIM_DATE:"+bi_claim_date+",CI_CLAIM_DATE:"+ci_claim_date);
//


        //立案时间都不为空，返回较小的时间
        if (StringUtils.isNotEmpty(bi_claim_date)&&StringUtils.isNotEmpty(ci_claim_date)){
            String claim_date = bi_claim_date.compareTo(ci_claim_date)>=0?bi_claim_date:ci_claim_date;
//            PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "CalculateClaimDateHandler", "BICI_RETURN:"+claim_date);

            return claim_date;
        }
        if (StringUtils.isNotEmpty(bi_claim_date)){
//            PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "CalculateClaimDateHandler", "BI_RETURN:"+bi_claim_date);

            return bi_claim_date;
        }
        if  (StringUtils.isNotEmpty(ci_claim_date)){
//            PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "CalculateClaimDateHandler", "CI_RETURN:"+ci_claim_date);
            return ci_claim_date;

        }else{
//            PrintLogUtil_V2.println_monitor("-----------------------------------DWD", "CalculateClaimDateHandler", "NULL:");

            return Constants.SPACE;

        }

    }


    public static void main(String[] args) {
        CalculateClaimDateHandler handler = new CalculateClaimDateHandler();
        String[][] params = {{"2022-4-20  8:48:36"},{"2022-5-20  8:48:36"}};
        String value = handler.executeHandlerMethod(null, params);
        System.out.println(value);

    }

}
