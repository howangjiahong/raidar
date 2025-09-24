package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.StringUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;

import java.math.BigDecimal;

/**
 * 当报案为混保交强和商业时,交强险的估损金额 + 商业险的估损金额 = 最终估损金额
 * wz
 */
public class AdditionSumclaimHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        String damageflag_BI = params[0][0];
        String endcasedate_BI = params[1][0];
        String recancelflag_BI = params[2][0];
        String sumclaim_BI = StringUtils.defaultIfBlank(params[3][0],"0");

        String damageflag_CI = params[4][0];
        String endcasedate_CI = params[5][0];
        String recancelflag_CI = params[6][0];
        String sumclaim_CI = StringUtils.defaultIfBlank(params[7][0],"0");

        BigDecimal result = new BigDecimal("0");
        boolean ifcompliance = false;
        if(StringUtils.isNotEmpty(damageflag_BI)
                && StringUtils.isEmpty(endcasedate_BI)
                && StringUtils.isEmpty(recancelflag_BI)){

            result = result.add(new BigDecimal(sumclaim_BI));
            ifcompliance = true;
        }
        if(StringUtils.isNotEmpty(damageflag_CI)
                && StringUtils.isEmpty(endcasedate_CI)
                && StringUtils.isEmpty(recancelflag_CI)){
            result = result.add(new BigDecimal(sumclaim_CI));
            ifcompliance = true;
        }
        if(ifcompliance){
            return result.toString();
        }
        return Constants.SPACE;
    }
}
