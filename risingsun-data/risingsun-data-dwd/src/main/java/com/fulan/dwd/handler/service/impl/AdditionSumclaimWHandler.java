package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;

import java.math.BigDecimal;

/**
 * 当报案为混保交强和商业时,交强险的估损金额 + 商业险的估损金额 = 最终估损金额
 * wz
 */
public class AdditionSumclaimWHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        String endcasedate_BI = params[0][0];
        String sumclaim_BI = StringUtils.defaultIfBlank(params[1][0],"0");
        String endcasedate_CI = params[2][0];
        String sumclaim_CI = StringUtils.defaultIfBlank(params[3][0],"0");
        if(StringUtils.isNotEmpty(endcasedate_BI) && StringUtils.isNotEmpty(endcasedate_CI)){
            return Constants.SPACE;
        }
        BigDecimal result = new BigDecimal("0");
        if(StringUtils.isEmpty(endcasedate_BI)){
            result = result.add(new BigDecimal(sumclaim_BI));
        }
        if(StringUtils.isEmpty(endcasedate_CI)){
            result = result.add(new BigDecimal(sumclaim_CI));
        }
        return String.valueOf(result);
    }
}
