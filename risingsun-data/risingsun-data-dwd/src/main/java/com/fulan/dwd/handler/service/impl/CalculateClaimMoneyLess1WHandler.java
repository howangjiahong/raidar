package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;

import java.math.BigDecimal;

/**
 * 万下未决
 * 当报案为混保交强和商业时,交强险的估损金额 + 商业险的估损金额 = 最终估损金额
 * wz
 */
public class CalculateClaimMoneyLess1WHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        String claim_money = StringUtils.defaultIfBlank(params[0][0], "0");


        BigDecimal less1W_sign = new BigDecimal("10000");
        BigDecimal money = new BigDecimal(claim_money);

        String less1wType = "0";
        int more0 = money.compareTo(new BigDecimal("0"));
        int less10000 = money.compareTo(less1W_sign);
        if (more0 > 0 && less10000 < 0) {
            less1wType = "1";
        }
        return less1wType;
    }

}
