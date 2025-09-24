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
public class CalculateClaimMoneyHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        String bi_claim_money = StringUtils.defaultIfBlank(params[0][0], "0");
        String ci_claim_money = StringUtils.defaultIfBlank(params[1][0], "0");


        BigDecimal claim_money = new BigDecimal("0");


        claim_money = claim_money.add(new BigDecimal(bi_claim_money));
        claim_money = claim_money.add(new BigDecimal(ci_claim_money));


        return claim_money.toString();

    }
}
