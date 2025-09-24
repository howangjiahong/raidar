package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/**
 * 万下未决
 * 当报案为混保交强和商业时,交强险的估损金额 + 商业险的估损金额 = 最终估损金额
 * wz
 */
public class CalculateClaimTypeHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        String bi_claim_type = params[0][0];
        String ci_claim_type = params[1][0];

        List<String> prplclaimLossfeetypeList = new ArrayList<>();
        prplclaimLossfeetypeList.add(bi_claim_type);
        prplclaimLossfeetypeList.add(ci_claim_type);


        if (prplclaimLossfeetypeList.contains("1")) {
            return "1";
        } else if (prplclaimLossfeetypeList.contains("2")) {
            return "2";
        } else if (prplclaimLossfeetypeList.contains("3")) {
            return "3";
        }else{
            return "0";
        }
    }


}
