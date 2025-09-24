package com.fulan.dwd.handler.service.impl;

import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang.StringUtils;

import java.math.BigDecimal;

public class UnadjustedLossfeetypeHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {

        String lossfeetype_bi = params[0][0];
        String lossfeetype_ci = params[1][0];
        String sumlossapproval = params[2][0];


        if(StringUtils.isEmpty(sumlossapproval)){
            return "0";
        }

        if("1".equals(lossfeetype_ci) || "1".equals(lossfeetype_bi)){
            return "1";
        }
        //交强为空、商业都为空，为非人伤
        return "0";
    }

    public static void main(String[] args) {

        BigDecimal bigDecimal = new BigDecimal("");
        System.out.println(bigDecimal);
    }
}
