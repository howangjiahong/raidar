package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import java.util.Arrays;

/**
 * @CLASSNAME EnmuContainHandler
 * @DESCRIPTION 枚举值集合判定
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/1/11 15:40
 * @VSERSION 1.0
 **/
public class EnmuContainHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
       String[] enmus = params[0];
       String value = params[1][0];
       String checkResult = params[2][0];
       String elseResult = params[3][0];
       if(enmus == null || enmus.length==0){
           return Constants.SPACE;
       }
       boolean result= Arrays.stream(enmus).anyMatch(str -> str.equals(value));
       if(result){
           return checkResult;
       }
        return elseResult;
    }
}
