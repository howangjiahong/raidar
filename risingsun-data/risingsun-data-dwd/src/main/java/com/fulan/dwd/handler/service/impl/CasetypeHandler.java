package com.fulan.dwd.handler.service.impl;

import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang.StringUtils;

/**
 * @CLASSNAME CasetypeHandler
 * @DESCRIPTION 案件状态
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/19 11:57
 * @VSERSION 1.0
 **/
public class CasetypeHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
       String canceldate = params[0][0];
       if(StringUtils.isEmpty(canceldate)){
           return "0";
       }
        return "1";
    }
}
