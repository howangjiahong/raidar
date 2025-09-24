package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang3.StringUtils;

/**
 * @CLASSNAME CcOnlineUserCode
 * @DESCRIPTION 在线人员工号
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/4/8 20:29
 * @VSERSION 1.0
 **/
public class CcOnlineUserCodeHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
       String appUserCode =  params[0][0];
       String onlineUserCode =  params[1][0];
       if(StringUtils.isNotEmpty(appUserCode)){
           return appUserCode;
       }else if(StringUtils.isNotEmpty(onlineUserCode)){
           return onlineUserCode;
       }
        return Constants.SPACE;
    }
}
