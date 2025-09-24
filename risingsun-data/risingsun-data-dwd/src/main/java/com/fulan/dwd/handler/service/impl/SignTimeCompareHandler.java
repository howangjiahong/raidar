package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang.StringUtils;

/**
 * @CLASSNAME SignTimeCompareHandler
 * @DESCRIPTION 签到时间获取
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/3/12 10:11
 * @VSERSION 1.0
 **/
public class SignTimeCompareHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        String appSignTime = params[0][0];
        String onlineSignTime = params[1][0];

        if(StringUtils.isNotEmpty(appSignTime) && StringUtils.isNotEmpty(onlineSignTime)){
            return appSignTime;
        }else if(StringUtils.isNotEmpty(appSignTime)){
            return appSignTime;
        }else if(StringUtils.isNotEmpty(onlineSignTime)){
            return onlineSignTime;
        }
        return Constants.SPACE;
    }
}
