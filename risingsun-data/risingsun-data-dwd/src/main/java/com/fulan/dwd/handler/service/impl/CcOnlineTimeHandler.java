package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;

/**
 * @CLASSNAME CcOnlineTimeHandler
 * @DESCRIPTION
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/4/8 20:34
 * @VSERSION 1.0
 **/
public class CcOnlineTimeHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        String appOperateTime = params[0][0];
        String appOperateType = params[1][0];
        String onlineOperateTime = params[2][0];
        String onlineOperateType = params[3][0];

        if ("0".equals(appOperateType) && "0".equals(onlineOperateType)) {
            if (appOperateTime.compareTo(onlineOperateTime) <= 0) {
                return appOperateTime;
            } else {
                return onlineOperateTime;
            }
        } else if ("0".equals(onlineOperateType)) {
            return onlineOperateTime;
        }else if("0".equals(appOperateType)) {
            return appOperateTime;
        }
     return Constants.SPACE;
    }
}
