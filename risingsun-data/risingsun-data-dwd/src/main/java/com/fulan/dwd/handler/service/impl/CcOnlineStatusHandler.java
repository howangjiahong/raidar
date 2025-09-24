package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang.StringUtils;

/**
 * @CLASSNAME CcOnlineStatusHandler
 * @DESCRIPTION 判定CC系统最终签到状态
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/1/28 9:16
 * @VSERSION 1.0
 **/
public class CcOnlineStatusHandler  extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        String appOnlineSign = params[0][0];
        String onlineSign = params[1][0];

        if(StringUtils.isEmpty(appOnlineSign) && StringUtils.isEmpty(onlineSign)){
            return Constants.SPACE;
        }else if("0".equals(appOnlineSign) || "0".equals(onlineSign)){
            return "1";
        }
        return "0";
    }
}
