package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.util.DateUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang.StringUtils;

/**
 * 现场报案调度是线上，查勘时是线下标识
 *
 */

public class ScheduleOnlineCheckOfflineHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {

        String schedule_registno = params[0][0];
        String check_registno = params[1][0];
        String main_registno = params[2][0];


        if(StringUtils.isEmpty(check_registno)||StringUtils.isEmpty(schedule_registno)){
            return "";
        }
        //当且仅当案件表registno=check_registno=schedule_registno
       if (schedule_registno.equals(check_registno)&&check_registno.equals(main_registno)) {
           return "1";
       }
        return "0";
    }
}
