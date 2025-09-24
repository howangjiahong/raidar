package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.util.DateUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang.StringUtils;

/**
 * 现场报案当天到达
 * 当天到达现场   返回1
 */

public class SceneArriveSameDayHander extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {

        String isSurvey = params[0][0];
        String report_date = params[1][0];
        String arrive_time = params[2][0];
        String scene_type = params[3][0];

        if("1".equals(isSurvey) && "2".equals(scene_type)&&StringUtils.isNotEmpty(arrive_time)){
            arrive_time = arrive_time.substring(0,10);
            boolean isSame = StringUtils.equals(arrive_time,report_date);
            if(isSame){
                return "1";
            }
        }
        return "0";
    }

    public static void main(String[] args) {
        PhysicalRecord physicalRecord = new PhysicalRecord();
        SceneArriveSameDayHander ss = new SceneArriveSameDayHander();
        String[][] params = {{"2021-01-15 13:00:00"},{"2021-01-16 14:20:00"}};
        String result = ss.executeHandlerMethod(physicalRecord,params);
        System.out.println(result);

    }
}
