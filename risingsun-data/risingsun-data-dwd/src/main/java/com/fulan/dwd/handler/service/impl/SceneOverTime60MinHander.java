package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang.StringUtils;

/**
 * 现场报案60分钟超时
 * 到达现场时间大于60分钟   返回1
 */

public class SceneOverTime60MinHander extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        String taskCheckRegistNo = params[0][0];
        String isnoscene = params[1][0];
        String canceldate = params[2][0];
        String sceneregistfalg = params[3][0];
        String report_time = params[4][0];
        String arrive_time = params[5][0];
        String scene_type = params[6][0];


        if (StringUtils.isNotEmpty(taskCheckRegistNo)) {
            if (StringUtils.isEmpty(canceldate)
                    && "1".equals(sceneregistfalg)
                    && "0".equals(isnoscene)
                    && "2".equals(scene_type)
                    && StringUtils.isNotEmpty(arrive_time)) {
                long report_timestamp = DateUtil.cString2Timestamp(report_time, DateUtil.PATTERN_DATE_TIME).getTime();
                long arrive_timestamp = DateUtil.cString2Timestamp(arrive_time, DateUtil.PATTERN_DATE_TIME).getTime();
                boolean is_over_time = arrive_timestamp - report_timestamp > 60 * 60 * 1000;
                if (is_over_time == false) {
                    return "0";
                } else {
                    return "1";
                }
            }
        }
        return Constants.SPACE;

    }

    public static void main(String[] args) {
        PhysicalRecord physicalRecord = new PhysicalRecord();
        SceneOverTime60MinHander ss = new SceneOverTime60MinHander();
        String[][] params = {{"001"}, {"0"}, {""},{"1"}, {"2021-01-15 13:50:00"},{"2021-01-15 14:30:00"}, {"2"}};
        String result = ss.executeHandlerMethod(physicalRecord, params);
        System.out.println(result);

    }
}
