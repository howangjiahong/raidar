package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang.StringUtils;

/**
 * 第一现场查勘案件（24H内）
 * 2022-01-11 需求修改，页面查勘率要大于60MIN到达现场率，二者分母保持一致
 *
 */

public class CheckFristDayHander extends AbstractSpecialHandler {


    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        String taskCheckRegistNo = params[0][0];
        String isnoscene = params[1][0];
        String canceldate = params[2][0];
        String sceneregistfalg = params[3][0];
        String report_time = params[4][0];
        String arrive_time = params[5][0];
        String scene_type = params[6][0];
        String isonlinecase = params[7][0];


        if (StringUtils.isNotEmpty(taskCheckRegistNo)) {
            if (StringUtils.isEmpty(canceldate)
                    && "1".equals(sceneregistfalg)
                    && "0".equals(isnoscene)
                    && "2".equals(scene_type)
                    && StringUtils.isNotEmpty(arrive_time)
                    && !"1".equals(isonlinecase)) {
                arrive_time = arrive_time.substring(0,10);
                report_time = report_time.substring(0,10);
                boolean isSame = StringUtils.equals(arrive_time, report_time);
                if (isSame) {
                    return "1";
                }else{
                    return "0";
                }
            }

        }
        return Constants.SPACE;

    }

    public static void main(String[] args) {
        PhysicalRecord physicalRecord = new PhysicalRecord();
        CheckFristDayHander ss = new CheckFristDayHander();
        String[][] params = {{"001"}, {"2021-01-15 13:50:00"}, {"1"},{"2"}, {"001"},{"2021-01-16 13:30:00"}};
        String result = ss.executeHandlerMethod(physicalRecord, params);
        System.out.println(result);

    }
}
