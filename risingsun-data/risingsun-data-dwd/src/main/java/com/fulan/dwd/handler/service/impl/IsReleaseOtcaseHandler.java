package com.fulan.dwd.handler.service.impl;

import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang.StringUtils;
import java.util.Arrays;
import java.util.List;

/**
 * @CLASSNAME IsReleaseOtcaseHandler
 * @DESCRIPTION @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/19 15:44
 * @VSERSION 1.0
 **/
public class IsReleaseOtcaseHandler extends AbstractSpecialHandler {

    final private List<String> reporttypeList = Arrays.asList("01","02","03","04","07","08","09","16","17","18","19","23");
    /**
    现场超时解除标志,1为已经解除,0为还在超时状态
     */
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
        String isonlinecase = params[0][0];
        String sceneregistfalg = params[1][0];
        String arriveTime = params[2][0];
        String checkdate = params[3][0];
        String canceldate = params[4][0];
        String taskRegistno = params[5][0];
        String isnoscene = params[6][0];
        String reporttype = params[7][0];
        String is_arrive = params[8][0];

        if (StringUtils.isNotEmpty(taskRegistno)
                && !"1".equals(isonlinecase)
                && "1".equals(sceneregistfalg)
                && StringUtils.isEmpty(canceldate)
                && StringUtils.isEmpty(is_arrive)
                && StringUtils.isEmpty(checkdate)
                && "0".equals(isnoscene)
                && StringUtils.isNotEmpty(reporttype)
                && reporttypeList.contains(reporttype)) {
            return "0";
        }
        return "1";
    }

    public static void main(String[] args) {
        String[][] parms = {{"2"}, {"1"}, {"2020-10-31 16:50:00"},{""},{"2020-10-31 16:50:00"}, {"2020-11-06 19:14:00"}};
        PhysicalRecord physicalRecord = new PhysicalRecord();
        String result = new IsReleaseOtcaseHandler().executeHandlerMethod(physicalRecord,parms);
        System.out.println(result);
    }

}
