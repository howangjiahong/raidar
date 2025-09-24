package com.fulan.dwd.handler.service.impl;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.dwd.handler.service.AbstractSpecialHandler;
import com.fulan.dwd.model.PhysicalRecord;
import org.apache.commons.lang.StringUtils;
import java.text.SimpleDateFormat;
import java.util.Date;

/**
 * @CLASSNAME TimetampToDateHandler
 * @DESCRIPTION 将时间戳转为日期格式
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/21 20:48
 * @VSERSION 1.0
 **/
public class TimestampToDateHandler extends AbstractSpecialHandler {
    @Override
    public String executeHandlerMethod(PhysicalRecord physicalRecord, String[]... params) {
      String timestamp = params[0][0];
      String type = params[1][0];
      if(StringUtils.isEmpty(timestamp) || StringUtils.isEmpty(type)){
          return Constants.SPACE;
      }
      return timeStamp2Date(timestamp,type);
    }

    private String timeStamp2Date(String seconds,String format) {
        if(seconds == null || seconds.isEmpty() || seconds.equals("null")){
            return Constants.SPACE;
        }
        if(format == null || format.isEmpty()) format = DateUtil.PATTERN_DATE_TIME;
        SimpleDateFormat sdf = new SimpleDateFormat(format);
        return sdf.format(new Date(Long.valueOf(seconds+"000")));
    }

}
