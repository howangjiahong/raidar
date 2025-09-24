package com.fulan.ods.addition.max;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.model.SourceRecord;
import scala.Tuple2;
import java.util.Date;

/**
 * @CLASSNAME MaxTimeForObdGps
 * @DESCRIPTION 在线车辆的最新经纬度信息
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/16 10:29
 * @VSERSION 1.0
 **/
public class MaxTimeForObdGpsHandler extends AbstractMaxCreationProcessHandler {

    public MaxTimeForObdGpsHandler(){
        this.sysCode="OBD";
        this.sourceTableName="GPS";
        this.maxTableName="MAX_GPS";
    }
    @Override
    public Boolean filterHandler(SourceRecord requestSource) {
        return true;
    }

    @Override
    public Tuple2<String, String> createMaxScn(SourceRecord requestSource) {
        String createtime = requestSource.getColumnValue("time");
        String seqId = requestSource.getColumnValue(Constants.SEQ_ID);;//requestSource.getOriMessage().getSeqId();
        if(StringUtil.isEmpty(createtime)){
            createtime= Constants.BEG_TM_DEFTVAL;
        }
        Tuple2<String, String> scnInfo=null;
        if(StringUtil.isEmpty(createtime)){
            scnInfo=scnGenerateService.createScn_general("!!", "!!", requestSource.getOriMessage().getPriority());
        }
        else{
            scnInfo=scnGenerateService.createScn_general(createtime, seqId, requestSource.getOriMessage().getPriority());
        }
        return scnInfo;
    }
}
