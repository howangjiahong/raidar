package com.fulan.ods.addition.max;

import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.DateUtil;
import com.fulan.core.base.util.StringUtil;
import com.fulan.ods.model.SourceRecord;
import org.apache.commons.lang.StringUtils;
import scala.Tuple2;
import java.util.Date;

/**
 * @CLASSNAME MaxTEdfTaskByEndTimeHandler
 * @DESCRIPTION  --验车验件
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/3/15 18:18
 * @VSERSION 1.0
 **/
public class MaxTEdfTaskByEndTimeHandler  extends AbstractMaxCreationProcessHandler{

    public MaxTEdfTaskByEndTimeHandler(){
        this.sysCode="CLMBUSI";
        this.sourceTableName="T_EDF_TASK";
        this.maxTableName="MAX_TEDF_TASK_ENDTIME";
    }

    @Override
    public Boolean filterHandler(SourceRecord requestSource) {
        String filterColumnValue = requestSource.getColumnValue("taskcatalog");
        if (StringUtils.isEmpty(filterColumnValue)) {
            return false;
        }
        if (filterColumnValue.equals("CarComponent")) {
            return true;
        }
        return false;
    }

    @Override
    public Tuple2<String, String> createMaxScn(SourceRecord requestSource) {
        String endtime=requestSource.getColumnValue("endtime");
        String seqId = requestSource.getOriMessage().getSeqId();
        if(StringUtil.isEmpty(endtime)){
            endtime= Constants.BEG_TM_DEFTVAL;
        }
        Tuple2<String, String> scnInfo=null;
        if(StringUtil.isEmpty(endtime)){
            scnInfo=scnGenerateService.createScn_general("!!", "!!", requestSource.getOriMessage().getPriority());
        }
        else{
            Date createDate= DateUtil.dateUnified(endtime);
            Long time=createDate.getTime();
            scnInfo=scnGenerateService.createScn_general(time.toString(), seqId, requestSource.getOriMessage().getPriority());
        }
        return scnInfo;
    }
}
