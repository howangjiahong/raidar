package com.fulan.ods.addition.max;

import com.fulan.core.base.constants.Constants;
import com.fulan.ods.model.SourceRecord;
import scala.Tuple2;
/**
 * @CLASSNAME MaxCcDutyAreaHandler
 * @DESCRIPTION 将排班区域数据进行缩小,提升查询关联速度
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/3/23 20:49
 * @VSERSION 1.0
 **/
public class MiddleCcDutyAreaHandler extends AbstractMaxCreationProcessHandler{

    @Override
    public Boolean filterHandler(SourceRecord requestSource) {
        String line_id =requestSource.getColumnValue("line_id");
        if(!"1".equals(line_id)){
            return false;
        }
        return true;
    }

    @Override
    public Tuple2<String, String> createMaxScn(SourceRecord requestSource) {
        String scn = requestSource.getScn();
        String seqId = requestSource.getColumnValue(Constants.SEQ_ID);
        Tuple2<String, String> scnInfo =scnGenerateService.createScn_general(scn, seqId, requestSource.getOriMessage().getPriority());
        return scnInfo;
    }
}
