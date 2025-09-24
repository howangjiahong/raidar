package com.fulan.dws.observer.service;

import com.fulan.core.base.constants.Constants;
import com.fulan.hbase.dao.IBaseDao;
import com.fulan.hbase.dao.impl.BaseHBaseDaoImpl;
import org.apache.commons.lang.StringUtils;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.HashMap;
import java.util.Map;

/**
 * @CLASSNAME EarlyWarningOfMajorCasesServiceImpl
 * @DESCRIPTION 大案预警
 * @AUTHOR Yunxuan.Fan
 * @DATE 2020/9/19 16:56
 * @VSERSION 1.0
 **/
public class EarlyWarningOfMajorCasesServiceImpl {

    private  String EARLY_WARNING_CODE_TABLENAME = Constants.SOURCE_PARTION+"CLMBUSI_EARLY_WARNING_CODE";
    private IBaseDao iBaseDao = new BaseHBaseDaoImpl();
    /**
     * @Author Yunxuan.Fan
     * @Description //1.大案预警是否解除
     *                2.大案界定
     * @Date 17:36 2020/9/19
     * @Param [loss_person_num, max_claim_amt, operatetimeforhis]
     * @return java.util.Map<java.lang.String,java.lang.String>
     **/
    public Map<String,String> getEarlyWarningCode(String loss_person_num,String max_claim_amt,String operatetimeforhis,String report_time,String claim_time){
        Map<String,String> earlyWarningCodeMap = new HashMap<>();
        /*
         * 【总公司】预警阀值  001
            报案案件涉及5人及以上人伤（报案环节取伤者数量），或查勘提交时，立案时汇总金额大于100W以上时，做出大案预警。
            loss_person_num>=5  ,max_claim_amt>=100w
            is_com_1_case
            *
            【分公司】预警阀值 002
             报案案件涉及3人及以上人伤（报案环节取伤者数量），或查勘提交时，立案时汇总金额大于10W以上时，做出大案预警。
             loss_person_num>=3  ,max_claim_amt>=10w
             is_com_2_case

            【中支】预警阀值 003
             查勘提交时，立案时汇总金额大于3w以上时，做出大案预警。
             max_claim_amt >=3w
             is_com_3_case
         *
         *
         */
        String[] warningCodeList = new String[]{"001","002","003"};
        Arrays.stream(warningCodeList).forEach(code->{
            //判断案件是否是大案的判断字段名字
            String warningName = "is_com_"+Integer.parseInt(code)+"_case";
            //大案的统计时间名字
            String statistical_time_name = "is_com_"+Integer.parseInt(code)+"_case_time";
            String statistical_time_value = Constants.EMPTY_STR;
            Map<String,String> controllingCompanyMap = iBaseDao.getRowMapByRowkey(EARLY_WARNING_CODE_TABLENAME,code);
            String loss_person_num_warning_code = controllingCompanyMap.get("loss_person_num_warning_code");
            String max_claim_amt_warning_code  = controllingCompanyMap.get("max_claim_amt_warning_code");
            loss_person_num_warning_code = StringUtils.defaultIfEmpty(loss_person_num_warning_code,"0");
            max_claim_amt_warning_code = StringUtils.defaultIfEmpty(max_claim_amt_warning_code,"0");
            /**
             * 判断是否是大案
             */
            String cash_sum_is_big_case = "0";
            String loss_person_is_big_case = "0";
            int loss_person_num_result = new BigDecimal(loss_person_num_warning_code).compareTo(new BigDecimal(loss_person_num));
            if("0".equals(loss_person_num_warning_code) == false && loss_person_num_result<=0){
                loss_person_is_big_case = "1";
            }
            int max_claim_amt_result = new BigDecimal(max_claim_amt_warning_code).compareTo(new BigDecimal(max_claim_amt));
            if("0".equals(max_claim_amt_warning_code)== false && max_claim_amt_result<=0){
                cash_sum_is_big_case = "1";
            }
            earlyWarningCodeMap.put(code+"_loss_person_num_warning_code",loss_person_num_warning_code);
            earlyWarningCodeMap.put(code+"_max_claim_amt_warning_code",max_claim_amt_warning_code);
            if (loss_person_is_big_case.equals("1")||cash_sum_is_big_case.equals("1")) {
                earlyWarningCodeMap.put(warningName,"1");
            }else {
                earlyWarningCodeMap.put(warningName,"0");
            }
            /**
             * 大案的统计时间判断 wz
             */
            if (loss_person_is_big_case=="1"&&cash_sum_is_big_case=="1") {
                if (report_time.compareTo(claim_time)>=0) {
                    statistical_time_value=report_time;
                }else {
                    statistical_time_value=claim_time;
                }
            }
            if (loss_person_is_big_case=="1"&&cash_sum_is_big_case=="0") {
                statistical_time_value=report_time;
            }
            if (loss_person_is_big_case=="0"&&cash_sum_is_big_case=="1") {
                statistical_time_value=claim_time;
            }
            if (loss_person_is_big_case=="0"&&cash_sum_is_big_case=="0") {
                statistical_time_value=Constants.EMPTY_STR;
            }
            earlyWarningCodeMap.put(statistical_time_name,statistical_time_value);

        });
        /*
         *case when c.operatetimeforhis is null then '0'
            else
            '1'
            end as is_release_major_case,  --大案预警是否解除  -- 若风险提交时间不为空，则大案解除，反之未解除
         */
        if(StringUtils.isEmpty(operatetimeforhis)){
            earlyWarningCodeMap.put("is_release_major_case","0");
        }else{
            earlyWarningCodeMap.put("is_release_major_case","1");
        }
        earlyWarningCodeMap.put("earlyWarning_loss_person_num",loss_person_num);
        earlyWarningCodeMap.put("earlyWarning_max_claim_amt",max_claim_amt);
        earlyWarningCodeMap.put("earlyWarning_operatetimeforhis",operatetimeforhis);
        return  earlyWarningCodeMap;
    }
}
