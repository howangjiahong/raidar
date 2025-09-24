package com.fulan.data.batch.service.impl;

import com.fulan.data.batch.model.SQLEntity;
import com.fulan.data.batch.service.AbstractService;
import com.fulan.hbase.dao.HbaseOperation;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * @CLASSNAME SelectSummarySign
 * @DESCRIPTION TODO
 * @AUTHOR Yunxuan.Fan
 * @DATE 2021/4/2 20:51
 * @VSERSION 1.0
 **/
public class SelectSummarySign extends AbstractService {
    @Override
    protected void before() {


    }

    @Override
    protected void service(List<SQLEntity> sqlList) {
    String sql = "select key from ch_zyy_zhlp_DEV.ex2_dwd_CLAIM_DWD_CC_GD_REGISTNO_INFO where is_cb='1' ";
    Dataset<Row> df = sqlContext.sql(sql);
    df.foreachPartition(it->{
        while (it.hasNext()){
            Row row =  it.next();
            String key = row.getAs("key");
            Map<String,String> resultMap = HbaseOperation.getRowMap("CB_ZYY_ZHLP_DEV2:CLAIM_DWD_CC_GD_REGISTNO_INFO",key);
            resultMap.entrySet().removeIf(map->!map.getKey().startsWith("summery_sign_s1s_claim_dws_cc_rp_num_s1s"));
            Set<String> hasSign = new HashSet<>();
            Set<String> hasSign0 = new HashSet<>();
            resultMap.entrySet().forEach(entry->{
                String name = entry.getKey();
                String value = entry.getValue();
                if(name.endsWith("cb_regist_num")){
                    if("1".equals(value)){
                        hasSign0.add(name);
                    }
                }
            });
            if(hasSign0.size()>=2){
                System.out.println(key+";;;;; 超过两次汇总");
            }
        }
      });
    }

    @Override
    protected void after() {
    }
}
