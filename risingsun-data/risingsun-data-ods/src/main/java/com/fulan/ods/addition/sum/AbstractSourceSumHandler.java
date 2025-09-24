//package com.fulan.ods.addition.sum;
//
//import com.fulan.hbase.util.PrintLogUtil_V2;
//import com.fulan.ods.addition.chain.AbstractChainHandler;
//import com.fulan.ods.exception.SourceErrorUtil;
//import com.fulan.ods.model.SourceRecord;
//import scala.Tuple2;
//
//import java.util.ArrayList;
//import java.util.List;
//import java.util.Map;
//
//public abstract class AbstractSourceSumHandler extends AbstractChainHandler {
//    /**
//     * 待sum的source表名(sum前的source表名)
//     **/
//    protected String sourceTableNameBeforeSum;
//    /**
//     * sum后的source表名
//     **/
//    protected String sourceTableNameAfterSum;
//    /**
//     * 系统号
//     */
//    protected String sourceSystemCode ;
//    @Override
//    protected void handler(Map<String, Object> context, Map<String, Object> result) {
//        List<SourceRecord> sourceRecordList = (List<SourceRecord>) context.get("sourceRecordList");
//        List<SourceRecord> reusltList=new ArrayList<SourceRecord>();
//        for (SourceRecord requestSource : sourceRecordList) {
//            try
//            {
//                if (requestSource.isStop()||requestSource.isExpire()) {
//                    continue;
//                }
//                if(!requestSource.getSourceSystem().equals(this.sourceSystemCode)){
//                    continue;
//                }
//                if(!requestSource.getTableName().equals(this.sourceTableNameBeforeSum)){
//                    continue;
//                }
//                /**
//                 * 过滤请求的request是否满足条件
//                 */
//                boolean filter=this.filterHandler(requestSource);
//                if(filter==false){
//                    continue;
//                }
//
//                Tuple2<String, String> scnInfo=this.createSumScn(requestSource);
//
//                SourceRecord sourceRecordAfterSum=requestSource.createSumSource(sourceTableNameAfterSum, scnInfo);
//
//                if(sourceRecordAfterSum==null){
//                    continue;
//                }
//                this.specialHandler(sourceRecordAfterSum,requestSource);
//                PrintLogUtil_V2.println_monitor("ODS","Create Sum",sourceRecordAfterSum.getTableInfo()+"--source="+requestSource.getTableInfo_brief());
//                reusltList.add(sourceRecordAfterSum);
//            }
//            catch(Exception ex){
//                SourceErrorUtil.setSourceErrorCode_continue(
//                        requestSource,
//                        "initSumSourceRecord",
//                        "SOURCE-ERROR-1041",
//                        new String[]{
//                                requestSource.getSourceSystem(),
//                                requestSource.getTableName(),
//                                requestSource.getRowkey(),
//                                sourceTableNameAfterSum
//                        },
//                        ex,
//                        "");
//                continue;
//            }
//        }
//        sourceRecordList.addAll(reusltList);
//
//    }
//
//
//    public abstract Boolean filterHandler(SourceRecord requestSource);
//
//    public abstract Tuple2<String, String> createSumScn(SourceRecord requestSource);
//
//    public abstract void specialHandler(SourceRecord sourceRecordAfterSum,SourceRecord requestSourceRecord);
//
//
//}
