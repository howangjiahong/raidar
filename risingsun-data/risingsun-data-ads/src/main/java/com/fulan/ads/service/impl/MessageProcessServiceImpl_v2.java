
package com.fulan.ads.service.impl;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.BinaryOperator;
import java.util.stream.Collectors;

import com.fulan.ads.addition.chain.filter.InitFieldFilterHandler;
import com.fulan.ods.exception.service.impl.MessageExceptionServiceImpl;

import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import com.fulan.ads.addition.chain.InitMainAfterHandler;
import com.fulan.ads.service.AbstractMessageProcessService;
import com.fulan.core.base.constants.Constants;
import com.fulan.core.base.util.Md5Utils;
import com.fulan.core.base.util.PrintLogUtil;
import com.fulan.dwd.exception.PhysicalErrorUtil;
import com.fulan.dwd.model.PersistPhysicalRecord;
import com.fulan.dwd.model.PhysicalRecord;
import com.fulan.dwd.model.SavePhysicalRecordVO;
import com.fulan.dwd.observer.chain.InitPhysicalCreateBeforeHandler;
import com.fulan.dwd.observer.chain.InitPhysicalSaveAfterHandler;
import com.fulan.dwd.service.IPhysicalFallbackService;
import com.fulan.dwd.service.IPhysicalService;
import com.fulan.dwd.service.PhysicalProcessService;
import com.fulan.dwd.service.impl.PhysicalFallbackServiceImpl;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl;
import com.fulan.dwd.service.impl.PhysicalProcessServiceImpl_V2;
import com.fulan.dwd.service.impl.PhysicalServiceImpl;
import com.fulan.dws.service.ISummaryAccumulationService;
import com.fulan.dws.service.ISummaryFollbackService;
import com.fulan.dws.service.ISummaryService;
import com.fulan.dws.service.impl.SummaryAccumulationServiceImpl;
import com.fulan.dws.service.impl.SummaryAccumulationServiceImpl_V2;
import com.fulan.dws.service.impl.SummaryAccumulationServiceImpl_V3;
import com.fulan.dws.service.impl.SummaryFollbackServiceImpl;
import com.fulan.hbase.util.PrintLogUtil_V2;
import com.fulan.kafka.service.IOffsetService;
import com.fulan.kafka.service.impl.DataSync2KafkaImpl;
import com.fulan.kafka.service.impl.OffsetServiceHBaseImpl;
import com.fulan.ods.addition.chain.AbstractChainHandler;
import com.fulan.ods.addition.chain.InitSourceRecordSaveBeforeChainHandler;
import com.fulan.ods.exception.SourceErrorUtil;
import com.fulan.ods.exception.service.IGrimReaperExceptionService;
import com.fulan.ods.exception.service.impl.GrimReaperExceptionServiceImpl;
import com.fulan.ods.message.service.IOriginalMessageService;
import com.fulan.ods.message.service.impl.OriginalMessageServiceImpl;
import com.fulan.ods.model.OriginalMessage;
import com.fulan.ods.model.SourceRecord;
import com.fulan.ods.rollback.service.ISourceFallbackService;
import com.fulan.ods.rollback.service.impl.SourceFallbackServiceImpl;
import com.fulan.ods.source.service.ISourceRecordStepService;
import com.fulan.ods.source.service.impl.SourceRecordServiceImpl;

import scala.Tuple2;


/**
 * 核心处理流程 涉及全流程处理
 * @author Administrator
 *
 */
public class MessageProcessServiceImpl_v2 extends AbstractMessageProcessService{
    /**
     *
     */
    private static final long serialVersionUID = 7264135375944543654L;
    protected IGrimReaperExceptionService grimReaperExceptionServiceImpl;
    private IOffsetService offsetService;
    protected ISourceRecordStepService sourceRecordStepService;
    protected PhysicalProcessService physicalProcessService;
    protected ISummaryService summaryService;
    protected ISourceFallbackService sourceFallbackService;
    protected IPhysicalFallbackService physicalFallbackService;
    protected HashMap<String,Object> processResultMap;
    protected ISummaryAccumulationService summaryAccumulationService;
    protected ISummaryFollbackService summaryFollbackService;
    protected AbstractChainHandler initMainAfterHandler;
    protected IOriginalMessageService originalMessageService;
    protected AbstractChainHandler initPhysicalCreateBeforeHandler;
    protected InitFieldFilterHandler filterHandler;
    protected AbstractChainHandler initPhysicalSaveAfterHandler;
    private AbstractChainHandler sourceRecordSaveBeforeChainHandler;
    protected IPhysicalService physicalService;
    public MessageProcessServiceImpl_v2(){
        grimReaperExceptionServiceImpl = new GrimReaperExceptionServiceImpl();
        offsetService = new OffsetServiceHBaseImpl();
        sourceRecordStepService= new SourceRecordServiceImpl();
        //physicalProcessService= new PhysicalProcessServiceImpl();
        physicalProcessService= new PhysicalProcessServiceImpl_V2();
        //summaryService=new SummaryServiceImpl();
        sourceFallbackService=new SourceFallbackServiceImpl();
        physicalFallbackService=new PhysicalFallbackServiceImpl();
        processResultMap=new HashMap<String,Object>();
        summaryAccumulationService=new SummaryAccumulationServiceImpl_V3();
        summaryFollbackService=new SummaryFollbackServiceImpl();
        initMainAfterHandler=new InitMainAfterHandler();
        filterHandler = new InitFieldFilterHandler();
        originalMessageService=new OriginalMessageServiceImpl();
        initPhysicalCreateBeforeHandler=new InitPhysicalCreateBeforeHandler();
        initPhysicalSaveAfterHandler=new InitPhysicalSaveAfterHandler();
        sourceRecordSaveBeforeChainHandler=new InitSourceRecordSaveBeforeChainHandler();
        physicalService= new PhysicalServiceImpl();
    }
    /**
     * 主要的数据处理
     * @param sysCode
     * @param consumerRecordList
     * @param effectiveOFFset
     * @return
     */
    public boolean mainProcess(String sysCode, List<ConsumerRecord<String, String>> consumerRecordList, Map<String, String> effectiveOFFset){
        try{
            PrintLogUtil.println("");
            PrintLogUtil.println("");
            PrintLogUtil.println("*-ODS-*-begin-");
            List<SourceRecord> junitSourceRecordList=new  ArrayList<SourceRecord>();
            List<SavePhysicalRecordVO> junitPhysicalRecordList=new  ArrayList<SavePhysicalRecordVO>();
            /**
             * 记录offsetDetail
             */
            offsetService.batchSaveOffsetDetailInfo(consumerRecordList);
            /**
             * 将数据做去重处理
             */
            List<ConsumerRecord<String, String>> mergeConsumerRecordList = mergeData(sysCode,consumerRecordList);
            //--------------------------------
            /**
             * 此调整将同一个批次的数据变成绝对的串行
             * yhp 2020-10-24
             */
            for(ConsumerRecord<String, String> consumerRecord:mergeConsumerRecordList){
                try
                {
                    List<ConsumerRecord<String, String>> singleConsumerRecord=new ArrayList<ConsumerRecord<String, String>>();
                    singleConsumerRecord.add(consumerRecord);
                    /**
                     * 创建source数据
                     */
                    List<OriginalMessage> messageList=originalMessageService.batchMessageProcess(sysCode, singleConsumerRecord, effectiveOFFset);
                    List<SourceRecord> sourceRecordList =sourceRecordStepService.createSourceRecord(messageList);
                    /**
                     * source创建成功后执行相关MAX特殊处理
                     */
                    executeSourceCreateAfter(sourceRecordList);
                    /**
                     * 回退流程处理
                     */
                    fallbackProcess(sourceRecordList);
                    /**
                     * 保存SOURCE数据
                     */
                    sourceRecordStepService.saveSourceRecodeList(sourceRecordList);
                    List<SavePhysicalRecordVO> recordList=this.forwardProcess(sourceRecordList);
//
//					/**
//					 * 创建物理数据
//					 */
//					List<SavePhysicalRecordVO> bigCaseList=executePhysicalCreateBefore(sourceRecordList);
//					List<SavePhysicalRecordVO> recordList=physicalProcess(sourceRecordList);
//					if(bigCaseList!=null){
//						recordList.addAll(bigCaseList);
//					}
//					executePhysicalSaveAfter(recordList);
//					/**
//					 * 处理汇总层数据
//					 */
//					for(SavePhysicalRecordVO physicalRecord:recordList){
//						summaryAccumulationService.summaryProcess(physicalRecord);//.accumulationProcess(physicalRecord);
//					}
                    /**
                     * 异常数据处理
                     * offsetDetail删除
                     */
                    executeMainAfter(sourceRecordList, messageList);
                    /**
                     * 添加用于单元测试的相关属性
                     */
                    junitSourceRecordList.addAll(sourceRecordList);
                    junitPhysicalRecordList.addAll(recordList);
                }
                catch(Exception ex){
                    grimReaperExceptionServiceImpl.saveGrimReaperException(sysCode, consumerRecordList, effectiveOFFset,ex,"GRIM-PEAPER-0011");
                }

            }
            /**
             * 数据同步
             */
            DataSync2KafkaImpl.dataSync(filterHandler);
            //--------------------------------
            /**
             * 添加相关处理结果，用于单元测试
             */
            processResultMap.put("sourceList", junitSourceRecordList);
            processResultMap.put("physicalList", junitPhysicalRecordList);
            return true;
        }
        catch(Exception ex){
            /*
             *批数据异常中断进行整批次入库保存
             */
            grimReaperExceptionServiceImpl.saveGrimReaperException(sysCode, consumerRecordList, effectiveOFFset,ex,"GRIM-PEAPER-0001");
            return false;
        }
    }

    /**
     * json备份
     * @param sysCode
     * @param consumerRecordList
     * @param effectiveOFFset
     * @return
     */
    public void bakjsonProcess(String sysCode, List<ConsumerRecord<String, String>> consumerRecordList, Map<String, String> effectiveOFFset){
        try{
            if (consumerRecordList==null) {
                return ;
            }
            for(ConsumerRecord<String, String> consumerRecord:consumerRecordList){
                originalMessageService.bakjsonMessageProcess(sysCode, consumerRecord, effectiveOFFset);
            }
        }catch(Exception ex){
            // return false;
        }
    }

    /**
     * 物理数据处理的主要步骤
     * @param sourceRecordList
     */
    protected List<SavePhysicalRecordVO> physicalProcess(List<SourceRecord> sourceRecordList){
        /**
         * 创建物理对象
         */

        List<PhysicalRecord> physicalList=physicalProcessService.createPhysicalRecord(sourceRecordList);
        /**
         * 执行物理表的保存操作
         */
        List<SavePhysicalRecordVO> recordList=physicalProcessService.savePhysicalRecord(physicalList);
        return recordList;
    }




    public HashMap<String, Object> getProcessResultMap() {
        return processResultMap;
    }
    /**
     * 主流程执行完毕后执行相关数据
     * 异常保存
     * 异常消息投递
     * 无异常的异常表删除
     * offsetDetail删除
     */
    private void executeMainAfter(List<SourceRecord> sourceRecordList,List<OriginalMessage> messageList){
        Map<String,Object> requestMap=new HashMap<String,Object>();
        Map<String,Object> resultMap=new HashMap<String,Object>();

        requestMap.put("sourceRecordList", sourceRecordList);
        requestMap.put("messageList", messageList);
        initMainAfterHandler.execute(requestMap, resultMap);
    }
    /**
     * 物理对象创建前
     */
    protected List<SavePhysicalRecordVO> executePhysicalCreateBefore(List<SourceRecord> sourceRecordList){
        Map<String,Object> requestMap=new HashMap<String,Object>();
        Map<String,Object> resultMap=new HashMap<String,Object>();

        requestMap.put("sourceRecordList", sourceRecordList);
        initPhysicalCreateBeforeHandler.execute(requestMap, resultMap);
        List<SavePhysicalRecordVO> list=(List<SavePhysicalRecordVO>) requestMap.get("majorCasesList");
        return list;
    }
    /**
     * 物理表保存后的特殊处理
     * @param recordList
     */
    protected void executePhysicalSaveAfter(List<SavePhysicalRecordVO> recordList){
        Map<String,Object> requestMap=new HashMap<String,Object>();
        Map<String,Object> resultMap=new HashMap<String,Object>();
        requestMap.put("physicalRecordList", recordList);
        initPhysicalSaveAfterHandler.execute(requestMap, resultMap);
    }
    /**
     * source创建成功后特殊处理
     * 主要执行MAX的相关处理
     * @param sourceRecordList
     */
    private void executeSourceCreateAfter(List<SourceRecord> sourceRecordList){
        Map<String, Object> context = new HashMap<String, Object>();
        Map<String, Object> result = new HashMap<String, Object>();
        context.put("sourceRecordList",sourceRecordList);
        sourceRecordSaveBeforeChainHandler.execute(context,result);
    }
    protected List<SavePhysicalRecordVO> forwardProcess(List<SourceRecord> requestSourceRecords){
        List<SavePhysicalRecordVO>  resultList=new ArrayList<SavePhysicalRecordVO>();
        if(requestSourceRecords==null||requestSourceRecords.isEmpty()){
            return resultList;
        }
        for(SourceRecord requestSourceRecord:requestSourceRecords){
            List<SavePhysicalRecordVO> list=this.forwardProcess(requestSourceRecord);
            resultList.addAll(list);
        }
        return resultList;
    }
    /**
     * 正常的找关系，物理表入库，汇总处理
     * @param requestSourceRecord
     * @return
     */
    protected List<SavePhysicalRecordVO> forwardProcess(SourceRecord requestSourceRecord){
        List<SavePhysicalRecordVO>  resultList=new ArrayList<SavePhysicalRecordVO>();
        /**
         * 以下代码为了适配已有代码
         */
        List<SourceRecord> sourceRecordList=new ArrayList<SourceRecord>();
        sourceRecordList.add(requestSourceRecord);
        /**
         * 大安的特殊处理
         */
        List<SavePhysicalRecordVO> bigCaseList=executePhysicalCreateBefore(sourceRecordList);
        if(bigCaseList!=null){
            for(SavePhysicalRecordVO physicalRecord:bigCaseList){
                summaryAccumulationService.summaryProcess(physicalRecord);//.accumulationProcess(physicalRecord);

            }
            resultList.addAll(bigCaseList);
        }
        /**
         *  查询数据的回退标记，如果回退标记为1 不执行物理表创建操作
         */
        long fallbackSign=sourceFallbackService.getFallbackSign(requestSourceRecord);
        if(fallbackSign>0){
            return resultList;
        }

        List<PhysicalRecord> physicalList=new ArrayList<PhysicalRecord>();
        for(SourceRecord sourceRecord:sourceRecordList){
            /**
             * 正常找关系
             */
            List<SourceRecord> tempList=new ArrayList<SourceRecord>();
            tempList.add(sourceRecord);

            //List<PhysicalRecord> tempPhysicalList=physicalProcessService.createPhysicalRecord(tempList);
            List<PhysicalRecord> tempPhysicalList=createPhysicalRecord(tempList);
            physicalList.addAll(tempPhysicalList);

            PrintLogUtil_V2.println_monitor("ODS", "Create Physical", sourceRecord.getTableInfo_brief()+" :physicalNum="+tempPhysicalList.size());
        }
        /**
         * 保存物理表操作
         */
        fallbackSign=sourceFallbackService.getFallbackSign(requestSourceRecord);
        if(fallbackSign>0){
            return resultList;
        }
        if(physicalList!=null){
            for(PhysicalRecord physicalRecord:physicalList){
                fallbackSign=sourceFallbackService.getFallbackSign(requestSourceRecord);
                if(fallbackSign>0){
                    continue;
                }
                SavePhysicalRecordVO record=physicalProcessService.savePhysicalRecord(physicalRecord);
                if(record==null){
                    continue;
                }
                summaryAccumulationService.summaryProcess(record);
                resultList.add(record);
            }
        }
        /**
         * 保存物理表后的特殊处理
         */
        executePhysicalSaveAfter(resultList);
        return resultList;
    }
    /**
     * 根据source创建物理对象
     * @param sourceList
     * @return
     */
    protected List<PhysicalRecord> createPhysicalRecord(List<SourceRecord> sourceList){
        List<PhysicalRecord> whereIsTrueList=new ArrayList<PhysicalRecord>();
        List<PhysicalRecord> whereIsFalseList=new ArrayList<PhysicalRecord>();
        Map<String,List<PhysicalRecord>> resultMap=physicalProcessService.getFindRelationsAllResult(sourceList);
        if(resultMap==null||resultMap.isEmpty()){
            return whereIsTrueList;
        }
        List<PhysicalRecord> tempLists=resultMap.get("whereIsTrue");
        if(tempLists!=null&&!tempLists.isEmpty()){
            whereIsTrueList.addAll(tempLists);
        }
        tempLists=resultMap.get("whereIsFalse");
        if(tempLists!=null&&!tempLists.isEmpty()){
            whereIsFalseList.addAll(tempLists);
        }
        /**
         * 处理whereIsFalse的数据
         */
        this.dealWhereIsFalsePhysicalRecord(whereIsFalseList);
        return whereIsTrueList;
    }

    protected void dealWhereIsFalsePhysicalRecord(List<PhysicalRecord> whereIsFalseList){
        if(whereIsFalseList==null||whereIsFalseList.isEmpty()){
            return;
        }
        for(PhysicalRecord whereIsFalse:whereIsFalseList){
            try
            {
                /**
                 * 执行删除操作
                 */
                boolean flag=physicalService.deletePhysical_whereIsFalse(whereIsFalse);

                /**
                 * 执行汇总表的回退操作
                 */
                if(flag==true){
                    SavePhysicalRecordVO record=new SavePhysicalRecordVO();
                    record.setReqeustRecord(whereIsFalse);
                    PersistPhysicalRecord indbPhsical=physicalService.queryPhysical(whereIsFalse.getTableName(), whereIsFalse.getRowkey());
                    record.setSaveBeforeIndbRecord(indbPhsical);
                    summaryAccumulationService.summaryProcess(record);
                }
            }
            catch(Exception ex){
                String[] arr={
                        whereIsFalse.getTableName(),whereIsFalse.getRowkey(),whereIsFalse.getTargetScnValue(),
                        whereIsFalse.getRequestSourceRecord().getTableName(),whereIsFalse.getRequestSourceRecord().getRowkey(),whereIsFalse.getRequestSourceRecord().getScn()
                };
                PhysicalErrorUtil.setPhysicalErrorCode_continue(whereIsFalse, "dealWhereIsFalsePhysicalRecord", "PHYSICAL-ERROR-1031", arr, ex, "");
            }
        }
    }
    /**
     * 将数据按照key取最大scn数据
     * @param system
     * @param consumerRecordList
     * @return
     */
    private List<ConsumerRecord<String, String>> mergeData(String system,List<ConsumerRecord<String, String>> consumerRecordList){
        List<ConsumerRecord<String, String>> consumerRecordsMergeList = new ArrayList<>();
        List<OriginalMessage> errOriginalMessageList = new ArrayList<>();
        List<String> OffsetNotNeedList = new ArrayList<>();
        /**
         * 将数据根据主键|表名进行取最新数据,过滤的数据剔除offset_detail_info信息
         */
        consumerRecordList.stream().map(consumerRecord->{
            String json = consumerRecord.value();
            OriginalMessage originalMessage = new OriginalMessage(system,json);
            if(originalMessage.isValid() == false) {
                errOriginalMessageList.add(originalMessage);
                return new Tuple2<String,OriginalMessage>(Constants.SPACE,originalMessage);
            }
            originalMessage.setConsumerRecord(consumerRecord);
            String key = originalMessage.getSourceRowkey()+Constants.ROWKEY_DEMILITER+originalMessage.getTableName();
            return new Tuple2<String,OriginalMessage>(key,originalMessage);
        }).collect(Collectors.groupingBy(Tuple2::_1,Collectors.toList())).forEach((key, tuple2List)->{
            /**
             * 分组主键为空字符串为异常解析数据，跳过异常数据集合
             */
            if(StringUtils.isEmpty(key)){
                return;
            }
            /**
             * 分组后比较scn大小，留下最大的scn数据
             */
            tuple2List.stream().reduce(new BinaryOperator<Tuple2<String, OriginalMessage>>() {
                @Override
                public Tuple2<String, OriginalMessage> apply(Tuple2<String, OriginalMessage> originalMessageTuple21, Tuple2<String, OriginalMessage> originalMessageTuple22) {

                    String scn1 = originalMessageTuple21._2.getScn();
                    String scn2 = originalMessageTuple22._2.getScn();

                    Tuple2<String, OriginalMessage> resultTuple2 = originalMessageTuple21;
                    ConsumerRecord<String, String> NotNeedConsumerRecord = originalMessageTuple22._2.getConsumerRecord();
                    /**
                     *  比较数据
                     *  以 consumerRecord1为默认起始,若consumerRecord2的scn比consumerRecord1大,返回consumerRecord2
                     *
                     */
                    if(scn2.compareTo(scn1)>=0){
                        NotNeedConsumerRecord = resultTuple2._2.getConsumerRecord();
                        resultTuple2 = originalMessageTuple22;
                    }
                    String filterOffsetKey = getFilterOffsetDetailKey(NotNeedConsumerRecord);
                    OffsetNotNeedList.add(filterOffsetKey);
                    return resultTuple2;
                }
            }).map(tuple2->{
                ConsumerRecord<String, String> consumerRecord = tuple2._2.getConsumerRecord();
                consumerRecordsMergeList.add(consumerRecord);
                return Constants.SPACE;
            });
        });
        /**
         * 将数据异常进行保存
         */
        if(errOriginalMessageList.size()>0){
            MessageExceptionServiceImpl messageExceptionServiceImpl=new MessageExceptionServiceImpl();
            messageExceptionServiceImpl.saveExceptionInfo(errOriginalMessageList);
        }
        /**
         * 将被合并过滤的offset信息从数据删除
         */
        offsetService.batchDeleteOffsetDetailInfo(OffsetNotNeedList);
        return consumerRecordsMergeList;
    }

    /**
     * 将过滤数据的offsetDetail表主键进行拼接
     * @param consumerRecord
     * @return
     */
    private String getFilterOffsetDetailKey(ConsumerRecord consumerRecord){
        String topic = consumerRecord.topic();
        Long offset = consumerRecord.offset();
        Integer partition = consumerRecord.partition();

        String rowkey = Md5Utils.md5(topic).substring(0, 6) + Constants.ROWKEY_DEMILITER
                + offset + Constants.ROWKEY_DEMILITER
                + partition + Constants.ROWKEY_DEMILITER
                + topic;
        return rowkey;
    }
}
