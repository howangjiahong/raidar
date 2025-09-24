##智慧理赔  追数脚本
#机构报表
##导入日期函数
source /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/public/bin/Function.sh
##清空当前路径下的日志数据
> ./智慧理赔.log

##定义高并发检查函数check
function check()
{
error_info=`cat ./智慧理赔.log|grep -iE '执行失败'`
if [ ! $error_info ];then 
Shlog INFO 并发执行成功! ./智慧理赔.log
else
Shlog INFO 并发执行失败,退出脚本,请重新检查 ./智慧理赔.log
exit 1
fi
}

##执行日期循环
for data_dt in 2021-07-22
do
Shlog INFO 开始执行智慧理赔脚本追数,日期:$data_dt ./智慧理赔.log
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/EMPLOYEE_COMPANY_STRUCTURE_BUSSINESS_A.sh -s $data_dt  -e $(date -d "$data_dt +1 days" +%Y-%m-%d)  >> ./智慧理赔.log 2>&1 &
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_03.sh -s $data_dt  -e $(date -d "$data_dt +1 days" +%Y-%m-%d)  >> ./智慧理赔.log 2>&1 &
##刷数脚本第1层依赖执行完成
wait
check
sh /data/disk1/workspace/bigdata_zhlp_dev/zhlp_batch/zhlp/bin/CLAIM_QUOTA_BUSINESS_GARY_LIST.sh -s $data_dt  -e $(date -d "$data_dt +1 days" +%Y-%m-%d)  >> ./智慧理赔.log 2>&1 &
##刷数脚本第2层依赖执行完成
wait
check
##刷数脚本第3层依赖执行完成
wait
check
done
echo "=======================================================刷数完成======================================================="

